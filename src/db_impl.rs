//! db_impl contains the implementation of the database interface and high-level compaction and
//! maintenance logic.

#![allow(unused_attributes)]

use crate::cache::Cache;
use crate::db_iter::DBIterator;

use crate::cmp::{Cmp, InternalKeyCmp};
use crate::env::{Env, FileLock, WritableFile};
use crate::error::{err, Result, StatusCode};
use crate::filter::{BoxedFilterPolicy, InternalFilterPolicy};
use crate::infolog::Logger;
use crate::key_types::{parse_internal_key, InternalKey, LookupKey, ValueType};
use crate::log::{LogReader, LogWriter};
use crate::memtable::MemTable;
use crate::merging_iter::MergingIter;
use crate::options::Options;
use crate::snapshot::{Snapshot, SnapshotList};
use crate::table_builder::TableBuilder;
use crate::table_cache::{table_file_name, TableCache};
use crate::types::{
    parse_file_name, share, FileMetaData, FileNum, FileType, LdbIterator, SequenceNumber, Shared,
    L0_SLOWDOWN_WRITES_TRIGGER, L0_STOP_WRITES_TRIGGER, MAX_SEQUENCE_NUMBER, NUM_LEVELS,
};
use crate::version::Version;
use crate::version_edit::VersionEdit;
use crate::version_set::{
    manifest_file_name, read_current_file, set_current_file, Compaction, VersionSet,
};
use crate::write_batch::WriteBatch;

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::io::{self, BufWriter, Write};
use std::mem;
use std::ops::Drop;
use std::path::Path;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

type WalWriter = LogWriter<BufWriter<Box<dyn WritableFile + Send + Sync>>>;

/// LogState is the write-ahead log plus its file number. It is guarded by its own `Mutex` and is,
/// by convention, only touched by whichever writer is currently at the FRONT of the writer queue
/// (see `DbCore::writers`) or by the single-threaded open/recovery/close paths. This mirrors C++
/// LevelDB, where `log_`/`logfile_` are "protected by being the front writer": during a group
/// commit the front writer appends to the WAL with the core lock RELEASED, and the log mutex --
/// which is effectively uncontended, since only one writer is ever the front writer -- provides the
/// exclusion that `&mut` used to.
struct LogState {
    log: Option<WalWriter>,
    log_num: Option<FileNum>,
}

/// A single queued writer, in the style of C++ `struct DBImpl::Writer`. Each caller of `write()`
/// creates one, pushes it onto `DbCore::writers`, and waits (on the shared `write_cv`) until it is
/// either finished by the group leader (`done == true`) or becomes the front of the queue and
/// therefore itself the leader. The mutable slot (`WriterInner`) is only ever accessed while the
/// core lock is held (lock order: core -> writer.inner), so it never deadlocks against the core.
struct Writer {
    sync: bool,
    /// A barrier writer carries no batch: it takes a turn as the FRONT of the queue solely to run a
    /// forced memtable compaction (`compact_range`), serialized against group leaders exactly like
    /// C++ `Write(options, nullptr)` from TEST_CompactMemTable. `build_batch_group` never absorbs a
    /// barrier into a group.
    barrier: bool,
    inner: Mutex<WriterInner>,
}

struct WriterInner {
    /// The caller's batch. Read (not moved) by the leader during `build_batch_group`.
    batch: WriteBatch,
    /// Set true by the leader once this writer's batch has been committed (or failed).
    done: bool,
    /// The commit result, valid once `done` is true. Fanned out from the leader to every writer in
    /// the group, exactly like C++ where the shared status is copied into each finished `Writer`.
    status: Result<()>,
}

/// DbCore is the mutable heart of the database. Every concurrent writer serializes on the single
/// `DB::core` mutex that wraps it (the analog of C++ `DBImpl::mutex_`); readers take that same lock
/// only *briefly* to capture a consistent snapshot of `(mem, imm, current version, last_seq)` before
/// doing their lookups lock-free.
///
/// Lock-order invariant (acquire in this order, never the reverse):
///   `DB::core`  ->  `DB::log`  ->  `VersionSet`/`Version`/`TableCache`  ->  `Writer::inner`
/// `DB::log` is additionally acquired *alone* (without `core`) by the front writer during the WAL
/// append phase; that is safe because only one writer is ever the front writer, so `log` never
/// contends. `last_seq` lives in the `VersionSet`, but is only ever advanced or read-for-snapshot
/// while `core` is held, which is what makes writer/reader visibility consistent.
struct DbCore {
    mem: MemTable,
    imm: Option<MemTable>,
    snaps: SnapshotList,
    cstats: [CompactionStats; NUM_LEVELS],
    /// The database file lock; held for the DB's lifetime, released on close/drop.
    file_lock: Option<FileLock>,
    /// The writer queue with group commit (C++ `DBImpl::writers_`).
    writers: VecDeque<Arc<Writer>>,
    /// Count of group commits that actually merged >1 writer's batch. Exposed for tests to confirm
    /// that grouping occurs under contention.
    grouped_commits: u64,
}

/// DB contains the actual database implementation.
///
/// Writes go through `write()`, which is `&self`: callers serialize internally via the writer queue
/// (`DbCore::writers`) with group commit, so an `Arc<DB>` supports concurrent readers AND writers.
pub struct DB {
    name: PathBuf,
    path: PathBuf,

    internal_cmp: Arc<dyn Cmp + Send + Sync>,
    fpol: InternalFilterPolicy<BoxedFilterPolicy>,
    opt: Options,

    /// The WAL, owned by the front writer (see `LogState`).
    log: Mutex<LogState>,
    cache: Shared<TableCache>,
    vset: Shared<VersionSet>,

    /// The serialized mutable core; paired with `write_cv` for the writer queue.
    core: Mutex<DbCore>,
    /// Condvar for the writer queue. A single shared condvar (C++ uses a per-writer cv; a shared one
    /// with `notify_all` is simpler and equivalent at this scale). Paired with `core`.
    write_cv: Condvar,
}

impl DB {
    // RECOVERY AND INITIALIZATION //

    /// new initializes a new DB object, but doesn't touch disk.
    fn new<P: AsRef<Path>>(name: P, mut opt: Options) -> DB {
        let name = name.as_ref();
        if opt.log.is_none() {
            let log = open_info_log(opt.env.as_ref(), name);
            opt.log = Some(share(log));
        }
        let path = name.canonicalize().unwrap_or(name.to_owned());

        let cache = share(TableCache::new(
            name,
            opt.clone(),
            // The block cache capacity is a BYTE budget; pass it through directly. Blocks are
            // charged their byte size at insert time (see table_reader::read_block).
            share(Cache::new(opt.block_cache_capacity_bytes)),
            opt.max_open_files - 10,
        ));
        let vset = VersionSet::new(name, opt.clone(), cache.clone());

        let mem = MemTable::new(opt.cmp.clone());

        DB {
            name: name.to_owned(),
            path,
            internal_cmp: Arc::new(InternalKeyCmp(opt.cmp.clone())),
            fpol: InternalFilterPolicy::new(opt.filter_policy.clone()),

            opt,

            log: Mutex::new(LogState {
                log: None,
                log_num: None,
            }),
            cache,
            vset: share(vset),

            core: Mutex::new(DbCore {
                mem,
                imm: None,
                snaps: SnapshotList::new(),
                cstats: Default::default(),
                file_lock: None,
                writers: VecDeque::new(),
                grouped_commits: 0,
            }),
            write_cv: Condvar::new(),
        }
    }

    fn current(&self) -> Shared<Version> {
        self.vset.read().unwrap().current()
    }

    /// Opens or creates a new or existing database. `name` is the name of the directory containing
    /// the database.
    ///
    /// Whether a new database is created and what happens if a database exists at the given path
    /// depends on the options set (`create_if_missing`, `error_if_exists`).
    pub fn open<P: AsRef<Path>>(name: P, opt: Options) -> Result<DB> {
        let name = name.as_ref();
        let mut db = DB::new(name, opt);
        let mut ve = VersionEdit::new();
        let save_manifest = db.recover(&mut ve)?;

        // Create log file if an old one is not being reused.
        if db.log.lock().unwrap().log.is_none() {
            let lognum = db.vset.write().unwrap().new_file_number();
            let logfile = db
                .opt
                .env
                .open_writable_file(Path::new(&log_file_name(&db.name, lognum)))?;
            ve.set_log_num(lognum);
            let mut ls = db.log.lock().unwrap();
            ls.log = Some(LogWriter::new(BufWriter::new(logfile)));
            ls.log_num = Some(lognum);
        }

        if save_manifest {
            let logn = db.log.lock().unwrap().log_num.unwrap_or(0);
            ve.set_log_num(logn);
            db.vset.write().unwrap().log_and_apply(ve)?;
        }

        db.delete_obsolete_files()?;
        db.maybe_do_compaction()?;
        Ok(db)
    }

    /// initialize_db initializes a new database.
    fn initialize_db(&mut self) -> Result<()> {
        let mut ve = VersionEdit::new();
        ve.set_comparator_name(self.opt.cmp.id());
        ve.set_log_num(0);
        ve.set_next_file(2);
        ve.set_last_seq(0);

        {
            let manifest = manifest_file_name(&self.path, 1);
            let manifest_file = self.opt.env.open_writable_file(Path::new(&manifest))?;
            let mut lw = LogWriter::new(manifest_file);
            lw.add_record(&ve.encode())?;
            lw.flush()?;
            // Make the initial MANIFEST durable before CURRENT references it,
            // mirroring the descriptor sync in log_and_apply.
            lw.sync()?;
        }
        set_current_file(self.opt.env.as_ref(), &self.path, 1)
    }

    /// recover recovers from the existing state on disk. If the wrapped result is `true`, then
    /// log_and_apply() should be called after recovery has finished.
    fn recover(&mut self, ve: &mut VersionEdit) -> Result<bool> {
        if self.opt.error_if_exists && self.opt.env.exists(self.path.as_ref()).unwrap_or(false) {
            return err(StatusCode::AlreadyExists, "database already exists");
        }

        let _ = self.opt.env.mkdir(Path::new(&self.path));
        self.acquire_lock()?;

        if let Err(e) = read_current_file(self.opt.env.as_ref(), &self.path) {
            if e.code == StatusCode::NotFound && self.opt.create_if_missing {
                self.initialize_db()?;
            } else {
                return err(
                    StatusCode::InvalidArgument,
                    "database does not exist and create_if_missing is false",
                );
            }
        }

        // If save_manifest is true, we should log_and_apply() later in order to write the new
        // manifest.
        let mut save_manifest = self.vset.write().unwrap().recover()?;

        // Recover from all log files not in the descriptor.
        let mut max_seq = 0;
        let filenames = self.opt.env.children(&self.path)?;
        let mut expected = self.vset.read().unwrap().live_files();
        let mut log_files = vec![];

        for file in &filenames {
            if let Ok((num, typ)) = parse_file_name(file) {
                expected.remove(&num);
                if typ == FileType::Log && {
                    let vs = self.vset.read().unwrap();
                    num >= vs.log_num || num == vs.prev_log_num
                } {
                    log_files.push(num);
                }
            }
        }
        if !expected.is_empty() {
            log!(self.opt.log, "Missing at least these files: {:?}", expected);
            return err(StatusCode::Corruption, "missing live files (see log)");
        }

        log_files.sort();
        for i in 0..log_files.len() {
            let (save_manifest_, max_seq_) =
                self.recover_log_file(log_files[i], i == log_files.len() - 1, ve)?;
            if save_manifest_ {
                save_manifest = true;
            }
            if max_seq_ > max_seq {
                max_seq = max_seq_;
            }
            self.vset
                .write()
                .unwrap()
                .mark_file_number_used(log_files[i]);
        }

        if self.vset.read().unwrap().last_seq < max_seq {
            self.vset.write().unwrap().last_seq = max_seq;
        }

        Ok(save_manifest)
    }

    /// recover_log_file reads a single log file into a memtable, writing new L0 tables if
    /// necessary. If is_last is true, it checks whether the log file can be reused, and sets up
    /// the database's logging handles appropriately if that's the case.
    fn recover_log_file(
        &mut self,
        log_num: FileNum,
        is_last: bool,
        ve: &mut VersionEdit,
    ) -> Result<(bool, SequenceNumber)> {
        let filename = log_file_name(&self.path, log_num);
        let logfile = self.opt.env.open_sequential_file(Path::new(&filename))?;
        // Use the user-supplied comparator; it will be wrapped inside a MemtableKeyCmp.
        let cmp: Arc<dyn Cmp + Send + Sync> = self.opt.cmp.clone();

        let mut logreader = LogReader::new(
            logfile, // checksum=
            true,
        );
        log!(self.opt.log, "Recovering log file {:?}", filename);
        let mut scratch = vec![];
        let mut mem = MemTable::new(cmp.clone());
        let mut batch = WriteBatch::new();

        let mut compactions = 0;
        let mut max_seq = 0;
        let mut save_manifest = false;

        loop {
            // read() returns Ok(0) for a clean EOF (including a writer that
            // crashed mid-record, which LevelDB treats as a clean truncation),
            // and Err only for a genuine read error. Recoverable in-log
            // corruption (bad checksum/length/type) is dropped internally by the
            // reader, which resyncs and continues. A hard error here is surfaced
            // rather than silently swallowed as EOF: per the LevelDB recovery
            // contract we stop replaying the (now untrustworthy) tail of the log
            // and report it, but recovery of the preceding records proceeds.
            let len = match logreader.read(&mut scratch) {
                Ok(0) => break,
                Ok(len) => len,
                Err(e) => {
                    log!(
                        self.opt.log,
                        "error reading log file {:06}, stopping replay at first corruption: {}",
                        log_num,
                        e
                    );
                    break;
                }
            };
            if len < 12 {
                log!(
                    self.opt.log,
                    "corruption in log file {:06}: record shorter than 12B",
                    log_num
                );
                continue;
            }

            batch.set_contents(&scratch);
            // The batch bytes come straight off disk and may be corrupt. A
            // malformed batch surfaces a Corruption error here; per the recovery
            // contract we stop replaying the (now untrustworthy) tail of the log
            // and continue with what was recovered so far, rather than panicking.
            if let Err(e) = batch.insert_into_memtable(batch.sequence(), &mem) {
                log!(
                    self.opt.log,
                    "corruption in log file {:06}, stopping replay: {}",
                    log_num,
                    e
                );
                batch.clear();
                break;
            }

            let last_seq = batch.sequence() + batch.count() as u64 - 1;
            if last_seq > max_seq {
                max_seq = last_seq
            }
            if mem.approx_mem_usage() > self.opt.write_buffer_size {
                compactions += 1;
                {
                    let mut core = self.core.lock().unwrap();
                    self.write_l0_table(&mut core, &mem, ve, None)?;
                }
                save_manifest = true;
                mem = MemTable::new(cmp.clone());
            }
            batch.clear();
        }

        // Check if we can reuse the last log file.
        if self.opt.reuse_logs && is_last && compactions == 0 {
            log!(self.opt.log, "reusing log file {:?}", filename);
            let oldsize = self.opt.env.size_of(Path::new(&filename))?;
            let oldfile = self.opt.env.open_appendable_file(Path::new(&filename))?;
            let lw = LogWriter::new_with_off(BufWriter::new(oldfile), oldsize);
            {
                let mut ls = self.log.lock().unwrap();
                assert!(ls.log.is_none());
                ls.log = Some(lw);
                ls.log_num = Some(log_num);
            }
            self.core.lock().unwrap().mem = mem;
        } else if mem.len() > 0 {
            // Log is not reused, so write out the accumulated memtable.
            save_manifest = true;
            let mut core = self.core.lock().unwrap();
            self.write_l0_table(&mut core, &mem, ve, None)?;
        }

        Ok((save_manifest, max_seq))
    }

    /// delete_obsolete_files removes files that are no longer needed from the file system.
    fn delete_obsolete_files(&self) -> Result<()> {
        let files = self.vset.read().unwrap().live_files();
        let filenames = self.opt.env.children(Path::new(&self.path))?;
        for name in filenames {
            if let Ok((num, typ)) = parse_file_name(&name) {
                match typ {
                    FileType::Log => {
                        if num >= self.vset.read().unwrap().log_num {
                            continue;
                        }
                    }
                    FileType::Descriptor => {
                        if num >= self.vset.read().unwrap().manifest_num {
                            continue;
                        }
                    }
                    FileType::Table => {
                        if files.contains(&num) {
                            continue;
                        }
                    }
                    // NOTE: In this non-concurrent implementation, we likely never find temp
                    // files.
                    FileType::Temp => {
                        if files.contains(&num) {
                            continue;
                        }
                    }
                    FileType::Current | FileType::DBLock | FileType::InfoLog => continue,
                }

                // If we're here, delete this file.
                if typ == FileType::Table {
                    let _ = self.cache.write().unwrap().evict(num);
                }
                log!(self.opt.log, "Deleting file type={:?} num={}", typ, num);
                if let Err(e) = self.opt.env.delete(&self.path.join(&name)) {
                    log!(self.opt.log, "Deleting file num={} failed: {}", num, e);
                }
            }
        }
        Ok(())
    }

    /// acquire_lock acquires the lock file.
    fn acquire_lock(&mut self) -> Result<()> {
        let lock_r = self.opt.env.lock(Path::new(&lock_file_name(&self.path)));
        match lock_r {
            Ok(lockfile) => {
                self.core.lock().unwrap().file_lock = Some(lockfile);
                Ok(())
            }
            Err(ref e) if e.code == StatusCode::LockError => err(
                StatusCode::LockError,
                "database lock is held by another instance",
            ),
            Err(e) => Err(e),
        }
    }

    /// release_lock releases the lock file, if it's currently held.
    fn release_lock(&mut self) -> Result<()> {
        let l = self.core.lock().unwrap().file_lock.take();
        if let Some(l) = l {
            self.opt.env.unlock(l)
        } else {
            Ok(())
        }
    }

    /// Flush data to disk and release lock.
    pub fn close(&mut self) -> Result<()> {
        self.flush()?;
        self.release_lock()?;
        Ok(())
    }
}

impl DB {
    // WRITE //

    /// Adds a single entry. It's a short, non-synchronous, form of `write()`; in order to make
    /// sure that the written entry is on disk, call `flush()` afterwards.
    ///
    /// Takes `&self`: writes are serialized internally by the writer queue, so an `Arc<DB>` can be
    /// written from several threads concurrently.
    pub fn put(&self, k: &[u8], v: &[u8]) -> Result<()> {
        let mut wb = WriteBatch::new();
        wb.put(k, v);
        self.write(wb, false)
    }

    /// Deletes a single entry. Like with `put()`, you can call `flush()` to guarantee that
    /// the operation made it to disk.
    pub fn delete(&self, k: &[u8]) -> Result<()> {
        let mut wb = WriteBatch::new();
        wb.delete(k);
        self.write(wb, false)
    }

    /// Writes an entire WriteBatch. `sync` determines whether the write should be flushed to disk.
    ///
    /// This is the group-commit path, ported from C++ `DBImpl::Write` (db/db_impl.cc). Every caller
    /// enqueues a `Writer` and waits until it is either finished by an earlier leader or becomes the
    /// front of the queue. The front writer runs `make_room_for_write`, merges the batches of the
    /// writers behind it (`build_batch_group`), assigns consecutive sequence numbers, appends to the
    /// WAL and inserts into the memtable with the core lock RELEASED (safe because it alone owns the
    /// log while it is the front writer), then re-locks, advances `last_seq`, and wakes every writer
    /// in the group with the shared result.
    pub fn write(&self, batch: WriteBatch, sync: bool) -> Result<()> {
        let w = Arc::new(Writer {
            sync,
            barrier: false,
            inner: Mutex::new(WriterInner {
                batch,
                done: false,
                status: Ok(()),
            }),
        });

        let mut core = self.core.lock().unwrap();
        core.writers.push_back(w.clone());

        // Wait until this writer is finished by a leader, or reaches the front of the queue.
        while !w.inner.lock().unwrap().done && !Self::is_front(&core, &w) {
            core = self.write_cv.wait(core).unwrap();
        }
        if w.inner.lock().unwrap().done {
            // Finished as part of an earlier leader's group.
            return w.inner.lock().unwrap().status.clone();
        }

        // This writer is now the front of the queue -- it is the group leader.
        // MakeRoomForWrite may temporarily release the core lock (for the 1ms slowdown sleep).
        let (mut core, room) = self.make_room_for_write(core, false);

        let mut status: Result<()>;
        // The last writer included in this leader's group; defaults to just the leader.
        let mut last_writer = w.clone();

        if let Err(e) = room {
            status = Err(e);
        } else {
            // Build the merged group batch, assign sequence numbers.
            let seq_start = self.vset.read().unwrap().last_seq + 1;
            let (group, last_w, grouped) = self.build_batch_group(&core, &w);
            last_writer = last_w;
            let count = group.count() as u64;
            if grouped {
                core.grouped_commits += 1;
            }

            // Clone the live memtable handle, then RELEASE the core lock for the WAL append + fsync +
            // memtable insert. This is safe because &w is the sole front writer and therefore the
            // sole owner of the log and the sole writer into `mem` right now (C++: "&w is currently
            // responsible for logging and protects against concurrent loggers and concurrent writes
            // into mem_").
            let mem = core.mem.clone();
            drop(core);

            let wal_bytes = group.encode_with_seq(seq_start);
            status = self.append_to_log(&wal_bytes, sync);
            if status.is_ok() {
                // WAL-before-memtable, matching C++ order (and fixing the old memtable-first quirk):
                // the record is durable (or at least buffered/fsynced) before it becomes visible.
                status = group.insert_into_memtable(seq_start, &mem);
            }

            core = self.core.lock().unwrap();
            if status.is_ok() {
                // Advance last_seq ONLY after the whole group is in the memtable, and under the core
                // lock, so a concurrent reader capturing last_seq never observes half a group
                // (C++: versions_->SetLastSequence after InsertInto).
                self.vset.write().unwrap().last_seq += count;
            }
        }

        // Pop every writer in this group (front .. last_writer), fan the shared status out to each
        // follower and wake it. Then signal the new front, if any.
        loop {
            let ready = core.writers.pop_front().expect("writer queue underflow");
            if !Arc::ptr_eq(&ready, &w) {
                let mut ri = ready.inner.lock().unwrap();
                ri.done = true;
                ri.status = status.clone();
            }
            if Arc::ptr_eq(&ready, &last_writer) {
                break;
            }
        }
        drop(core);
        // A single shared condvar: wake all waiters so the new front (and any newly-finished
        // followers) re-check their predicate.
        self.write_cv.notify_all();

        status
    }

    /// Returns true if `w` is the front of the writer queue.
    fn is_front(core: &DbCore, w: &Arc<Writer>) -> bool {
        core.writers
            .front()
            .map(|f| Arc::ptr_eq(f, w))
            .unwrap_or(false)
    }

    /// build_batch_group merges the batches of the leader (`leader`, which must be the front of the
    /// queue) and the writers immediately behind it into a single group batch, respecting the C++
    /// `BuildBatchGroup` limits:
    ///   * total size capped at 1 MiB, or `size + 128 KiB` when the leader's batch is <= 128 KiB
    ///     (so a small leader is not slowed down too much);
    ///   * a sync follower is never merged into a non-sync leader's group.
    /// Returns the group batch, the last writer included, and whether more than just the leader was
    /// merged (for the grouping stat).
    fn build_batch_group(
        &self,
        core: &DbCore,
        leader: &Arc<Writer>,
    ) -> (WriteBatch, Arc<Writer>, bool) {
        let mut group = WriteBatch::new();
        let leader_inner = leader.inner.lock().unwrap();
        let mut size = leader_inner.batch.byte_size();
        group.append_batch(&leader_inner.batch);
        drop(leader_inner);

        let mut max_size = 1 << 20;
        if size <= (128 << 10) {
            max_size = size + (128 << 10);
        }

        let mut last_writer = leader.clone();
        let mut grouped = false;
        // Iterate writers after the leader.
        for w in core.writers.iter().skip(1) {
            if w.barrier {
                // A forced-compaction barrier (compact_range) has no batch and must take its own
                // turn as the front writer; never absorb it into a group.
                break;
            }
            if w.sync && !leader.sync {
                // Do not include a sync write into a batch handled by a non-sync write.
                break;
            }
            let wi = w.inner.lock().unwrap();
            size += wi.batch.byte_size();
            if size > max_size {
                // Do not make the batch too big.
                break;
            }
            group.append_batch(&wi.batch);
            drop(wi);
            last_writer = w.clone();
            grouped = true;
        }
        (group, last_writer, grouped)
    }

    /// append_to_log writes `bytes` to the WAL and, when `sync` is set, fsyncs it. Called by the
    /// front writer with the CORE lock released; the log's own mutex (uncontended, since only the
    /// front writer touches the log) provides exclusion.
    fn append_to_log(&self, bytes: &[u8], sync: bool) -> Result<()> {
        let mut ls = self.log.lock().unwrap();
        let log = ls.log.as_mut().expect("write() without an open log");
        log.add_record(bytes)?;
        if sync {
            // A sync write must be durable before we acknowledge it: flush the buffer into the file
            // and fsync. Mirrors C++ logfile_->Sync() on sync writes (db/db_impl.cc).
            log.sync()?;
        }
        Ok(())
    }

    /// force_memtable_compaction rotates the current memtable and compacts it, taking a turn as
    /// the FRONT of the writer queue so the rotation can never race a group leader that is
    /// inserting into `mem` with the core lock released. This is the analog of C++
    /// `Write(options, nullptr)` (used by TEST_CompactMemTable / CompactRange): the barrier writer
    /// carries no batch, is never absorbed into a group (see `build_batch_group`), and once it is
    /// the front writer it alone owns `mem`/the log, making the forced rotation safe.
    fn force_memtable_compaction(&self) -> Result<()> {
        let w = Arc::new(Writer {
            sync: false,
            barrier: true,
            inner: Mutex::new(WriterInner {
                batch: WriteBatch::new(),
                done: false,
                status: Ok(()),
            }),
        });

        let mut core = self.core.lock().unwrap();
        core.writers.push_back(w.clone());
        while !w.inner.lock().unwrap().done && !Self::is_front(&core, &w) {
            core = self.write_cv.wait(core).unwrap();
        }
        // Barriers are never marked done by a leader (build_batch_group breaks at them), so at this
        // point we are the front writer.
        debug_assert!(!w.inner.lock().unwrap().done);

        let (mut core, r) = self.make_room_for_write(core, true);

        let front = core.writers.pop_front().expect("writer queue underflow");
        debug_assert!(Arc::ptr_eq(&front, &w));
        drop(core);
        self.write_cv.notify_all();
        r
    }

    /// flush makes sure that all pending changes (e.g. from put()) are stored on disk.
    pub fn flush(&self) -> Result<()> {
        let mut ls = self.log.lock().unwrap();
        if let Some(ref mut log) = ls.log.as_mut() {
            log.flush()?;
        }
        Ok(())
    }
}

impl DB {
    // READ //

    /// Captures a consistent read snapshot -- the memtable handle, the immutable-memtable handle,
    /// and the current version -- under one brief hold of the core lock. Now that writers run
    /// concurrently through `&self`, this is what prevents torn reads: the front writer only mutates
    /// `mem`/`imm`/current-version and advances `last_seq` while holding this same lock, so a reader
    /// that captures here sees a coherent set. The seq is supplied by the caller (a snapshot seq, or
    /// `last_seq` captured under this lock for a "latest" read).
    fn capture(&self, core: &DbCore) -> (MemTable, Option<MemTable>, Shared<Version>) {
        (
            core.mem.clone(),
            core.imm.clone(),
            self.vset.read().unwrap().current(),
        )
    }

    /// get_internal performs a lookup without holding any DB-wide lock across I/O, modelled on C++
    /// DBImpl::Get (db/db_impl.cc:1130). It is `&self` so several gets (and concurrent writers) may
    /// run at once.
    ///
    /// Concurrency model: the `(mem, imm, current)` handles are captured together under one brief
    /// core lock (see `capture`) and are cheap clones sharing storage. The SkipMap supports one
    /// writer + many lock-free readers, which is exactly what group commit produces (only the front
    /// writer inserts). The table-cache/disk I/O below runs holding NO internal DB lock.
    fn do_get(
        &self,
        seq: SequenceNumber,
        key: &[u8],
        mem: &MemTable,
        imm: &Option<MemTable>,
        current: &Shared<Version>,
    ) -> Result<Option<Vec<u8>>> {
        // Using this lookup key will skip all entries with higher sequence numbers, because they
        // will compare "Lesser" using the InternalKeyCmp
        let lkey = LookupKey::new(key, seq);

        // Lock-free memtable / immutable-memtable lookups (SkipMap readers need no lock).
        match mem.get(&lkey) {
            (Some(v), _) => return Ok(Some(v)),
            // deleted entry
            (None, true) => return Ok(None),
            // not found entry
            (None, false) => {}
        }

        if let Some(imm) = imm.as_ref() {
            match imm.get(&lkey) {
                (Some(v), _) => return Ok(Some(v)),
                // deleted entry
                (None, true) => return Ok(None),
                // not found entry
                (None, false) => {}
            }
        }

        // Do the version lookup holding only this Version's *read* lock (shared): multiple
        // concurrent readers may search it at once. The seek charge is atomic (charge_seek), so no
        // Version write lock is taken across the I/O.
        let mut result = None;
        let mut candidate = None;
        {
            let v = current.read().unwrap();
            if let Ok(Some((value, stats))) = v.get(lkey.internal_key()) {
                result = Some(value);
                candidate = crate::version::charge_seek(stats);
            }
        }

        // Rare path: a file's seek budget hit zero. Escalate to a brief Version *write* lock only to
        // record the seek-compaction candidate. We do NOT run the compaction here -- get is `&self`
        // and cannot mutate the DB. Instead, exactly like the detached DBIterator read-sampler (see
        // DBIterator::record_read_sample), the marked candidate is left for the next mutating op
        // (put/write/flush/compact_range -> make_room_for_write/maybe_do_compaction) to pick up via
        // VersionSet::needs_compaction(). This is the synchronous-model adaptation of C++'s
        // MaybeScheduleCompaction (which schedules a background compaction).
        if let Some((file, level)) = candidate {
            current.write().unwrap().note_seek_compaction(file, level);
        }
        Ok(result)
    }

    /// get_internal captures a consistent read snapshot (mem/imm/current under one brief core lock)
    /// and performs the lookup at sequence `seq`.
    fn get_internal(&self, seq: SequenceNumber, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (mem, imm, current) = {
            let core = self.core.lock().unwrap();
            self.capture(&core)
        };
        self.do_get(seq, key, &mem, &imm, &current)
    }

    /// get_at reads the value for a given key at or before snapshot. It returns Ok(None) if the
    /// entry wasn't found, and Err(_) if an error occurred.
    pub fn get_at(&self, snapshot: &Snapshot, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_internal(snapshot.sequence(), key)
    }

    /// get is a simplified version of get_at(), translating errors to None.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let (seq, mem, imm, current) = {
            let core = self.core.lock().unwrap();
            // last_seq is read under the core lock so it is consistent with the captured mem/imm.
            let seq = self.vset.read().unwrap().last_seq;
            let (mem, imm, current) = self.capture(&core);
            (seq, mem, imm, current)
        };
        self.do_get(seq, key, &mem, &imm, &current)
            .unwrap_or_default()
    }

    /// get_into reads the value for a given key into the provided buffer, returning Ok(true) if
    /// found, Ok(false) if not found, and Err(_) on I/O or corruption errors. It reuses the
    /// caller's buffer (clearing it and keeping its capacity) instead of returning a freshly
    /// allocated Vec; the lookup itself still allocates internally for now.
    pub fn get_into(&self, key: &[u8], buf: &mut Vec<u8>) -> Result<bool> {
        let (seq, mem, imm, current) = {
            let core = self.core.lock().unwrap();
            let seq = self.vset.read().unwrap().last_seq;
            let (mem, imm, current) = self.capture(&core);
            (seq, mem, imm, current)
        };
        match self.do_get(seq, key, &mem, &imm, &current)? {
            Some(v) => {
                buf.clear();
                buf.extend_from_slice(&v);
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

impl DB {
    // SIZES //

    /// get_approximate_sizes returns the approximate number of bytes of file system space used
    /// by keys in each of the given ranges. The result vector has one entry per input range.
    ///
    /// Note that the returned sizes measure file system space usage, so if the user data
    /// compresses by a factor of ten, the returned sizes will be one-tenth the size of the
    /// corresponding user data size. Also, the sizes only reflect on-disk SSTable data; keys
    /// that exist solely in the memtable will not contribute to the returned sizes.
    pub fn get_approximate_sizes(&self, ranges: &[(&[u8], &[u8])]) -> Vec<u64> {
        let vset = self.vset.read().unwrap();
        let current = vset.current();
        ranges
            .iter()
            .map(|(start, limit)| {
                let start_ikey = LookupKey::new(start, MAX_SEQUENCE_NUMBER);
                let limit_ikey = LookupKey::new(limit, MAX_SEQUENCE_NUMBER);
                let start_offset =
                    vset.approximate_offset(&current, start_ikey.internal_key()) as u64;
                let limit_offset =
                    vset.approximate_offset(&current, limit_ikey.internal_key()) as u64;
                limit_offset.saturating_sub(start_offset)
            })
            .collect()
    }
}

impl DB {
    // ITERATOR //

    /// new_iter returns a DBIterator over the current state of the database. The iterator will not
    /// return elements added to the database after its creation.
    pub fn new_iter(&self) -> Result<DBIterator> {
        let snapshot = self.get_snapshot();
        self.new_iter_at(snapshot)
    }

    /// new_iter_at returns a DBIterator at the supplied snapshot. The memtable/immutable-memtable
    /// iterators and the current version are captured together under one brief core lock, so the
    /// iterator sees a coherent view even while writers run concurrently (newly-inserted keys may or
    /// may not appear, matching LevelDB's live-memtable iterator semantics).
    pub fn new_iter_at(&self, ss: Snapshot) -> Result<DBIterator> {
        let merge = {
            let core = self.core.lock().unwrap();
            self.merge_iterators(&core)?
        };
        Ok(DBIterator::new(
            self.opt.cmp.clone(),
            self.vset.clone(),
            merge,
            ss,
        ))
    }

    /// merge_iterators produces a MergingIter merging the entries in the memtable, the immutable
    /// memtable, and table files from all levels. Called with the core lock held so the captured set
    /// is consistent.
    fn merge_iterators(&self, core: &DbCore) -> Result<MergingIter> {
        let mut iters: Vec<Box<dyn LdbIterator>> = vec![];
        if core.mem.len() > 0 {
            iters.push(Box::new(core.mem.iter()));
        }
        if let Some(ref imm) = core.imm {
            if imm.len() > 0 {
                iters.push(Box::new(imm.iter()));
            }
        }

        // Add iterators for table files.
        let current = self.vset.read().unwrap().current();
        let current = current.read().unwrap();
        iters.extend(current.new_iters()?);

        Ok(MergingIter::new(self.internal_cmp.clone(), iters))
    }
}

impl DB {
    // SNAPSHOTS //

    /// Returns a snapshot at the current state. It can be used to retrieve entries from the
    /// database as they were at an earlier point in time.
    pub fn get_snapshot(&self) -> Snapshot {
        let mut core = self.core.lock().unwrap();
        // last_seq under the core lock is consistent with concurrent writers' visibility.
        let seq = self.vset.read().unwrap().last_seq;
        core.snaps.new_snapshot(seq)
    }
}

impl DB {
    // STATISTICS //
    fn add_stats(core: &mut DbCore, level: usize, cs: CompactionStats) {
        assert!(level < NUM_LEVELS);
        core.cstats[level].add(cs);
    }

    /// record_read_sample charges a read sample for `k` and, if that marks a seek-compaction
    /// candidate, synchronously runs the resulting compaction. This is the DB-level equivalent of
    /// C++ DBImpl::RecordReadSample (db/db_impl.cc:1180), which calls MaybeScheduleCompaction when
    /// RecordReadSample returns true. The detached DBIterator uses the same underlying
    /// VersionSet::record_read_sample but cannot run a compaction itself, so it relies on the
    /// marked candidate being picked up by the next write/compaction cycle (see
    /// DBIterator::record_read_sample).
    pub fn record_read_sample(&self, k: InternalKey<'_>) {
        if self.vset.read().unwrap().record_read_sample(k) {
            let mut core = self.core.lock().unwrap();
            if let Err(e) = self.maybe_do_compaction_locked(&mut core) {
                log!(self.opt.log, "record_read_sample: compaction failed: {}", e);
            }
        }
    }
}

impl DB {
    // COMPACTIONS //

    /// num_level_0_files returns the number of files currently in level 0 of the current version.
    /// Used to drive L0 write throttling (slowdown/stop triggers).
    fn num_level_0_files(&self) -> usize {
        self.current().read().unwrap().num_level_files(0)
    }

    /// make_room_for_write ensures there is room for a new write. It applies L0 backpressure
    /// (mirroring C++ DBImpl::MakeRoomForWrite, db/db_impl.cc) and, if the memtable has become too
    /// large, switches to a new memtable and triggers a compaction.
    ///
    /// The C++ implementation runs in a loop and waits on a background-compaction condvar at the
    /// slowdown/stop points. rusty-leveldb has no background compaction thread (compactions run
    /// synchronously), so instead of waiting we drive compaction synchronously to bring L0 back
    /// under the stop trigger. Each drive step is bounded so a compaction that cannot reduce L0
    /// (already minimal, or erroring) breaks out rather than spinning forever.
    ///
    /// This runs on the FRONT writer while it holds the core lock (passed in as `core`). It returns
    /// the guard back so the caller keeps the lock. The only point where the lock is released is the
    /// 1ms slowdown sleep -- sleeping while holding the core lock would block every reader's snapshot
    /// capture and every other writer, so we drop the guard around the sleep and re-acquire it,
    /// mirroring C++ MakeRoomForWrite, which unlocks mutex_ around SleepForMicroseconds.
    fn make_room_for_write<'a>(
        &'a self,
        mut core: MutexGuard<'a, DbCore>,
        force: bool,
    ) -> (MutexGuard<'a, DbCore>, Result<()>) {
        // allow_delay is honored at most once per call, matching the C++ "do not delay a single
        // write more than once" comment.
        let mut allow_delay = !force;

        loop {
            if allow_delay && self.num_level_0_files() >= L0_SLOWDOWN_WRITES_TRIGGER {
                // We are getting close to hitting a hard limit on the number of L0 files. Rather
                // than delaying a single write by a long time when we hit the hard limit, start
                // delaying each individual write by 1ms to let compaction catch up. Release the core
                // lock around the sleep.
                drop(core);
                self.opt.env.sleep_for(1000);
                core = self.core.lock().unwrap();
                allow_delay = false;
                continue;
            }

            if !force && core.mem.approx_mem_usage() < self.opt.write_buffer_size
                || core.mem.len() == 0
            {
                // There is room in the current memtable (or it is empty).
                return (core, Ok(()));
            }

            // The current memtable is full. If a previous memtable is still pending compaction, or
            // there are too many L0 files, drive compaction synchronously to make progress. In the
            // C++ code these are the two branches that wait on the background-work condvar; here we
            // compact in-line instead.
            if core.imm.is_some() {
                log!(self.opt.log, "Current memtable full; compacting...");
                if let Err(e) = self.maybe_do_compaction_locked(&mut core) {
                    return (core, Err(e));
                }
                continue;
            }

            if self.num_level_0_files() >= L0_STOP_WRITES_TRIGGER {
                log!(self.opt.log, "Too many L0 files; compacting...");
                // Drive compaction until L0 drops below the stop trigger. Bound the number of
                // iterations and bail out if a step makes no progress, to avoid an infinite loop
                // when compaction cannot reduce L0 any further.
                let mut iterations = 0;
                while self.num_level_0_files() >= L0_STOP_WRITES_TRIGGER {
                    let before = self.num_level_0_files();
                    if let Err(e) = self.maybe_do_compaction_locked(&mut core) {
                        return (core, Err(e));
                    }
                    iterations += 1;
                    if self.num_level_0_files() >= before || iterations >= L0_STOP_WRITES_TRIGGER {
                        // No progress (or compaction can no longer help): stop driving and proceed
                        // with the write rather than spinning forever.
                        break;
                    }
                }
                // Fall through to the memtable switch below. We must NOT `continue` here: if
                // compaction cannot bring L0 back under the stop trigger, re-entering the outer
                // loop would re-run this bounded drive indefinitely (its iteration counter resets
                // every entry). Proceeding to switch the memtable guarantees forward progress and
                // a return, mirroring the C++ behavior of making room and returning.
            }

            // Switch to a new memtable and trigger compaction of the old one.
            let logn = self.vset.write().unwrap().new_file_number();
            let logf = self
                .opt
                .env
                .open_writable_file(Path::new(&log_file_name(&self.path, logn)));

            match logf {
                Ok(log) => {
                    {
                        let mut ls = self.log.lock().unwrap();
                        ls.log = Some(LogWriter::new(BufWriter::new(log)));
                        ls.log_num = Some(logn);
                    }

                    let imm = mem::replace(&mut core.mem, MemTable::new(self.opt.cmp.clone()));
                    core.imm = Some(imm);
                    let r = self.maybe_do_compaction_locked(&mut core);
                    return (core, r);
                }
                Err(e) => {
                    self.vset.write().unwrap().reuse_file_number(logn);
                    return (core, Err(e));
                }
            }
        }
    }

    /// maybe_do_compaction starts a blocking compaction if it makes sense. `&self` entry point used
    /// by open/recovery and tests; locks the core and delegates.
    fn maybe_do_compaction(&self) -> Result<()> {
        let mut core = self.core.lock().unwrap();
        self.maybe_do_compaction_locked(&mut core)
    }

    /// maybe_do_compaction_locked is the compaction driver; runs with the core lock held.
    fn maybe_do_compaction_locked(&self, core: &mut DbCore) -> Result<()> {
        if core.imm.is_some() {
            self.compact_memtable(core)?;
        }
        // Issue #34 PR #36: after compacting a memtable into an L0 file, it is possible that the
        // L0 files need to be merged and promoted.
        if self.vset.read().unwrap().needs_compaction() {
            let c = self.vset.write().unwrap().pick_compaction();
            if let Some(c) = c {
                self.start_compaction(core, c)
            } else {
                Ok(())
            }
        } else {
            Ok(())
        }
    }

    /// compact_range triggers an immediate compaction on the specified key range. Repeatedly
    /// calling this without actually adding new keys is not useful.
    ///
    /// Compactions in general will cause the database to find entries more quickly, and take up
    /// less space on disk.
    pub fn compact_range(&self, from: &[u8], to: &[u8]) -> Result<()> {
        let mut max_level = 1;
        {
            let v = self.vset.read().unwrap().current();
            let v = v.read().unwrap();
            for l in 1..NUM_LEVELS - 1 {
                if v.overlap_in_level(l, from, to) {
                    max_level = l;
                }
            }
        }

        // Compact the memtable first, serialized through the writer queue: a group leader inserts
        // into `mem` with the core lock RELEASED, so rotating `mem` out from under it here (by just
        // taking the core lock) would lose its acknowledged writes. Taking a turn as the front
        // writer is what makes the forced rotation safe (C++: CompactRange ->
        // TEST_CompactMemTable -> Write(nullptr) goes through the same queue).
        self.force_memtable_compaction()?;

        // Hold the core lock for the table compactions below (they never touch `mem`, so they can
        // run alongside a concurrent group leader's unlocked WAL/memtable phase).
        let mut core = self.core.lock().unwrap();

        let mut ifrom = LookupKey::new(from, MAX_SEQUENCE_NUMBER)
            .internal_key()
            .to_vec();
        let iend = LookupKey::new_full(to, 0, ValueType::TypeDeletion);

        for l in 0..max_level + 1 {
            loop {
                let c_ = self
                    .vset
                    .write()
                    .unwrap()
                    .compact_range(l, &ifrom, iend.internal_key());
                if let Some(c) = c_ {
                    // Update ifrom to the largest key of the last file in this compaction.
                    let ix = c.num_inputs(0) - 1;
                    ifrom.clone_from(&c.input(0, ix).largest);
                    self.start_compaction(&mut core, c)?;
                } else {
                    break;
                }
            }
        }
        Ok(())
    }

    /// start_compaction dispatches the different kinds of compactions depending on the current
    /// state of the database. Runs with the core lock held.
    fn start_compaction(&self, core: &mut DbCore, mut compaction: Compaction) -> Result<()> {
        if compaction.is_trivial_move() {
            assert_eq!(1, compaction.num_inputs(0));
            let f = compaction.input(0, 0);
            let num = f.num;
            let size = f.size;
            let level = compaction.level();

            compaction.edit().delete_file(level, num);
            compaction.edit().add_file(level + 1, f);

            let r = self
                .vset
                .write()
                .unwrap()
                .log_and_apply(compaction.into_edit());
            if let Err(e) = r {
                log!(self.opt.log, "trivial move failed: {}", e);
                Err(e)
            } else {
                log!(
                    self.opt.log,
                    "Moved num={} bytes={} from L{} to L{}",
                    num,
                    size,
                    level,
                    level + 1
                );
                log!(
                    self.opt.log,
                    "Summary: {}",
                    self.vset.read().unwrap().current_summary()
                );
                Ok(())
            }
        } else {
            let smallest = if core.snaps.empty() {
                self.vset.read().unwrap().last_seq
            } else {
                core.snaps.oldest()
            };
            let mut state = CompactionState::new(compaction, smallest);
            if let Err(e) = self.do_compaction_work(core, &mut state) {
                state.cleanup(self.opt.env.as_ref(), &self.path);
                log!(self.opt.log, "Compaction work failed: {}", e);
                // Match C++ LevelDB (db/db_impl.cc): InstallCompactionResults is
                // only invoked when the compaction status is ok. Installing the
                // version edit here would delete the input files while having
                // zero or partial outputs, causing data loss. Cleanup has
                // already run above, so propagate the error.
                return Err(e);
            }
            self.install_compaction_results(state)?;
            log!(
                self.opt.log,
                "Compaction finished: {}",
                self.vset.read().unwrap().current_summary()
            );

            self.delete_obsolete_files()
        }
    }

    fn compact_memtable(&self, core: &mut DbCore) -> Result<()> {
        assert!(core.imm.is_some());

        let mut ve = VersionEdit::new();
        let base = self.current();

        let imm = core.imm.take().unwrap();
        if let Err(e) = self.write_l0_table(core, &imm, &mut ve, Some(&base.read().unwrap())) {
            core.imm = Some(imm);
            return Err(e);
        }
        let logn = self.log.lock().unwrap().log_num.unwrap_or(0);
        ve.set_log_num(logn);
        self.vset.write().unwrap().log_and_apply(ve)?;
        if let Err(e) = self.delete_obsolete_files() {
            log!(self.opt.log, "Error deleting obsolete files: {}", e);
        }
        Ok(())
    }

    /// write_l0_table writes the given memtable to a table file.
    fn write_l0_table(
        &self,
        core: &mut DbCore,
        memt: &MemTable,
        ve: &mut VersionEdit,
        base: Option<&Version>,
    ) -> Result<()> {
        let start_ts = self.opt.env.micros();
        let num = self.vset.write().unwrap().new_file_number();
        log!(self.opt.log, "Start write of L0 table {:06}", num);
        let fmd = build_table(&self.path, &self.opt, memt.iter(), num)?;
        log!(self.opt.log, "L0 table {:06} has {} bytes", num, fmd.size);

        // Wrote empty table.
        if fmd.size == 0 {
            self.vset.write().unwrap().reuse_file_number(num);
            return Ok(());
        }

        let cache_result = self.cache.write().unwrap().get_table(num);
        if let Err(e) = cache_result {
            log!(
                self.opt.log,
                "L0 table {:06} not returned by cache: {}",
                num,
                e
            );
            let _ = self
                .opt
                .env
                .delete(Path::new(&table_file_name(&self.path, num)));
            return Err(e);
        }

        let stats = CompactionStats {
            micros: self.opt.env.micros() - start_ts,
            written: fmd.size,
            ..Default::default()
        };

        let mut level = 0;
        if let Some(b) = base {
            level = b.pick_memtable_output_level(
                parse_internal_key(&fmd.smallest).2,
                parse_internal_key(&fmd.largest).2,
            );
        }

        Self::add_stats(core, level, stats);
        ve.add_file(level, fmd);

        Ok(())
    }

    fn do_compaction_work(&self, core: &mut DbCore, cs: &mut CompactionState) -> Result<()> {
        {
            let current = self.vset.read().unwrap().current();
            assert!(
                current
                    .read()
                    .unwrap()
                    .num_level_files(cs.compaction.level())
                    > 0
            );
            assert!(cs.builder.is_none());
        }
        let start_ts = self.opt.env.micros();
        log!(
            self.opt.log,
            "Compacting {} files at L{} and {} files at L{}",
            cs.compaction.num_inputs(0),
            cs.compaction.level(),
            cs.compaction.num_inputs(1),
            cs.compaction.level() + 1
        );

        let mut input = self
            .vset
            .read()
            .unwrap()
            .make_input_iterator(&cs.compaction)?;
        input.seek_to_first();

        let mut last_seq_for_key = MAX_SEQUENCE_NUMBER;

        let mut have_ukey = false;
        let mut current_ukey = vec![];

        while input.valid() {
            // TODO: Do we need to do a memtable compaction here? Probably not, in the sequential
            // case.
            let (key_bytes, val_bytes) = input.current().expect("Iterator should be valid here");

            if cs.compaction.should_stop_before(&key_bytes) && cs.builder.is_some() {
                self.finish_compaction_output(cs)?;
            }
            let (ktyp, seq, ukey) = parse_internal_key(&key_bytes);
            if seq == 0 {
                // Parsing failed.
                log!(self.opt.log, "Encountered seq=0 in key: {:?}", &key_bytes);
                last_seq_for_key = MAX_SEQUENCE_NUMBER;
                have_ukey = false;
                current_ukey.clear();
                input.advance();
                continue;
            }

            if !have_ukey || self.opt.cmp.cmp(ukey, &current_ukey) != Ordering::Equal {
                // First occurrence of this key.
                current_ukey.clear();
                current_ukey.extend_from_slice(ukey);
                have_ukey = true;
                last_seq_for_key = MAX_SEQUENCE_NUMBER;
            }

            // We can omit the key under the following conditions:
            if last_seq_for_key <= cs.smallest_seq {
                last_seq_for_key = seq;
                input.advance();
                continue;
            }
            // Entry is deletion; no older version is observable by any snapshot; and all entries
            // in compacted levels with smaller sequence numbers will
            if ktyp == ValueType::TypeDeletion
                && seq <= cs.smallest_seq
                && cs.compaction.is_base_level_for(ukey)
            {
                last_seq_for_key = seq;
                input.advance();
                continue;
            }

            last_seq_for_key = seq;

            if cs.builder.is_none() {
                let fnum = self.vset.write().unwrap().new_file_number();
                let fmd = FileMetaData {
                    num: fnum,
                    ..Default::default()
                };

                let fname = table_file_name(&self.path, fnum);
                let f = self.opt.env.open_writable_file(Path::new(&fname))?;
                let f = Box::new(BufWriter::new(f));
                cs.builder = Some(TableBuilder::new(self.opt.clone(), f));
                cs.outputs.push(fmd);
            }
            if cs.builder.as_ref().unwrap().entries() == 0 {
                cs.current_output().smallest.clone_from(&key_bytes);
            }
            cs.current_output().largest.clone_from(&key_bytes);
            cs.builder.as_mut().unwrap().add(&key_bytes, &val_bytes)?;
            // NOTE: Adjust max file size based on level.
            if cs.builder.as_ref().unwrap().size_estimate() > self.opt.max_file_size {
                self.finish_compaction_output(cs)?;
            }

            input.advance();
        }

        if cs.builder.is_some() {
            self.finish_compaction_output(cs)?;
        }

        let mut stats = CompactionStats {
            micros: self.opt.env.micros() - start_ts,
            ..Default::default()
        };
        for parent in 0..2 {
            for inp in 0..cs.compaction.num_inputs(parent) {
                stats.read += cs.compaction.input(parent, inp).size;
            }
        }
        for output in &cs.outputs {
            stats.written += output.size;
        }
        core.cstats[cs.compaction.level()].add(stats);
        Ok(())
    }

    fn finish_compaction_output(&self, cs: &mut CompactionState) -> Result<()> {
        assert!(cs.builder.is_some());
        let output_num = cs.current_output().num;
        assert!(output_num > 0);

        // The original checks if the input iterator has an OK status. For this, we'd need to
        // extend the LdbIterator interface though -- let's see if we can without for now.
        // (it's not good for corruptions, in any case)
        let b = cs.builder.take().unwrap();
        let entries = b.entries();
        let bytes = b.finish()?;
        cs.total_bytes += bytes;

        cs.current_output().size = bytes;

        if entries > 0 {
            // Verify that table can be used. (Separating get_table() because borrowing in an if
            // let expression is dangerous).
            let r = self.cache.write().unwrap().get_table(output_num);
            if let Err(e) = r {
                log!(self.opt.log, "New table can't be read: {}", e);
                return Err(e);
            }
            log!(
                self.opt.log,
                "New table num={}: keys={} size={}",
                output_num,
                entries,
                bytes
            );
        }
        Ok(())
    }

    fn install_compaction_results(&self, mut cs: CompactionState) -> Result<()> {
        log!(
            self.opt.log,
            "Compacted {} L{} files + {} L{} files => {}B",
            cs.compaction.num_inputs(0),
            cs.compaction.level(),
            cs.compaction.num_inputs(1),
            cs.compaction.level() + 1,
            cs.total_bytes
        );
        cs.compaction.add_input_deletions();
        let level = cs.compaction.level();
        for output in &cs.outputs {
            cs.compaction.edit().add_file(level + 1, output.clone());
        }
        self.vset
            .write()
            .unwrap()
            .log_and_apply(cs.compaction.into_edit())
    }
}

impl Drop for DB {
    fn drop(&mut self) {
        self.flush().ok();
        let _ = self.release_lock();
    }
}

struct CompactionState {
    compaction: Compaction,
    smallest_seq: SequenceNumber,
    outputs: Vec<FileMetaData>,
    builder: Option<TableBuilder<Box<dyn Write>>>,
    total_bytes: usize,
}

impl CompactionState {
    fn new(c: Compaction, smallest: SequenceNumber) -> CompactionState {
        CompactionState {
            compaction: c,
            smallest_seq: smallest,
            outputs: vec![],
            builder: None,
            total_bytes: 0,
        }
    }

    fn current_output(&mut self) -> &mut FileMetaData {
        let len = self.outputs.len();
        &mut self.outputs[len - 1]
    }

    /// cleanup cleans up after an aborted compaction.
    fn cleanup<P: AsRef<Path>>(&mut self, env: &dyn Env, name: P) {
        for o in self.outputs.drain(..) {
            let name = table_file_name(name.as_ref(), o.num);
            let _ = env.delete(&name);
        }
    }
}

#[derive(Debug, Default)]
struct CompactionStats {
    micros: u64,
    read: usize,
    written: usize,
}

impl CompactionStats {
    fn add(&mut self, cs: CompactionStats) {
        self.micros += cs.micros;
        self.read += cs.read;
        self.written += cs.written;
    }
}

pub fn build_table<I: LdbIterator, P: AsRef<Path>>(
    dbname: P,
    opt: &Options,
    mut from: I,
    num: FileNum,
) -> Result<FileMetaData> {
    from.reset();
    let filename = table_file_name(dbname.as_ref(), num);

    let (mut kbuf, mut vbuf) = (vec![], vec![]);
    let mut firstkey = None;
    // lastkey is what remains in kbuf.

    // Clean up file if write fails at any point.
    //
    // TODO: Replace with catch {} when available.
    let r = (|| -> Result<()> {
        let f = opt.env.open_writable_file(Path::new(&filename))?;
        let f = BufWriter::new(f);
        let mut builder = TableBuilder::new(opt.clone(), f);
        while from.advance() {
            if let Some((key_bytes, val_bytes)) = from.current() {
                kbuf = key_bytes;
                vbuf = val_bytes;
                if firstkey.is_none() {
                    firstkey = Some(kbuf.clone());
                }
                builder.add(&kbuf, &vbuf)?;
            } else {
                panic!("Iterator should be valid here");
            }
        }
        builder.finish()?;
        Ok(())
    })();

    if let Err(e) = r {
        let _ = opt.env.delete(Path::new(&filename));
        return Err(e);
    }

    let mut md = FileMetaData::default();
    match firstkey {
        None => {
            let _ = opt.env.delete(Path::new(&filename));
        }
        Some(key) => {
            md.num = num;
            md.size = opt.env.size_of(Path::new(&filename))?;
            md.smallest = key;
            md.largest = kbuf;
        }
    }
    Ok(md)
}

fn log_file_name(db: &Path, num: FileNum) -> PathBuf {
    db.join(format!("{:06}.log", num))
}

fn lock_file_name(db: &Path) -> PathBuf {
    db.join("LOCK")
}

/// Destroys the database at the given path, deleting all files that belong to it.
///
/// This mirrors C++ LevelDB's `DestroyDB`. It acquires the database lock to ensure no other
/// process or instance is using the database, then deletes all recognized database files (log
/// files, table files, descriptor/manifest files, the CURRENT file, temp files, and info log
/// files). The lock file is deleted last, after unlocking. Finally, the directory itself is
/// removed.
///
/// If the directory does not exist (i.e. `children()` fails), `Ok(())` is returned — there is
/// nothing to destroy. If the lock cannot be acquired (another instance holds it), the lock
/// error is returned and no files are deleted.
///
/// The first deletion error encountered is tracked and returned at the end, but deletion
/// continues for the remaining files.
pub fn destroy_db<P: AsRef<Path>>(name: P, opt: Options) -> Result<()> {
    let dir = name.as_ref();
    let env = opt.env.as_ref();

    // List directory children. If the directory doesn't exist, return Ok(()).
    let children = match env.children(dir) {
        Ok(c) => c,
        Err(_) => return Ok(()),
    };

    // Acquire the DB file lock. If another process/instance holds it, return the error.
    let lockname = lock_file_name(dir);
    let lock = env.lock(&lockname)?;

    let mut first_error: Option<crate::error::Status> = None;

    // Delete all recognized DB files except the lock file.
    for child in &children {
        if let Ok((_num, typ)) = parse_file_name(child) {
            if typ == FileType::DBLock {
                // Lock file is deleted last.
                continue;
            }
            let full_path = dir.join(child);
            if let Err(e) = env.delete(&full_path) {
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }
        // Files that don't parse as DB files are skipped (not deleted).
    }

    // Unlock and delete the lock file, then remove the directory.
    // Ignore errors from unlock/lock-delete/rmdir — the state is already gone.
    let _ = env.unlock(lock);
    let _ = env.delete(&lockname);
    let _ = env.rmdir(dir);

    match first_error {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Repairs a LevelDB database at the given path, recovering as much data as possible.
///
/// This mirrors C++ LevelDB's `RepairDB` (db/repair.cc). The repair process:
/// 1. **FindFiles**: scans the directory for log files, table files, and manifest files,
///    tracking the maximum file number seen.
/// 2. **ConvertLogFilesToTables**: replays each WAL log file into a memtable and writes it out
///    as a new SSTable, then archives the log file.
/// 3. **ExtractMetaData**: opens every table file (pre-existing + newly converted from logs),
///    iterates it to determine smallest/largest internal keys and the maximum sequence number.
///    Tables that cannot be read are archived (moved to a `lost/` subdirectory).
/// 4. **WriteDescriptor**: writes a brand-new MANIFEST containing all recovered tables at
///    level 0, sets CURRENT to point at it, and archives old manifests.
///
/// After `repair_db`, a subsequent `DB::open` should succeed and see the recovered data.
/// Some data may be lost if files were irrecoverably corrupted.
pub fn repair_db<P: AsRef<Path>>(name: P, opt: Options) -> Result<()> {
    let dbname = name.as_ref().to_owned();
    let env = opt.env.clone();

    // Ensure the directory exists.
    let _ = env.mkdir(&dbname);

    // -- Phase 1: FindFiles --
    let filenames = env.children(&dbname)?;
    if filenames.is_empty() {
        return err(StatusCode::IOError, "repair found no files");
    }

    let mut log_numbers: Vec<FileNum> = Vec::new();
    let mut table_numbers: Vec<FileNum> = Vec::new();
    let mut manifests: Vec<PathBuf> = Vec::new();
    let mut next_file_number: FileNum = 1;

    for file in &filenames {
        if let Ok((num, typ)) = parse_file_name(file) {
            match typ {
                FileType::Descriptor => {
                    manifests.push(file.clone());
                }
                _ => {
                    if num + 1 > next_file_number {
                        next_file_number = num + 1;
                    }
                    match typ {
                        FileType::Log => log_numbers.push(num),
                        FileType::Table => table_numbers.push(num),
                        _ => {} // Ignore other files
                    }
                }
            }
        }
    }

    // -- Phase 2: ConvertLogFilesToTables --
    for &log_num in &log_numbers {
        let log_path = log_file_name(&dbname, log_num);
        match convert_log_to_table(&dbname, &opt, log_num, &mut next_file_number) {
            Ok(Some(table_num)) => {
                table_numbers.push(table_num);
            }
            Ok(None) => {
                // Empty log, no table produced.
            }
            Err(e) => {
                log!(
                    opt.log,
                    "Log #{}: ignoring conversion error: {}",
                    log_num,
                    e
                );
            }
        }
        archive_file(env.as_ref(), &dbname, &log_path);
    }

    // -- Phase 3: ExtractMetaData --
    // For each table file, open it, scan its entries, and build FileMetaData.
    let cache = share(TableCache::new(
        &dbname,
        opt.clone(),
        share(Cache::new(opt.block_cache_capacity_bytes)),
        10, // Small cache since we open each table once.
    ));

    let mut tables: Vec<RepairTableInfo> = Vec::new();
    for &num in &table_numbers {
        match scan_table(&dbname, &opt, &cache, num) {
            Ok(info) => {
                tables.push(info);
            }
            Err(e) => {
                log!(opt.log, "Table #{}: dropped: {}", num, e);
                archive_file(env.as_ref(), &dbname, &table_file_name(&dbname, num));
            }
        }
    }

    // -- Phase 4: WriteDescriptor --
    // Compute the maximum sequence number across all tables.
    let mut max_sequence: SequenceNumber = 0;
    for t in &tables {
        if t.max_sequence > max_sequence {
            max_sequence = t.max_sequence;
        }
    }

    // Build a VersionEdit with all recovered tables at level 0.
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.id());
    edit.set_log_num(0);
    edit.set_next_file(next_file_number);
    edit.set_last_seq(max_sequence);

    for t in &tables {
        edit.add_file(0, t.meta.clone());
    }

    // Write the edit as a new MANIFEST file (descriptor number 1).
    let tmp = dbname.join(format!("{:06}.dbtmp", 1));
    {
        let manifest_file = env.open_writable_file(Path::new(&tmp))?;
        let mut lw = LogWriter::new(manifest_file);
        lw.add_record(&edit.encode())?;
        lw.flush()?;
        lw.sync()?;
    }

    // Archive old manifests.
    for manifest in &manifests {
        archive_file(env.as_ref(), &dbname, &dbname.join(manifest));
    }

    // Install new manifest: rename temp to MANIFEST-000001.
    let new_manifest = manifest_file_name(&dbname, 1);
    env.rename(Path::new(&tmp), Path::new(&new_manifest))?;

    // Set CURRENT to point at the new manifest.
    set_current_file(env.as_ref(), &dbname, 1)?;

    Ok(())
}

/// Replays a single WAL log file into a memtable and writes it as a new SSTable.
/// Returns the table number of the new table, or None if the log was empty.
fn convert_log_to_table(
    dbname: &Path,
    opt: &Options,
    log_num: FileNum,
    next_file_number: &mut FileNum,
) -> Result<Option<FileNum>> {
    let filename = log_file_name(dbname, log_num);
    let logfile = opt.env.open_sequential_file(Path::new(&filename))?;
    let cmp: Arc<dyn Cmp + Send + Sync> = opt.cmp.clone();

    let mut logreader = LogReader::new(logfile, true);
    let mut scratch = vec![];
    let mem = MemTable::new(cmp);
    let mut batch = WriteBatch::new();

    loop {
        let len = match logreader.read(&mut scratch) {
            Ok(0) => break,
            Ok(len) => len,
            Err(e) => {
                log!(
                    opt.log,
                    "Log #{}: stopping replay at corruption: {}",
                    log_num,
                    e
                );
                break;
            }
        };
        if len < 12 {
            log!(
                opt.log,
                "Log #{}: record shorter than 12B, skipping",
                log_num
            );
            continue;
        }

        batch.set_contents(&scratch);
        if let Err(e) = batch.insert_into_memtable(batch.sequence(), &mem) {
            log!(opt.log, "Log #{}: ignoring insert error: {}", log_num, e);
            // Keep going with rest of file (C++ sets status to OK and continues).
        }
        batch.clear();
    }

    if mem.len() == 0 {
        return Ok(None);
    }

    // Write the memtable out as a new table file.
    let table_num = *next_file_number;
    *next_file_number += 1;

    let fmd = build_table(dbname, opt, mem.iter(), table_num)?;
    if fmd.size == 0 {
        return Ok(None);
    }

    Ok(Some(table_num))
}

/// Metadata extracted from scanning a single table file.
struct RepairTableInfo {
    meta: FileMetaData,
    max_sequence: SequenceNumber,
}

/// Opens and scans a table file to extract its metadata (smallest/largest key, max sequence).
fn scan_table(
    dbname: &Path,
    opt: &Options,
    cache: &Shared<TableCache>,
    num: FileNum,
) -> Result<RepairTableInfo> {
    // Get file size.
    let fname = table_file_name(dbname, num);
    let file_size = opt.env.size_of(Path::new(&fname))?;

    // Open the table through the cache and iterate.
    let tbl = cache.write().unwrap().get_table(num)?;
    let mut iter = tbl.iter();

    let mut smallest: Option<Vec<u8>> = None;
    let mut largest: Option<Vec<u8>> = None;
    let mut max_sequence: SequenceNumber = 0;

    while iter.advance() {
        if let Some((key, _val)) = iter.current() {
            let (_, seq, _) = parse_internal_key(&key);

            if smallest.is_none() {
                smallest = Some(key.clone());
            }
            largest = Some(key);

            if seq > max_sequence {
                max_sequence = seq;
            }
        }
    }

    match (smallest, largest) {
        (Some(s), Some(l)) => Ok(RepairTableInfo {
            meta: FileMetaData {
                num,
                size: file_size,
                smallest: s,
                largest: l,
                ..Default::default()
            },
            max_sequence,
        }),
        _ => err(StatusCode::Corruption, "table is empty"),
    }
}

/// Archives a file by moving it into a `lost/` subdirectory within the database directory.
/// If the move fails, the file is left in place (no data is destroyed).
fn archive_file(env: &dyn Env, dbname: &Path, file_path: &Path) {
    let lost_dir = dbname.join("lost");
    let _ = env.mkdir(&lost_dir); // Ignore error (may already exist).
    if let Some(file_name) = file_path.file_name() {
        let new_path = lost_dir.join(file_name);
        // Best-effort rename; if it fails the file stays in place (safe).
        let _ = env.rename(file_path, &new_path);
    }
}

/// open_info_log opens an info log file in the given database. It transparently returns a
/// /dev/null logger in case the open fails.
fn open_info_log<E: Env + ?Sized, P: AsRef<Path>>(env: &E, db: P) -> Logger {
    let db = db.as_ref();
    let logfilename = db.join("LOG");
    let oldlogfilename = db.join("LOG.old");
    let _ = env.mkdir(Path::new(db));
    if let Ok(e) = env.exists(Path::new(&logfilename)) {
        if e {
            let _ = env.rename(Path::new(&logfilename), Path::new(&oldlogfilename));
        }
    }
    if let Ok(w) = env.open_writable_file(Path::new(&logfilename)) {
        Logger(w)
    } else {
        Logger(Box::new(io::sink()))
    }
}

#[cfg(test)]
pub mod testutil {
    use super::*;

    use crate::version::testutil::make_version;

    /// build_db creates a database filled with the tables created by make_version().
    pub fn build_db() -> (DB, Options) {
        let name = "db";
        let (v, mut opt) = make_version();
        opt.reuse_logs = false;
        opt.reuse_manifest = false;
        let mut ve = VersionEdit::new();
        ve.set_comparator_name(opt.cmp.id());
        ve.set_log_num(0);
        // 9 files + 1 manifest we write below.
        ve.set_next_file(11);
        // 30 entries in these tables.
        ve.set_last_seq(30);

        for l in 0..NUM_LEVELS {
            for f in &v.files[l] {
                ve.add_file(l, f.read().unwrap().clone());
            }
        }

        let manifest = manifest_file_name(name, 10);
        let manifest_file = opt.env.open_writable_file(Path::new(&manifest)).unwrap();
        let mut lw = LogWriter::new(manifest_file);
        lw.add_record(&ve.encode()).unwrap();
        lw.flush().unwrap();
        set_current_file(opt.env.as_ref(), name, 10).unwrap();

        (DB::open(name, opt.clone()).unwrap(), opt)
    }

    /// set_file_to_compact ensures that the specified table file will be compacted next.
    pub fn set_file_to_compact(db: &mut DB, num: FileNum) {
        let v = db.current();
        let mut v = v.write().unwrap();

        let mut ftc = None;
        for l in 0..NUM_LEVELS {
            for f in &v.files[l] {
                if f.read().unwrap().num == num {
                    ftc = Some((f.clone(), l));
                }
            }
        }
        if let Some((f, l)) = ftc {
            v.file_to_compact = Some(f);
            v.file_to_compact_lvl = l;
        } else {
            panic!("file number not found");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testutil::{build_db, set_file_to_compact};
    use super::*;

    use crate::error::Status;
    use crate::key_types::LookupKey;
    use crate::mem_env::MemEnv;
    use crate::options;
    use crate::test_util::LdbIteratorIter;
    use crate::version::testutil::make_version;

    #[test]
    fn test_db_impl_open_info_log() {
        let e = MemEnv::new();
        let first_log_size;
        {
            let l = Some(share(open_info_log(&e, "abc")));
            assert!(e.exists(&Path::new("abc").join("LOG")).unwrap());
            log!(l, "hello {}", "world");
            first_log_size = e.size_of(&Path::new("abc").join("LOG")).unwrap();
            // "hello world" + newline + timestamp prefix
            assert!(first_log_size > 12);
        }
        {
            let l = Some(share(open_info_log(&e, "abc")));
            assert!(e.exists(&Path::new("abc").join("LOG.old")).unwrap());
            assert!(e.exists(&Path::new("abc").join("LOG")).unwrap());
            assert_eq!(
                first_log_size,
                e.size_of(&Path::new("abc").join("LOG.old")).unwrap()
            );
            assert_eq!(0, e.size_of(&Path::new("abc").join("LOG")).unwrap());
            log!(l, "something else");
            log!(l, "and another {}", 1);

            let mut s = String::new();
            let mut r = e
                .open_sequential_file(&Path::new("abc").join("LOG"))
                .unwrap();
            r.read_to_string(&mut s).unwrap();
            // Each line is prefixed with a timestamp like "YYYY/MM/DD-HH:MM:SS.ffffff "
            assert!(s.contains("something else\n"));
            assert!(s.contains("and another 1\n"));
            // Verify timestamp prefix format (digits, slashes, colons, dot)
            assert!(s.starts_with("20"));
        }
    }

    fn build_memtable() -> MemTable {
        let mt = MemTable::new(options::for_test().cmp);
        let mut i = 1;
        for k in ["abc", "def", "ghi", "jkl", "mno", "aabc", "test123"].iter() {
            mt.add(i, ValueType::TypeValue, k.as_bytes(), b"looooongval");
            i += 1;
        }
        mt
    }

    #[test]
    fn test_options_default_reuse_is_false() {
        // Documents that the public default matches upstream C++ LevelDB: reuse is opt-in.
        let opt = Options::default();
        assert!(!opt.reuse_logs, "reuse_logs should default to false");
        assert!(
            !opt.reuse_manifest,
            "reuse_manifest should default to false"
        );

        // for_test() and in_memory() inherit from Options::default().
        let opt = options::for_test();
        assert!(!opt.reuse_logs);
        assert!(!opt.reuse_manifest);
        let opt = options::in_memory();
        assert!(!opt.reuse_logs);
        assert!(!opt.reuse_manifest);
    }

    #[test]
    fn test_db_nonreuse_recovery() {
        // Verify that the default (non-reuse) recovery path works: open, write, close, reopen.
        let opt = options::for_test();
        assert!(!opt.reuse_logs);
        assert!(!opt.reuse_manifest);

        let dbname = "nonreuse_recovery";
        {
            let db = DB::open(dbname, opt.clone()).unwrap();
            db.put(b"k1", b"v1").unwrap();
            db.put(b"k2", b"v2").unwrap();
        }
        {
            let db = DB::open(dbname, opt.clone()).unwrap();
            assert_eq!(b"v1", db.get(b"k1").unwrap().as_slice());
            assert_eq!(b"v2", db.get(b"k2").unwrap().as_slice());
            db.put(b"k3", b"v3").unwrap();
        }
        {
            let db = DB::open(dbname, opt).unwrap();
            assert_eq!(b"v1", db.get(b"k1").unwrap().as_slice());
            assert_eq!(b"v2", db.get(b"k2").unwrap().as_slice());
            assert_eq!(b"v3", db.get(b"k3").unwrap().as_slice());
        }
    }

    #[test]
    fn test_db_impl_init() {
        // A sanity check for recovery and basic persistence.
        let opt = options::for_test();
        let env = opt.env.clone();

        // Several test cases with different options follow. The printlns can eventually be
        // removed.

        {
            let mut opt = opt.clone();
            opt.reuse_manifest = false;
            let _ = DB::open("otherdb", opt.clone()).unwrap();

            eprintln!(
                "children after: {:?}",
                env.children(Path::new("otherdb")).unwrap()
            );
            assert!(env.exists(&Path::new("otherdb").join("CURRENT")).unwrap());
            // Database is initialized and initial manifest reused.
            assert!(!env
                .exists(&Path::new("otherdb").join("MANIFEST-000001"))
                .unwrap());
            assert!(env
                .exists(&Path::new("otherdb").join("MANIFEST-000002"))
                .unwrap());
            assert!(env
                .exists(&Path::new("otherdb").join("000003.log"))
                .unwrap());
        }

        {
            let mut opt = opt.clone();
            opt.reuse_manifest = true;
            let db = DB::open("db", opt.clone()).unwrap();

            eprintln!(
                "children after: {:?}",
                env.children(&Path::new("db").join("")).unwrap()
            );
            assert!(env.exists(&Path::new("db").join("CURRENT")).unwrap());
            // Database is initialized and initial manifest reused.
            assert!(env
                .exists(&Path::new("db").join("MANIFEST-000001"))
                .unwrap());
            assert!(env.exists(&Path::new("db").join("LOCK")).unwrap());
            assert!(env.exists(&Path::new("db").join("000003.log")).unwrap());

            db.put(b"abc", b"def").unwrap();
            db.put(b"abd", b"def").unwrap();
        }

        {
            eprintln!(
                "children before: {:?}",
                env.children(&Path::new("db").join("")).unwrap()
            );
            let mut opt = opt.clone();
            opt.reuse_manifest = false;
            opt.reuse_logs = false;
            let db = DB::open("db", opt.clone()).unwrap();

            eprintln!(
                "children after: {:?}",
                env.children(&Path::new("db").join("")).unwrap()
            );
            // Obsolete manifest is deleted.
            assert!(!env
                .exists(&Path::new("db").join("MANIFEST-000001"))
                .unwrap());
            // New manifest is created.
            assert!(env
                .exists(&Path::new("db").join("MANIFEST-000002"))
                .unwrap());
            // Obsolete log file is deleted.
            assert!(!env.exists(&Path::new("db").join("000003.log")).unwrap());
            // New L0 table has been added.
            assert!(env.exists(&Path::new("db").join("000003.ldb")).unwrap());
            assert!(env.exists(&Path::new("db").join("000004.log")).unwrap());
            // Check that entry exists and is correct. Phew, long call chain!
            let current = db.current();
            log!(opt.log, "files: {:?}", current.read().unwrap().files);
            assert_eq!(
                b"def",
                current
                    .write()
                    .unwrap()
                    .get(LookupKey::new(b"abc", 1).internal_key())
                    .unwrap()
                    .unwrap()
                    .0
                    .as_slice()
            );
            db.put(b"abe", b"def").unwrap();
        }

        {
            eprintln!(
                "children before: {:?}",
                env.children(Path::new("db")).unwrap()
            );
            // reuse_manifest above causes the old manifest to be deleted as obsolete, but no new
            // manifest is written. CURRENT becomes stale.
            let mut opt = opt.clone();
            opt.reuse_logs = true;
            opt.reuse_manifest = true;
            let db = DB::open("db", opt).unwrap();

            eprintln!(
                "children after: {:?}",
                env.children(Path::new("db")).unwrap()
            );
            assert!(!env
                .exists(&Path::new("db").join("MANIFEST-000001"))
                .unwrap());
            assert!(env
                .exists(&Path::new("db").join("MANIFEST-000002"))
                .unwrap());
            assert!(!env
                .exists(&Path::new("db").join("MANIFEST-000005"))
                .unwrap());
            assert!(env.exists(&Path::new("db").join("000004.log")).unwrap());
            // 000004 should be reused, no new log file should be created.
            assert!(!env.exists(&Path::new("db").join("000006.log")).unwrap());
            // Log is reused, so memtable should contain last written entry from above.
            let core = db.core.lock().unwrap();
            assert_eq!(1, core.mem.len());
            assert_eq!(
                b"def",
                &*core.mem.get(&LookupKey::new(b"abe", 3)).0.unwrap()
            );
        }
    }

    #[test]
    fn test_db_impl_compact_range() {
        let (db, opt) = build_db();
        let env = &opt.env;

        eprintln!(
            "children before: {:?}",
            env.children(&Path::new("db").join("")).unwrap()
        );
        db.compact_range(b"aaa", b"dba").unwrap();
        eprintln!(
            "children after: {:?}",
            env.children(&Path::new("db").join("")).unwrap()
        );

        assert_eq!(
            250,
            opt.env
                .size_of(&Path::new("db").join("000007.ldb"))
                .unwrap()
        );
        assert_eq!(
            200,
            opt.env
                .size_of(&Path::new("db").join("000008.ldb"))
                .unwrap()
        );
        assert_eq!(
            200,
            opt.env
                .size_of(&Path::new("db").join("000009.ldb"))
                .unwrap()
        );
        assert_eq!(
            435,
            opt.env
                .size_of(&Path::new("db").join("000015.ldb"))
                .unwrap()
        );

        assert!(!opt.env.exists(&Path::new("db").join("000001.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000002.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000004.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000005.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000006.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000013.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000014.ldb")).unwrap());

        assert_eq!(b"val1".to_vec(), db.get(b"aaa").unwrap());
        assert_eq!(b"val2".to_vec(), db.get(b"cab").unwrap());
        assert_eq!(b"val3".to_vec(), db.get(b"aba").unwrap());
        assert_eq!(b"val3".to_vec(), db.get(b"fab").unwrap());
    }

    #[test]
    fn test_db_impl_compact_range_memtable() {
        let (db, opt) = build_db();
        let env = &opt.env;

        db.put(b"xxx", b"123").unwrap();

        eprintln!(
            "children before: {:?}",
            env.children(Path::new("db")).unwrap()
        );
        db.compact_range(b"aaa", b"dba").unwrap();
        eprintln!(
            "children after: {:?}",
            env.children(Path::new("db")).unwrap()
        );

        assert_eq!(
            250,
            opt.env
                .size_of(&Path::new("db").join("000007.ldb"))
                .unwrap()
        );
        assert_eq!(
            200,
            opt.env
                .size_of(&Path::new("db").join("000008.ldb"))
                .unwrap()
        );
        assert_eq!(
            200,
            opt.env
                .size_of(&Path::new("db").join("000009.ldb"))
                .unwrap()
        );
        assert_eq!(
            182,
            opt.env
                .size_of(&Path::new("db").join("000014.ldb"))
                .unwrap()
        );
        assert_eq!(
            435,
            opt.env
                .size_of(&Path::new("db").join("000017.ldb"))
                .unwrap()
        );

        assert!(!opt.env.exists(&Path::new("db").join("000001.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000002.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000003.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000004.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000005.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000006.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000015.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000016.ldb")).unwrap());

        assert_eq!(b"val1".to_vec(), db.get(b"aaa").unwrap());
        assert_eq!(b"val2".to_vec(), db.get(b"cab").unwrap());
        assert_eq!(b"val3".to_vec(), db.get(b"aba").unwrap());
        assert_eq!(b"val3".to_vec(), db.get(b"fab").unwrap());
        assert_eq!(b"123".to_vec(), db.get(b"xxx").unwrap());
    }

    #[allow(unused_variables)]
    #[test]
    fn test_db_impl_locking() {
        let opt = options::for_test();
        let db = DB::open("db", opt.clone()).unwrap();
        let want_err = Status::new(
            StatusCode::LockError,
            "database lock is held by another instance",
        );
        assert_eq!(want_err, DB::open("db", opt.clone()).err().unwrap());
    }

    #[test]
    fn test_db_impl_build_table() {
        let mut opt = options::for_test();
        opt.block_size = 128;
        let mt = build_memtable();

        let f = build_table("db", &opt, mt.iter(), 123).unwrap();
        let path = &Path::new("db").join("000123.ldb");

        assert_eq!(LookupKey::new(b"aabc", 6).internal_key(), &f.smallest);
        assert_eq!(LookupKey::new(b"test123", 7).internal_key(), &f.largest);
        assert_eq!(379, f.size);
        assert_eq!(123, f.num);
        assert!(opt.env.exists(path).unwrap());

        {
            // Read table back in.
            let mut tc = TableCache::new("db", opt.clone(), share(Cache::new(128)), 100);
            let tbl = tc.get_table(123).unwrap();
            assert_eq!(mt.len(), LdbIteratorIter::wrap(&mut tbl.iter()).count());
        }

        {
            // Corrupt table; make sure it doesn't load fully.
            let mut buf = vec![];
            opt.env
                .open_sequential_file(path)
                .unwrap()
                .read_to_end(&mut buf)
                .unwrap();
            buf[150] += 1;
            opt.env
                .open_writable_file(path)
                .unwrap()
                .write_all(&buf)
                .unwrap();

            let mut tc = TableCache::new("db", opt.clone(), share(Cache::new(128)), 100);
            let tbl = tc.get_table(123).unwrap();
            // The last two entries are skipped due to the corruption above.
            assert_eq!(
                5,
                LdbIteratorIter::wrap(&mut tbl.iter())
                    .map(|v| eprintln!("{:?}", v))
                    .count()
            );
        }
    }

    #[allow(unused_variables)]
    #[test]
    fn test_db_impl_build_db_sanity() {
        let db = build_db().0;
        let env = &db.opt.env;
        let name = &db.name;

        assert!(env.exists(Path::new(&log_file_name(name, 12))).unwrap());
    }

    #[test]
    fn test_db_impl_sync_write() {
        // A sync write must drive the WAL sync() path end to end without error.
        // On MemEnv sync() is a no-op success, so this exercises the wiring (and
        // the WritableFile::sync trait object dispatch) rather than real fsync.
        let db = build_db().0;
        let seq_before = db.vset.read().unwrap().last_seq;

        let mut wb = WriteBatch::new();
        wb.put(b"sync-key", b"sync-val");
        // sync = true takes the log.sync() branch in write().
        db.write(wb, true).unwrap();

        assert_eq!(db.vset.read().unwrap().last_seq, seq_before + 1);
        assert_eq!(b"sync-val", db.get(b"sync-key").unwrap().as_slice());
    }

    #[test]
    fn test_db_impl_get_from_table_with_snapshot() {
        let db = build_db().0;

        assert_eq!(30, db.vset.read().unwrap().last_seq);

        // seq = 31
        db.put(b"xyy", b"123").unwrap();
        let old_ss = db.get_snapshot();
        // seq = 32
        db.put(b"xyz", b"123").unwrap();
        db.flush().unwrap();
        assert!(db.get_at(&old_ss, b"xyy").unwrap().is_some());
        assert!(db.get_at(&old_ss, b"xyz").unwrap().is_none());

        // memtable get
        assert_eq!(b"123", db.get(b"xyz").unwrap().as_slice());
        assert!(db.get_internal(31, b"xyy").unwrap().is_some());
        assert!(db.get_internal(32, b"xyy").unwrap().is_some());

        assert!(db.get_internal(31, b"xyz").unwrap().is_none());
        assert!(db.get_internal(32, b"xyz").unwrap().is_some());

        // table get
        assert_eq!(b"val2", db.get(b"eab").unwrap().as_slice());
        assert!(db.get_internal(3, b"eab").unwrap().is_none());
        assert!(db.get_internal(32, b"eab").unwrap().is_some());

        {
            let ss = db.get_snapshot();
            assert_eq!(b"val2", db.get_at(&ss, b"eab").unwrap().unwrap().as_slice());
        }

        // from table.
        assert_eq!(b"val2", db.get(b"cab").unwrap().as_slice());
    }

    #[test]
    fn test_db_impl_delete() {
        let db = build_db().0;

        db.put(b"xyy", b"123").unwrap();
        db.put(b"xyz", b"123").unwrap();

        assert!(db.get(b"xyy").is_some());
        assert!(db.get(b"gaa").is_some());

        // Delete one memtable entry and one table entry.
        db.delete(b"xyy").unwrap();
        db.delete(b"gaa").unwrap();

        assert!(db.get(b"xyy").is_none());
        assert!(db.get(b"gaa").is_none());
        assert!(db.get(b"xyz").is_some());
    }

    #[test]
    fn test_db_impl_compact_single_file() {
        let mut db = build_db().0;
        set_file_to_compact(&mut db, 4);
        db.maybe_do_compaction().unwrap();

        let env = &db.opt.env;
        let name = &db.name;
        assert!(!env.exists(Path::new(&table_file_name(name, 3))).unwrap());
        assert!(!env.exists(Path::new(&table_file_name(name, 4))).unwrap());
        assert!(!env.exists(Path::new(&table_file_name(name, 5))).unwrap());
        assert!(env.exists(Path::new(&table_file_name(name, 13))).unwrap());
    }

    #[test]
    fn test_db_impl_record_read_sample_schedules_compaction() {
        // Item B: DBImpl::record_read_sample is no longer dead code. When a read sample charges a
        // file whose allowed_seeks have run out, it marks a seek-compaction candidate and
        // synchronously runs the resulting compaction (the C++ MaybeScheduleCompaction
        // equivalent), so the candidate file is compacted away.
        let db = build_db().0;

        // Exhaust allowed_seeks on every file so the first charge marks a candidate.
        {
            let v = db.current();
            let v = v.read().unwrap();
            for l in 0..NUM_LEVELS {
                for f in &v.files[l] {
                    f.read()
                        .unwrap()
                        .allowed_seeks
                        .store(0, std::sync::atomic::Ordering::SeqCst);
                }
            }
        }

        // "aab" overlaps more than one file (L0 files 1 and 2), so record_read_sample charges the
        // first file read and -- with allowed_seeks already 0 -- warrants a compaction.
        let key = LookupKey::new(b"aab", MAX_SEQUENCE_NUMBER);
        db.record_read_sample(key.internal_key());

        // After the synchronous compaction the marked candidate has been consumed.
        assert!(!db.current().read().unwrap().file_to_compact.is_some());
        assert!(!db.vset.read().unwrap().needs_compaction());
    }

    #[test]
    fn test_db_impl_compaction_trivial_move() {
        let db = DB::open("db", options::for_test()).unwrap();

        db.put(b"abc", b"xyz").unwrap();
        db.put(b"ab3", b"xyz").unwrap();
        db.put(b"ab0", b"xyz").unwrap();
        db.put(b"abz", b"xyz").unwrap();
        {
            let mut core = db.core.lock().unwrap();
            assert_eq!(4, core.mem.len());
            let imm = mem::replace(&mut core.mem, MemTable::new(db.opt.cmp.clone()));
            core.imm = Some(imm);
            db.compact_memtable(&mut core).unwrap();
        }

        eprintln!(
            "children after: {:?}",
            db.opt.env.children(Path::new("db")).unwrap()
        );
        assert!(db
            .opt
            .env
            .exists(&Path::new("db").join("000004.ldb"))
            .unwrap());

        {
            let v = db.current();
            let mut v = v.write().unwrap();
            v.file_to_compact = Some(v.files[2][0].clone());
            v.file_to_compact_lvl = 2;
        }

        db.maybe_do_compaction().unwrap();

        {
            let v = db.current();
            let v = v.write().unwrap();
            assert_eq!(1, v.files[3].len());
        }
    }

    #[test]
    fn test_db_impl_l0_backpressure_keeps_l0_bounded() {
        // Drive a large number of writes with a tiny write buffer so that each batch of writes
        // flushes a new L0 file. Without L0 backpressure in make_room_for_write, L0 would grow
        // without bound. With it, the stop trigger drives synchronous compaction and keeps L0 from
        // exceeding the stop limit, while all writes remain readable.
        let mut opt = options::for_test();
        // Small enough that nearly every write rotates the memtable into a new L0 file.
        opt.write_buffer_size = 32;
        let db = DB::open("db", opt).unwrap();

        let n = 200;
        for i in 0..n {
            let k = format!("key{:04}", i);
            db.put(k.as_bytes(), b"value").unwrap();
            // L0 must never blow past the stop trigger by more than a small slack (a single write
            // can add one file before backpressure runs on the next write).
            let l0 = db.current().read().unwrap().num_level_files(0);
            assert!(
                l0 <= super::L0_STOP_WRITES_TRIGGER + 1,
                "L0 grew unbounded: {} files",
                l0
            );
        }

        // All writes are still present.
        for i in 0..n {
            let k = format!("key{:04}", i);
            assert_eq!(
                db.get(k.as_bytes()).as_deref(),
                Some(&b"value"[..]),
                "missing key {}",
                k
            );
        }
    }

    #[test]
    fn test_db_impl_memtable_compaction() {
        let mut opt = options::for_test();
        opt.write_buffer_size = 25;
        let db = DB::new("db", opt);

        // Fill up memtable.
        db.core.lock().unwrap().mem = build_memtable();

        // Trigger memtable compaction.
        {
            let core = db.core.lock().unwrap();
            let (_core, r) = db.make_room_for_write(core, true);
            r.unwrap();
        }
        assert_eq!(0, db.core.lock().unwrap().mem.len());
        assert!(db
            .opt
            .env
            .exists(&Path::new("db").join("000002.log"))
            .unwrap());
        assert!(db
            .opt
            .env
            .exists(&Path::new("db").join("000003.ldb"))
            .unwrap());
        assert_eq!(
            351,
            db.opt
                .env
                .size_of(&Path::new("db").join("000003.ldb"))
                .unwrap()
        );
        assert_eq!(
            7,
            LdbIteratorIter::wrap(&mut db.cache.write().unwrap().get_table(3).unwrap().iter())
                .count()
        );
    }

    #[test]
    fn test_db_impl_compaction() {
        let db = build_db().0;
        let v = db.current();
        v.write().unwrap().compaction_score = Some(2.0);
        v.write().unwrap().compaction_level = Some(1);

        db.maybe_do_compaction().unwrap();

        assert!(!db
            .opt
            .env
            .exists(&Path::new("db").join("000003.ldb"))
            .unwrap());
        assert!(db
            .opt
            .env
            .exists(&Path::new("db").join("000013.ldb"))
            .unwrap());
        assert_eq!(
            345,
            db.opt
                .env
                .size_of(&Path::new("db").join("000013.ldb"))
                .unwrap()
        );

        // New current version.
        let v = db.current();
        assert_eq!(0, v.read().unwrap().files[1].len());
        assert_eq!(2, v.read().unwrap().files[2].len());
    }

    #[test]
    fn test_db_impl_compaction_trivial() {
        let (mut v, opt) = make_version();

        let to_compact = v.files[2][0].clone();
        v.file_to_compact = Some(to_compact);
        v.file_to_compact_lvl = 2;

        let db = DB::new("db", opt.clone());
        db.vset.write().unwrap().add_version(v);
        db.vset.write().unwrap().next_file_num = 10;

        db.maybe_do_compaction().unwrap();

        assert!(opt.env.exists(&Path::new("db").join("000006.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000010.ldb")).unwrap());
        assert_eq!(
            218,
            opt.env
                .size_of(&Path::new("db").join("000006.ldb"))
                .unwrap()
        );

        let v = db.current();
        assert_eq!(1, v.read().unwrap().files[2].len());
        assert_eq!(3, v.read().unwrap().files[3].len());
    }

    #[test]
    fn test_db_impl_compaction_state_cleanup() {
        let env: Box<dyn Env> = Box::new(MemEnv::new());
        let name = "db";

        let stuff = b"abcdefghijkl";
        env.open_writable_file(&Path::new("db").join("000001.ldb"))
            .unwrap()
            .write_all(stuff)
            .unwrap();
        let fmd = FileMetaData {
            num: 1,
            ..Default::default()
        };

        let mut cs = CompactionState::new(Compaction::new(&options::for_test(), 2, None), 12);
        cs.outputs = vec![fmd];
        cs.cleanup(env.as_ref(), name);

        assert!(!env.exists(&Path::new("db").join("000001.ldb")).unwrap());
    }

    #[test]
    fn test_db_impl_open_close_reopen() {
        let opt;
        {
            let db = build_db().0;
            opt = db.opt.clone();
            db.put(b"xx1", b"111").unwrap();
            db.put(b"xx2", b"112").unwrap();
            db.put(b"xx3", b"113").unwrap();
            db.put(b"xx4", b"114").unwrap();
            db.put(b"xx5", b"115").unwrap();
            db.delete(b"xx2").unwrap();
        }

        {
            let db = DB::open("db", opt.clone()).unwrap();
            db.delete(b"xx5").unwrap();
        }

        {
            let db = DB::open("db", opt.clone()).unwrap();

            assert_eq!(None, db.get(b"xx5"));

            let ss = db.get_snapshot();
            db.put(b"xx4", b"222").unwrap();
            let ss2 = db.get_snapshot();

            assert_eq!(
                Some(b"113".to_vec()),
                db.get_at(&ss, b"xx3").unwrap().map(|b| b.to_vec())
            );
            assert_eq!(None, db.get_at(&ss, b"xx2").unwrap());
            assert_eq!(None, db.get_at(&ss, b"xx5").unwrap());

            assert_eq!(
                Some(b"114".to_vec()),
                db.get_at(&ss, b"xx4").unwrap().map(|b| b.to_vec())
            );
            assert_eq!(
                Some(b"222".to_vec()),
                db.get_at(&ss2, b"xx4").unwrap().map(|b| b.to_vec())
            );
        }

        {
            let db = DB::open("db", opt).unwrap();

            let ss = db.get_snapshot();
            assert_eq!(
                Some(b"113".to_vec()),
                db.get_at(&ss, b"xx3").unwrap().map(|b| b.to_vec())
            );
            assert_eq!(
                Some(b"222".to_vec()),
                db.get_at(&ss, b"xx4").unwrap().map(|b| b.to_vec())
            );
            assert_eq!(None, db.get_at(&ss, b"xx2").unwrap());
        }
    }

    #[test]
    fn test_db_impl_get_approximate_sizes() {
        let (db, _opt) = build_db();

        // build_db creates a DB with SSTable files spanning keys from "aaa" to "gda"
        // across multiple levels. These are on-disk tables so approximate_offset should
        // report non-zero sizes.

        // A range covering all keys should have a non-zero approximate size.
        let sizes = db.get_approximate_sizes(&[(b"aaa", b"zzz")]);
        assert_eq!(sizes.len(), 1);
        assert!(
            sizes[0] > 0,
            "expected non-zero size for range covering all data, got {}",
            sizes[0]
        );

        // A range well before all data should return 0.
        let sizes = db.get_approximate_sizes(&[(b"000", b"000")]);
        assert_eq!(sizes.len(), 1);
        assert_eq!(sizes[0], 0);

        // Multiple expanding ranges: each successive range covers more data, so the
        // approximate sizes should be monotonically non-decreasing.
        let sizes = db.get_approximate_sizes(&[
            (b"aaa" as &[u8], b"bbb" as &[u8]),
            (b"aaa", b"eee"),
            (b"aaa", b"zzz"),
        ]);
        assert_eq!(sizes.len(), 3);
        assert!(
            sizes[0] <= sizes[1],
            "expected monotonic sizes: {} <= {}",
            sizes[0],
            sizes[1]
        );
        assert!(
            sizes[1] <= sizes[2],
            "expected monotonic sizes: {} <= {}",
            sizes[1],
            sizes[2]
        );

        // Empty ranges (start == limit) should return 0.
        let sizes = db.get_approximate_sizes(&[(b"ccc", b"ccc")]);
        assert_eq!(sizes.len(), 1);
        assert_eq!(sizes[0], 0);

        // Passing an empty slice of ranges should return an empty vector.
        let sizes = db.get_approximate_sizes(&[]);
        assert!(sizes.is_empty());
    }

    #[test]
    fn test_drop_memtable() {
        let db = DB::open("db", options::for_test()).unwrap();
        let mut cnt = 0;
        let mut buf: Vec<u8> = Vec::with_capacity(8);
        let entries_per_batch = 1;
        let max_num = 100000;
        while cnt < max_num {
            let mut write_batch = WriteBatch::new();
            for i in 0..entries_per_batch {
                buf.clear();
                buf.extend_from_slice(format!("{}-{}", cnt, i).as_bytes());
                write_batch.put(buf.as_slice(), buf.as_slice());
            }
            db.write(write_batch, false).unwrap();
            cnt += entries_per_batch;
        }
    }

    #[test]
    fn test_destroy_db_after_close() {
        // Create a DB, write data, flush to produce SST + MANIFEST + CURRENT + LOG files,
        // close it (drop), then destroy_db and verify no DB files remain.
        let opt = options::for_test();
        let env = opt.env.clone();
        let dbname = "destroy_test";

        {
            let db = DB::open(dbname, opt.clone()).unwrap();
            db.put(b"key1", b"val1").unwrap();
            db.put(b"key2", b"val2").unwrap();
            db.put(b"key3", b"val3").unwrap();
            db.flush().unwrap();
            // Force a memtable compaction to produce an SST file.
            db.compact_range(b"key1", b"key3").unwrap();
        }

        // Verify files exist before destroy.
        let children_before = env.children(Path::new(dbname)).unwrap();
        assert!(
            !children_before.is_empty(),
            "DB should have files before destroy"
        );

        // Destroy the DB.
        destroy_db(dbname, opt.clone()).unwrap();

        // After destroy, the directory should have no recognized DB files.
        // With MemEnv, children() may return an empty list or error.
        let children_after = env.children(Path::new(dbname));
        match children_after {
            Ok(c) => assert!(
                c.is_empty(),
                "Expected no files after destroy, got: {:?}",
                c
            ),
            Err(_) => {} // directory gone, also fine
        }

        // Re-opening should create a fresh empty DB.
        {
            let db = DB::open(dbname, opt.clone()).unwrap();
            assert!(
                db.get(b"key1").is_none(),
                "Expected empty DB after destroy + reopen"
            );
            assert!(db.get(b"key2").is_none());
            assert!(db.get(b"key3").is_none());
        }
    }

    #[test]
    fn test_destroy_db_nonexistent_returns_ok() {
        // destroy_db on a non-existent path should return Ok(()).
        let opt = options::for_test();
        assert!(destroy_db("nonexistent_db_path", opt).is_ok());
    }

    #[test]
    fn test_destroy_db_while_open_returns_lock_error() {
        // Opening a DB holds the lock. Calling destroy_db on the same path should fail
        // with a lock error and NOT delete any files.
        let opt = options::for_test();
        let env = opt.env.clone();
        let dbname = "destroy_lock_test";

        let db = DB::open(dbname, opt.clone()).unwrap();
        db.put(b"key1", b"val1").unwrap();
        db.flush().unwrap();

        let children_before = env.children(Path::new(dbname)).unwrap();

        // destroy_db should fail because the lock is held.
        let result = destroy_db(dbname, opt.clone());
        assert!(result.is_err(), "Expected lock error, got Ok");
        assert_eq!(result.err().unwrap().code, StatusCode::LockError);

        // Files should still be intact.
        let children_after = env.children(Path::new(dbname)).unwrap();
        assert_eq!(
            children_before.len(),
            children_after.len(),
            "Files should not be deleted when lock is held"
        );

        // DB should still be usable.
        assert_eq!(b"val1", db.get(b"key1").unwrap().as_slice());
    }

    #[test]
    fn test_repair_db_recovers_sst_and_wal_data() {
        // Create a DB, write some keys that get flushed to SST files, then write
        // more keys that remain only in the WAL. Drop the DB, delete CURRENT and
        // MANIFEST to simulate a lost descriptor, then repair and reopen.
        let mut opt = options::for_test();
        opt.reuse_logs = false;
        opt.reuse_manifest = false;
        let env = opt.env.clone();
        let dbname = "repair_test";

        // Keys that will be in SST files after flush.
        let sst_keys: Vec<(&[u8], &[u8])> = vec![
            (b"key_sst_1", b"val_sst_1"),
            (b"key_sst_2", b"val_sst_2"),
            (b"key_sst_3", b"val_sst_3"),
        ];
        // Keys that will only be in the WAL (written after flush, no subsequent flush).
        let wal_keys: Vec<(&[u8], &[u8])> =
            vec![(b"key_wal_1", b"val_wal_1"), (b"key_wal_2", b"val_wal_2")];

        {
            let db = DB::open(dbname, opt.clone()).unwrap();
            for &(k, v) in &sst_keys {
                db.put(k, v).unwrap();
            }
            // Force a compaction to flush the memtable to an SST file.
            db.compact_range(b"key_sst_1", b"key_sst_3").unwrap();

            // Write WAL-only keys (no flush after these).
            for &(k, v) in &wal_keys {
                db.put(k, v).unwrap();
            }
            db.flush().unwrap(); // Flush the WAL writer buffer, but don't compact.
                                 // DB is dropped here; WAL data persists on disk but is not in any SST.
        }

        // Verify the DB has files before we break it.
        let children = env.children(Path::new(dbname)).unwrap();
        assert!(!children.is_empty());

        // Delete CURRENT and MANIFEST files to simulate a lost descriptor.
        for child in &children {
            if let Ok((_, typ)) = parse_file_name(child) {
                match typ {
                    FileType::Current | FileType::Descriptor => {
                        let _ = env.delete(&Path::new(dbname).join(child));
                    }
                    _ => {}
                }
            }
        }

        // Verify that normal open fails now (with create_if_missing=false).
        {
            let mut fail_opt = opt.clone();
            fail_opt.create_if_missing = false;
            assert!(
                DB::open(dbname, fail_opt).is_err(),
                "DB::open should fail with missing CURRENT/MANIFEST"
            );
        }

        // Repair the database.
        repair_db(dbname, opt.clone()).unwrap();

        // Reopen and verify ALL data is recovered (both SST and WAL keys).
        {
            let db = DB::open(dbname, opt.clone()).unwrap();

            for &(k, v) in &sst_keys {
                assert_eq!(
                    db.get(k).as_deref(),
                    Some(v),
                    "SST key {:?} not found after repair",
                    std::str::from_utf8(k).unwrap()
                );
            }

            for &(k, v) in &wal_keys {
                assert_eq!(
                    db.get(k).as_deref(),
                    Some(v),
                    "WAL key {:?} not found after repair",
                    std::str::from_utf8(k).unwrap()
                );
            }
        }
    }

    #[test]
    fn test_log_rotation_on_db_open() {
        // Opening a DB creates a LOG file. Closing and re-opening should rotate
        // LOG -> LOG.old and create a fresh LOG.
        let env = Arc::new(MemEnv::new());
        let dbname = "rotation_test_db";
        let log_path = Path::new(dbname).join("LOG");
        let old_log_path = Path::new(dbname).join("LOG.old");

        // First open: LOG is created, no LOG.old yet.
        {
            let opt = Options {
                env: env.clone(),
                create_if_missing: true,
                ..Options::default()
            };
            let mut db = DB::open(dbname, opt).unwrap();
            db.put(b"k1", b"v1").unwrap();
            assert!(env.exists(&log_path).unwrap());
            // LOG.old should not exist on first open (nothing to rotate).
            assert!(!env.exists(&old_log_path).unwrap_or(false));
            db.close().unwrap();
        }

        let first_log_size = env.size_of(&log_path).unwrap();
        assert!(
            first_log_size > 0,
            "LOG should have content after first open"
        );

        // Second open: LOG should be rotated to LOG.old, fresh LOG created.
        {
            let opt = Options {
                env: env.clone(),
                create_if_missing: false,
                ..Options::default()
            };
            let mut db = DB::open(dbname, opt).unwrap();
            assert!(
                env.exists(&old_log_path).unwrap(),
                "LOG.old should exist after second open"
            );
            assert!(env.exists(&log_path).unwrap(), "Fresh LOG should exist");
            db.close().unwrap();
        }

        // Third open: LOG.old should be overwritten (rotated again).
        {
            let second_log_size = env.size_of(&log_path).unwrap();
            let opt = Options {
                env: env.clone(),
                create_if_missing: false,
                ..Options::default()
            };
            let mut db = DB::open(dbname, opt).unwrap();
            assert!(env.exists(&old_log_path).unwrap());
            // LOG.old now contains the second open's LOG, not the first.
            let old_size = env.size_of(&old_log_path).unwrap();
            assert_eq!(
                old_size, second_log_size,
                "LOG.old should match the previous LOG"
            );
            db.close().unwrap();
        }
    }

    #[test]
    fn test_log_rotation_new_db_no_rename_error() {
        // Opening a brand-new DB (no existing LOG) should not fail due to
        // a missing rename source.
        let env = Arc::new(MemEnv::new());
        let dbname = "new_db_no_rename";
        let log_path = Path::new(dbname).join("LOG");

        let opt = Options {
            env: env.clone(),
            create_if_missing: true,
            ..Options::default()
        };
        let mut db = DB::open(dbname, opt).unwrap();
        assert!(env.exists(&log_path).unwrap());
        db.close().unwrap();
    }

    #[test]
    fn test_log_timestamp_prefix() {
        // Log lines should be prefixed with a timestamp in
        // "YYYY/MM/DD-HH:MM:SS.ffffff" format.
        let e = MemEnv::new();
        let l = Some(share(open_info_log(&e, "ts_test")));
        log!(l, "test message");

        let mut s = String::new();
        let mut r = e
            .open_sequential_file(&Path::new("ts_test").join("LOG"))
            .unwrap();
        r.read_to_string(&mut s).unwrap();

        // The line should start with a 4-digit year (20xx).
        assert!(
            s.starts_with("20"),
            "Log line should start with year prefix, got: {}",
            &s[..std::cmp::min(30, s.len())]
        );
        // Check the timestamp format: YYYY/MM/DD-HH:MM:SS.ffffff
        assert!(
            s.len() > 27,
            "Line too short to contain timestamp + message"
        );
        let ts = &s[..27];
        // Verify structural characters.
        assert_eq!(&ts[4..5], "/");
        assert_eq!(&ts[7..8], "/");
        assert_eq!(&ts[10..11], "-");
        assert_eq!(&ts[13..14], ":");
        assert_eq!(&ts[16..17], ":");
        assert_eq!(&ts[19..20], ".");
        assert_eq!(&ts[26..27], " ");
        // The message itself should follow the timestamp.
        assert!(
            s.contains("test message"),
            "Message not found in log output: {}",
            s
        );
    }

    // Static assertions: DB, Options, and the key shared types are Send + Sync.
    const _: () = {
        fn assert_send_sync<T: Send + Sync>() {}
        fn assertions() {
            assert_send_sync::<DB>();
            assert_send_sync::<Options>();
        }
    };

    /// Phase 3 proof test: because get() is now `&self` and holds no DB-wide lock across the
    /// table-cache/disk I/O, a populated DB can be shared via a bare `Arc<DB>` (no Mutex!) and read
    /// concurrently from several threads. The data is first compacted into on-disk tables so the
    /// reads exercise the Version::get / table-cache path -- the part that used to require a write
    /// lock on the current Version -- not just the lock-free memtable.
    #[test]
    fn test_db_impl_concurrent_readers() {
        use std::thread;

        let db = DB::open("concurrent_readers", options::for_test()).unwrap();
        let n = 100;
        for i in 0..n {
            let k = format!("key{:04}", i);
            let v = format!("value{:04}", i);
            db.put(k.as_bytes(), v.as_bytes()).unwrap();
        }
        // Push the data down into SSTables so gets go through the version/table-cache I/O path.
        db.compact_range(b"key0000", b"key0099").unwrap();

        let db = Arc::new(db);
        let mut handles = Vec::new();
        for _ in 0..4 {
            let db = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for _ in 0..5 {
                    for i in 0..n {
                        let k = format!("key{:04}", i);
                        let want = format!("value{:04}", i);
                        let got = db.get(k.as_bytes());
                        assert_eq!(
                            got.as_deref(),
                            Some(want.as_bytes()),
                            "concurrent read mismatch for {}",
                            k
                        );
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("reader thread panicked");
        }
    }

    /// Proof test: DB wrapped in Arc<Mutex<DB>> can be used from multiple threads.
    #[test]
    fn test_db_send_sync_threaded() {
        use std::sync::Mutex;
        use std::thread;

        let opt = options::for_test();
        let db = DB::open("send_sync_proof", opt).unwrap();
        let db = Arc::new(Mutex::new(db));

        let mut handles = Vec::new();
        for t in 0..4u8 {
            let db = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for i in 0..50u8 {
                    let key = vec![t, i];
                    let val = vec![t, i, t.wrapping_add(i)];
                    db.lock().unwrap().put(&key, &val).unwrap();
                }
                for i in 0..50u8 {
                    let key = vec![t, i];
                    let got = db.lock().unwrap().get(&key);
                    assert!(got.is_some(), "thread {} key {} missing", t, i);
                }
            }));
        }
        for h in handles {
            h.join().expect("worker thread panicked");
        }
        // Verify from the main thread.
        let db = db.lock().unwrap();
        for t in 0..4u8 {
            for i in 0..50u8 {
                assert!(db.get(&vec![t, i]).is_some());
            }
        }
    }

    // Phase 4a: concurrent writers through &self. Four threads each write N disjoint keys through a
    // shared bare Arc<DB> (NO outer Mutex) at the same time; the internal writer queue + group
    // commit serializes them. Afterwards every key must be present and last_seq must equal the total
    // number of entries written (each put is one entry), proving no writes were lost or double-
    // counted by the group-commit sequence assignment.
    #[test]
    fn test_db_impl_concurrent_writers() {
        use std::thread;

        let db = Arc::new(DB::open("concurrent_writers", options::for_test()).unwrap());
        let threads = 4u64;
        let per_thread = 200u64;

        let mut handles = Vec::new();
        for t in 0..threads {
            let db = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for i in 0..per_thread {
                    let k = format!("t{}-k{:05}", t, i);
                    let v = format!("t{}-v{:05}", t, i);
                    // &self write: no lock held by the caller.
                    db.put(k.as_bytes(), v.as_bytes()).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().expect("writer thread panicked");
        }

        // Every key is present with the right value.
        for t in 0..threads {
            for i in 0..per_thread {
                let k = format!("t{}-k{:05}", t, i);
                let v = format!("t{}-v{:05}", t, i);
                assert_eq!(
                    db.get(k.as_bytes()).as_deref(),
                    Some(v.as_bytes()),
                    "missing key {}",
                    k
                );
            }
        }

        // last_seq accounts for exactly one entry per put -- no gaps, no double counts.
        let total = threads * per_thread;
        assert_eq!(db.vset.read().unwrap().last_seq, total);
    }

    // Phase 4a: mixed concurrent readers and writers on a shared Arc<DB>. Two writer threads and two
    // reader threads run simultaneously for a bounded number of iterations. The test asserts there
    // is no panic or deadlock (it must finish well within the harness timeout) and that, at the end,
    // all written keys are readable (final consistency). Readers during the run may or may not see a
    // given key depending on timing, which is fine; they must never crash or observe torn data.
    #[test]
    fn test_db_impl_mixed_readers_writers() {
        use std::thread;

        let db = Arc::new(DB::open("mixed_rw", options::for_test()).unwrap());
        let per_writer = 300u64;

        let mut handles = Vec::new();
        // Writers.
        for t in 0..2u64 {
            let db = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for i in 0..per_writer {
                    let k = format!("w{}-{:05}", t, i);
                    db.put(k.as_bytes(), b"v").unwrap();
                }
            }));
        }
        // Readers: hammer gets concurrently; must never panic or see a malformed value.
        for _ in 0..2 {
            let db = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for _ in 0..2000 {
                    for t in 0..2u64 {
                        let k = format!("w{}-{:05}", t, 0);
                        if let Some(v) = db.get(k.as_bytes()) {
                            assert_eq!(v.as_slice(), b"v");
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.join()
                .expect("thread panicked (possible deadlock/torn read)");
        }

        // Final consistency: every written key is readable.
        for t in 0..2u64 {
            for i in 0..per_writer {
                let k = format!("w{}-{:05}", t, i);
                assert_eq!(
                    db.get(k.as_bytes()).as_deref(),
                    Some(&b"v"[..]),
                    "missing {}",
                    k
                );
            }
        }
    }

    // Phase 4a: group-commit smoke test. Many threads are released simultaneously (via a Barrier) so
    // that several writers pile into the queue at once, which is exactly the condition under which
    // the front writer merges followers' batches via build_batch_group. We assert every write landed
    // AND that at least one commit actually grouped >1 writer (the `grouped_commits` stat), proving
    // the group-commit path is exercised, not just the single-writer fast path.
    #[test]
    fn test_db_impl_group_commit_merges() {
        use std::sync::Barrier;
        use std::thread;

        let db = Arc::new(DB::open("group_commit", options::for_test()).unwrap());
        let threads = 8u64;
        let per_thread = 250u64;
        let barrier = Arc::new(Barrier::new(threads as usize));

        let mut handles = Vec::new();
        for t in 0..threads {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for i in 0..per_thread {
                    let k = format!("g{}-{:05}", t, i);
                    db.put(k.as_bytes(), b"x").unwrap();
                }
            }));
        }
        for h in handles {
            h.join().expect("writer thread panicked");
        }

        // All entries accounted for.
        assert_eq!(db.vset.read().unwrap().last_seq, threads * per_thread);
        // Grouping actually happened under contention.
        let grouped = db.core.lock().unwrap().grouped_commits;
        assert!(
            grouped > 0,
            "expected at least one grouped commit, got {}",
            grouped
        );
    }

    // Phase 4a: a sync write interleaved with concurrent non-sync writes must still succeed and be
    // durable-ordered. build_batch_group must never fold a sync follower into a non-sync leader's
    // group; here we simply assert correctness and completion under that mix.
    #[test]
    fn test_db_impl_sync_write_among_async() {
        use std::thread;

        let db = Arc::new(DB::open("sync_among_async", options::for_test()).unwrap());

        let mut handles = Vec::new();
        // Non-sync writers.
        for t in 0..3u64 {
            let db = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for i in 0..150u64 {
                    let mut wb = WriteBatch::new();
                    let k = format!("a{}-{:05}", t, i);
                    wb.put(k.as_bytes(), b"async");
                    db.write(wb, false).unwrap();
                }
            }));
        }
        // A sync writer running concurrently.
        {
            let db = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for i in 0..150u64 {
                    let mut wb = WriteBatch::new();
                    let k = format!("s-{:05}", i);
                    wb.put(k.as_bytes(), b"sync");
                    db.write(wb, true).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().expect("thread panicked");
        }

        for i in 0..150u64 {
            let k = format!("s-{:05}", i);
            assert_eq!(
                db.get(k.as_bytes()).as_deref(),
                Some(&b"sync"[..]),
                "missing {}",
                k
            );
        }
        for t in 0..3u64 {
            for i in 0..150u64 {
                let k = format!("a{}-{:05}", t, i);
                assert_eq!(
                    db.get(k.as_bytes()).as_deref(),
                    Some(&b"async"[..]),
                    "missing {}",
                    k
                );
            }
        }
    }
}
