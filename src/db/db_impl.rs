//! `db_impl` contains the implementation of the database interface and high-level compaction and
//! maintenance logic.

#![allow(unused_attributes)]

use crate::db::db_iter::DBIterator;
use crate::util::cache::Cache;

use crate::db::infolog::{Logger, log};
use crate::db::memtable::{LookupResult, MemTable};
use crate::db::snapshot::{Snapshot, SnapshotList};
use crate::db::table_cache::{TableCache, sst_table_file_name, table_file_name};
use crate::db::version::Version;
use crate::db::version_edit::VersionEdit;
use crate::db::version_set::{
    Compaction, FIRST_MANIFEST, OutputCursor, VersionSet, make_input_iterator, manifest_file_name,
    read_current_file, set_current_file,
};
use crate::db::write_batch::WriteBatch;
use crate::env::{Env, FileLock, WritableFile};
use crate::log::{LogReader, LogWriter};
use crate::options::{
    CompactionMode, NUM_NON_TABLE_CACHE_FILES, Options, SanitizedOptions, sanitize_options,
};
use crate::table::table_builder::TableBuilder;
use crate::table::table_reader::{BlockCache, Table};
use crate::util::cmp::{Cmp, InternalKeyCmp};
use crate::util::error::{Result, Status, StatusCode, err};
use crate::util::key_types::{
    InternalKey, InternalKeyBuf, LookupKey, ParsedInternalKey, UserKey, ValueType,
};
use crate::util::merging_iter::MergingIter;
use crate::util::types::{
    FileNum, L0_SLOWDOWN_WRITES_TRIGGER, L0_STOP_WRITES_TRIGGER, LdbIterator, Level, NewFile,
    ParsedName, PerLevel, SequenceNumber, Shared, parse_file_name, share,
};

use std::any::Any;
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::io::{self, BufWriter};
use std::mem;
use std::ops::Drop;
use std::panic::{self, AssertUnwindSafe};
use std::path::Path;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;

type WalWriter = LogWriter<BufWriter<Box<dyn WritableFile + Send + Sync>>>;

/// Safety cap on the number of compaction rounds any single inline driver
/// (`maybe_compact`, `compact_range`, or `make_room_for_write`'s stop-trigger drive) will run
/// before giving up. Each round installs progress (a memtable flush, a manual piece, or one level
/// compaction), so the loops terminate on their own; this is purely a belt-and-suspenders guard so
/// a pathological "compaction cannot reduce the trigger" situation can never spin forever.
const MAX_INLINE_COMPACTION_ROUNDS: u32 = 10_000;

/// `LogState` is the write-ahead log plus its file number. It is guarded by its own `Mutex` and is,
/// by convention, only touched by whichever writer is currently at the FRONT of the writer queue
/// (see `DbCore::writers`) or by the single-threaded open/recovery/close paths: "protected by being
/// the front writer". During a group commit the front writer appends to the WAL with the core lock
/// RELEASED, and the log mutex -- which is effectively uncontended, since only one writer is ever
/// the front writer -- provides the exclusion.
struct LogState {
    /// The WAL's file number; `None` until a WAL is opened.
    num: Option<FileNum>,
    wal: Wal,
}

impl LogState {
    fn active(num: FileNum, writer: WalWriter) -> LogState {
        LogState {
            num: Some(num),
            wal: Wal::Active(writer),
        }
    }
}

enum Wal {
    /// Before `open` has reused or created a WAL.
    Unopened,
    Active(WalWriter),
    /// Closed without flushing after a failed append or sync: part of a record may still be
    /// buffered, and writing it out later would misframe the log.
    Poisoned,
}

/// A single queued writer. Each caller of `write()` creates one, pushes it onto `DbCore::writers`,
/// and waits (on the shared `write_cv`) until it is either finished by the group leader (its
/// `outcome` is set) or becomes the front of the queue and therefore itself the leader.
struct Writer {
    kind: WriterKind,
    /// The commit result, set once by the leader whose group included this writer as a follower.
    /// Never set for a writer that leads its own group, nor for a barrier.
    outcome: OnceLock<Result<()>>,
}

enum WriterKind {
    /// A caller's batch. Read (not moved) by the leader during `build_batch_group`.
    Write { batch: WriteBatch, sync: bool },
    /// A barrier carries no batch: it takes a turn as the FRONT of the queue solely to run a forced
    /// memtable compaction (`compact_range`) or to stop modifications, serialized against group
    /// leaders. `build_batch_group` never absorbs a barrier into a group.
    Barrier,
}

impl Writer {
    fn new(kind: WriterKind) -> Arc<Writer> {
        Arc::new(Writer {
            kind,
            outcome: OnceLock::new(),
        })
    }
}

/// The writers at the front of the queue whose batches a leader merged into one.
struct WriteGroup {
    batch: WriteBatch,
    /// The number of writers merged, the leader included.
    len: usize,
    /// Whether the group is synced to disk: the leader's choice, which no follower overrides.
    sync: bool,
}

/// `DbCore` is the mutable heart of the database. Every concurrent writer serializes on the single
/// `DB::core` mutex that wraps it; readers take that same lock only *briefly* to capture a
/// consistent snapshot of `(mem, imm, current version, last_seq)` before doing their lookups
/// lock-free.
///
/// Lock-order invariant (acquire in this order, never the reverse; see `DBInner`):
///   `DB::core` -> `DB::log` -> `VersionSet` -> `Version` -> `TableCache`
/// `DB::log` is additionally acquired *alone* (without `core`) by the front writer during the WAL
/// append phase; that is safe because only one writer is ever the front writer, so `log` never
/// contends. `last_seq` lives in the `VersionSet`, but is only ever advanced or read-for-snapshot
/// while `core` is held, which is what makes writer/reader visibility consistent.
struct DbCore {
    mem: MemTable,
    imm: Option<MemTable>,
    snaps: SnapshotList,
    cstats: PerLevel<CompactionStats>,
    /// The database file lock; held for the DB's lifetime, released on close/drop.
    file_lock: Option<FileLock>,
    /// The writer queue with group commit.
    writers: VecDeque<Arc<Writer>>,
    /// Count of group commits that actually merged >1 writer's batch. Exposed for tests to confirm
    /// that grouping occurs under contention.
    grouped_commits: u64,

    // -- Background compaction state --
    /// Background mode only: true while a compaction has been handed to the background thread and
    /// has not yet finished a round. Prevents double-scheduling.
    bg_scheduled: bool,
    /// Inline/Manual mode only: true while a foreground caller holds the compaction driver lease
    /// (see `with_driver_lease`).
    inline_lease: bool,
    /// Set by `close` or `Drop` to tell the background thread (and any waiter) to stop. Once set,
    /// every write, flush and compaction fails fast.
    shutting_down: bool,
    /// Latched on the first background-compaction failure. Once set, every subsequent write fails
    /// fast with this error and the background thread stops taking new work, so a broken DB can
    /// never silently keep accepting writes it can never compact.
    bg_error: Option<Status>,
    /// A pending manual (range) compaction request, driven by `compact_range`. The background
    /// thread prioritizes it (after any memtable flush) and advances its progress piece by piece
    /// until it is done.
    manual: Option<ManualCompaction>,
    /// Monotonic source of unique ids stamped onto each `ManualCompaction` request. Lets a
    /// `compact_range` caller tell ITS OWN installed request apart from a later caller's (mirrors
    /// the request-identity check the original uses on its single manual-compaction slot), so a
    /// caller only ever observes/clears its own request and never clobbers a concurrent one.
    next_manual_id: u64,
    /// A compaction `compact_step` paused when its time budget ran out (Inline/Manual mode only,
    /// so only ever touched under the driver lease). Every other compaction driver finishes it
    /// before picking new work, so it never overlaps another compaction.
    parked: Option<Box<SteppedCompaction>>,
}

impl DbCore {
    /// `check_usable` fails fast once a background error is latched or the database is closing;
    /// the background error wins when both hold.
    fn check_usable(&self) -> Result<()> {
        if let Some(e) = &self.bg_error {
            return Err(e.clone());
        }
        if self.shutting_down {
            return err(StatusCode::IOError, "database is shutting down");
        }
        Ok(())
    }

    /// `manual_pending` reports whether a manual range compaction still has pieces to run.
    fn manual_pending(&self) -> bool {
        self.manual.as_ref().is_some_and(|m| !m.is_done())
    }
}

/// A manual range-compaction request submitted by `compact_range` and serviced by the background
/// thread. Levels `first_level..=last_level` are compacted in turn, each over the whole requested
/// range. `range_begin`/`end` are encoded internal keys; `None` leaves that end unbounded.
struct ManualCompaction {
    /// Unique per-request identity (see `DbCore::next_manual_id`). Used by `compact_range` in
    /// Background mode to recognize its own installed request and to clear the slot only when it
    /// still holds that request.
    id: u64,
    last_level: Level,
    /// Start of the requested range; every level pass restarts from here.
    range_begin: Option<InternalKeyBuf>,
    end: Option<InternalKeyBuf>,
    progress: ManualProgress,
}

enum ManualProgress {
    /// Compacting `level`, from `resume` on.
    Level {
        level: Level,
        resume: ManualResume,
    },
    Done,
}

/// Where a level pass of a manual compaction continues.
enum ManualResume {
    FromRangeStart,
    /// At the largest key of the piece compacted last.
    After(InternalKeyBuf),
}

impl ManualCompaction {
    fn new(
        id: u64,
        first_level: Level,
        last_level: Level,
        range_begin: Option<InternalKeyBuf>,
        end: Option<InternalKeyBuf>,
    ) -> ManualCompaction {
        ManualCompaction {
            id,
            last_level,
            range_begin,
            end,
            progress: ManualProgress::Level {
                level: first_level,
                resume: ManualResume::FromRangeStart,
            },
        }
    }

    fn is_done(&self) -> bool {
        matches!(self.progress, ManualProgress::Done)
    }

    /// The level and start key of the next piece, or `None` once every level is done.
    fn next_piece(&self) -> Option<(Level, Option<&InternalKey>)> {
        match &self.progress {
            ManualProgress::Level { level, resume } => {
                let begin = match resume {
                    ManualResume::FromRangeStart => self.range_begin.as_deref(),
                    ManualResume::After(key) => Some(&**key),
                };
                Some((*level, begin))
            }
            ManualProgress::Done => None,
        }
    }

    /// `finish_level` moves on to the next level, from the start of the range, or to `Done` after
    /// the last one.
    fn finish_level(&mut self) {
        if let ManualProgress::Level { level, .. } = self.progress {
            self.progress = match level.next().filter(|&next| next <= self.last_level) {
                Some(next) => ManualProgress::Level {
                    level: next,
                    resume: ManualResume::FromRangeStart,
                },
                None => ManualProgress::Done,
            };
        }
    }
}

/// The implementation behind [`DB`], whose public methods forward here.
///
/// `DBInner` holds all of the database's shared state. It is wrapped in an `Arc` (see [`DB`]) so
/// the long-lived background compaction thread can hold a clone and call back into the same methods
/// the foreground uses.
///
/// All of `DBInner`'s methods take `&self`; interior mutability lives in `core`/`log`/`vset`/`cache`
/// (mutexes and read-write locks), so no `&mut self` is needed even for recovery.
///
/// Lock-order invariant (acquire in this order, never the reverse):
///   `core` -> `log` -> `VersionSet` -> `Version` -> `TableCache`
/// `VersionSet` methods lock the current `Version` internally, so a `Version` guard must never be
/// held across a `vset` acquisition: clone the `Shared<Version>` out of the `VersionSet` (e.g. via
/// `current()`) and lock it in its own short scope. `parking_lot` read-write locks block new
/// readers behind a waiting writer, so even a read-read nesting in the wrong order can deadlock.
/// The background compaction thread obeys the same order. It holds `core` only for metadata
/// (picking a compaction, reading snapshots, installing version edits, updating `imm`) and RELEASES
/// it for every file I/O window (building L0/output tables). It never APPENDS to the WAL; its only
/// use of the `log` mutex is a brief WAL-number read taken under `core` (order `core -> log`, so
/// still compliant). A memtable flush reads the *frozen* immutable memtable's
/// skiplist lock-free (the imm handle is cloned, and stays installed in `core.imm` until the L0
/// table is durable, so concurrent readers never lose the data), and the old WAL file is only
/// deleted after the version edit that references the new L0 table is durable -- by which point the
/// front writer is appending only to the NEW log, so the old WAL has no writer.
///
/// COMPACTION MODES (see [`CompactionMode`]). The single most important invariant across all
/// three modes is: **at most one compaction driver installs version edits at any instant.** A
/// "driver" is whatever runs `background_compaction` / `bg_compact_memtable` / `run_compaction_bg`
/// (all of which mutate `core.imm` and call `VersionSet::log_and_apply`). Two drivers racing a
/// version install is forbidden.
///   * `Background` (default): the dedicated thread is the ONLY driver. Foreground paths
///     (`make_room_for_write` stalls, `flush`, `compact_range`, `maybe_compact`) merely SCHEDULE
///     (`bg_scheduled = true`) and WAIT on `bg_cv`; they never install. The scheduled
///     flag also prevents double-scheduling, so the one thread runs one round at a time.
///   * `Inline` / `Manual`: NO thread exists. Foreground callers drive compaction themselves. To
///     keep the "one driver" invariant, every inline driver first takes the driver *lease* — it
///     sets `inline_lease` under `core`, waiting on `bg_cv` while another driver holds it. The
///     lease is held across the whole drive (even while `core` is released for file I/O) and
///     released with a
///     `notify_all`. Because the writer queue serializes front writers AND every inline driver
///     (`make_room_for_write`, `flush`/`compact_range` after their barrier, and `maybe_compact`)
///     funnels through this lease, no two inline drivers can install concurrently — even though
///     `compact_range`'s barrier only serializes the memtable *rotation*, its subsequent inline
///     compaction phase is serialized by the lease. In these modes `maybe_schedule_compaction` is
///     a no-op (nothing consumes a schedule), and a latched `bg_error` is both recorded (so later
///     writes fail fast, as in Background) and returned directly to the driving call.
pub struct DBInner {
    /// The database directory, exactly as the caller spelled it: only the Env interprets it.
    path: PathBuf,

    internal_cmp: Arc<dyn Cmp + Send + Sync>,
    opt: SanitizedOptions,

    /// The WAL, owned by the front writer (see `LogState`).
    log: Mutex<LogState>,
    cache: Arc<TableCache>,
    /// The table cache's block cache, kept here so reading its usage never waits on a table open.
    block_cache: Arc<BlockCache>,
    vset: Shared<VersionSet>,

    /// The serialized mutable core; paired with `write_cv` for the writer queue.
    core: Mutex<DbCore>,
    /// Condvar for the writer queue. A single shared condvar with `notify_all` is simpler than a
    /// per-writer cv and equivalent at this scale. Paired with `core`.
    write_cv: Condvar,
    /// Condvar for background compaction, paired with `core`. It carries BOTH directions of the
    /// hand-off; a single dedicated condvar with `notify_all` + predicate re-checks is race-free and
    /// avoids mixing background signalling with writer signalling on `write_cv`:
    ///   * the background thread waits on it for "there is work to do" (`bg_scheduled` or
    ///     `shutting_down`);
    ///   * foreground waiters (`make_room_for_write`'s stop/imm stalls, `compact_range`, `flush`)
    ///     wait on it for "background work finished".
    ///
    /// Every state change that could satisfy any waiter's predicate is made under `core` and
    /// followed by `notify_all`, so there are no missed wakeups.
    bg_cv: Condvar,
    /// Handed to iterators so their read sampling can schedule compactions. Weak because an
    /// iterator may outlive the DB, and must not keep it open.
    this: Weak<DBInner>,
}

/// A handle to an open database.
///
/// Every method takes `&self`: writers are serialized internally (with group commit), so an
/// `Arc<DB>` supports concurrent readers and writers, while compaction runs as configured by
/// [`Options::compaction_mode`].
//
// DB owns the shared `DBInner`, which holds the database state and implements the operations,
// plus the join handle of the background compaction thread.
pub struct DB {
    inner: Arc<DBInner>,
    /// The background compaction thread. `None` for bare `DB::new` handles (used only by unit tests
    /// that drive compaction on the test thread), in Inline/Manual mode, and once joined by `close`
    /// or `Drop`.
    bg_thread: Mutex<Option<JoinHandle<()>>>,
}

/// Gives the crate's unit tests direct access to `DBInner`'s internals.
#[cfg(test)]
impl std::ops::Deref for DB {
    type Target = DBInner;
    fn deref(&self) -> &DBInner {
        &self.inner
    }
}

impl std::fmt::Debug for DB {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DB")
            .field("path", &self.inner.path)
            .finish_non_exhaustive()
    }
}

impl DB {
    /// new initializes a new DB object, but doesn't touch disk and does NOT spawn the background
    /// compaction thread (that happens in `open`). Bare `DB::new` handles are used by unit tests
    /// that drive compaction on the test thread.
    fn new<P: AsRef<Path>>(name: P, opt: SanitizedOptions) -> DB {
        DB {
            inner: Arc::new_cyclic(|this| DBInner::new(name, opt, this.clone())),
            bg_thread: Mutex::new(None),
        }
    }

    /// Opens or creates a new or existing database. `name` is the name of the directory containing
    /// the database.
    ///
    /// Whether a new database is created and what happens if a database exists at the given path
    /// depends on the options set (`create_if_missing`, `error_if_exists`).
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `opt` names a compressor missing from its
    /// `compressor_list`, if the database does not exist and `create_if_missing` is unset, or if it
    /// was created with a different comparator; with `AlreadyExists` if it exists and
    /// `error_if_exists` is set; with `LockError` if another handle holds its lock; with
    /// `Corruption` if its MANIFEST or a live file is damaged or missing, or (with
    /// `paranoid_checks`) if a WAL is; and with any I/O error from reading or writing its files.
    ///
    /// # Panics
    ///
    /// In [`CompactionMode::Background`], panics if the OS cannot spawn the compaction thread.
    pub fn open<P: AsRef<Path>>(name: P, opt: Options) -> Result<DB> {
        let opt = sanitize_options(opt)?;
        let name = name.as_ref();
        let mut db = DB::new(name, opt);
        let inner = &db.inner;
        let mut ve = VersionEdit::new();
        let save_manifest = inner.recover(&mut ve)?;

        // Create log file if an old one is not being reused.
        if matches!(inner.log.lock().wal, Wal::Unopened) {
            let lognum = inner.vset.write().new_file_number()?;
            let logfile = inner
                .opt
                .env
                .open_writable_file(Path::new(&log_file_name(&inner.path, lognum)))?;
            ve.set_log_num(Some(lognum));
            *inner.log.lock() = LogState::active(lognum, LogWriter::new(BufWriter::new(logfile)));
        }

        if save_manifest {
            let logn = inner.log.lock().num;
            ve.set_log_num(logn);
            inner.vset.write().log_and_apply(ve)?;
        }

        inner.delete_obsolete_files(&inner.core.lock())?;
        // Run one round of any initial compaction before the background thread exists, so that a
        // freshly opened DB is quiescent (background thread idle, nothing scheduled). Unit tests
        // that poke compaction state and drive a round themselves then never race the background
        // thread. Nothing else can reach the DB yet, so this needs no driver lease. As in LevelDB,
        // a failed compaction (e.g. over a corrupt input table) doesn't fail the open: it is
        // latched in `bg_error`, which fails writes but leaves the data readable.
        drop(inner.background_compaction(inner.core.lock()));

        // Spawn the long-lived background compaction thread now that recovery/initial compaction is
        // done -- ONLY in Background mode. In Inline/Manual mode no thread exists; foreground calls
        // drive compaction synchronously (see CompactionMode). The thread holds an `Arc<DBInner>`
        // clone; `Drop` sets `shutting_down` and joins it.
        if inner.opt.compaction_mode == CompactionMode::Background {
            let bg_inner = db.inner.clone();
            let handle = std::thread::Builder::new()
                .name("rusty-leveldb-compaction".to_string())
                .spawn(move || bg_inner.background_loop())
                .expect("failed to spawn compaction thread");
            *db.bg_thread.get_mut() = Some(handle);
        }
        Ok(db)
    }

    /// Flushes the memtable to disk, stops background compaction and releases the database lock,
    /// so the database can be opened again before this handle is dropped.
    ///
    /// Afterwards every call that would modify the database's files (`put`, `delete`, `write`,
    /// `flush` and the compaction calls) fails. Reads keep working, but once another handle has
    /// opened the database they may miss its changes or fail on files it has deleted. Calling
    /// `close` again, even concurrently, does nothing.
    ///
    /// A write racing `close` on another thread either fails or is acknowledged; an acknowledged
    /// one may be left only in the WAL, and is recovered on reopen. If the flush fails (e.g. after
    /// a background error), the handle is still closed and the lock released, and the flush error
    /// is returned; every acknowledged write is in the WAL and is recovered on reopen.
    ///
    /// `close` waits for the write in progress, so it hangs if an earlier write panicked while
    /// leading a write group, leaving that writer in the queue. Dropping the handle does not wait.
    ///
    /// # Errors
    ///
    /// Returns the error of the final flush (see [`flush`](DB::flush)), else the error of
    /// releasing the database lock.
    pub fn close(&self) -> Result<()> {
        // Held throughout, so a concurrent `close` returns only once this one has finished.
        let mut bg_thread = self.bg_thread.lock();
        if self.inner.core.lock().shutting_down {
            return Ok(());
        }
        let flushed = self.inner.flush();
        self.inner.stop_modifications();
        if let Some(handle) = bg_thread.take() {
            let _ = handle.join();
        }
        let released = self.inner.release_lock();
        flushed.and(released)
    }

    // WRITE //

    /// Adds a single entry. It's a short, non-synchronous form of [`write`](DB::write): the entry
    /// reaches the OS before this returns, so it survives a process crash, but not necessarily a
    /// machine crash. Use `write(batch, true)` or call [`flush`](DB::flush) afterwards to make sure
    /// it is on disk.
    ///
    /// Takes `&self`: writes are serialized internally, so an `Arc<DB>` can be written from several
    /// threads concurrently.
    ///
    /// # Errors
    ///
    /// Fails with the latched background error once a compaction or WAL write has failed, with
    /// `IOError` once the handle is closed, with the I/O error of a failed WAL append (or, for a
    /// full memtable, of creating the next WAL), and with `InvalidArgument` once sequence numbers
    /// are exhausted. A write that fails after its WAL append may still be in the log and replay
    /// on reopen.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.inner.put(key, value)
    }

    /// Deletes a single entry. It has the same durability as [`put`](DB::put).
    ///
    /// # Errors
    ///
    /// Fails as [`put`](DB::put) does.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.inner.delete(key)
    }

    /// Applies a [`WriteBatch`] atomically. With `sync`, the write-ahead log is synced to disk
    /// before this returns; without it, the write has the durability of [`put`](DB::put).
    ///
    /// Concurrent writers are grouped into a single log write (group commit). As a defensive check,
    /// the batch is validated before it is queued and rejected with `Corruption` if malformed.
    ///
    /// # Errors
    ///
    /// Fails with `Corruption` if `batch` is malformed, and otherwise as [`put`](DB::put) does; a
    /// failed `sync` counts as a failed WAL append.
    pub fn write(&self, batch: WriteBatch, sync: bool) -> Result<()> {
        self.inner.write(batch, sync)
    }

    /// Makes sure that all pending changes (e.g. from [`put`](DB::put)) are stored on disk: it
    /// flushes the write-ahead log and writes the memtable to a level-0 table, waiting until that
    /// is done.
    ///
    /// # Errors
    ///
    /// Fails with the I/O error of flushing the WAL or of creating the WAL that replaces the
    /// flushed memtable's, with the latched background error once a compaction (including writing
    /// this flush's level-0 table) or a WAL write has failed, and with `IOError` once the handle
    /// is closed.
    pub fn flush(&self) -> Result<()> {
        self.inner.flush()
    }

    // READ //

    /// Reads the latest value for `key`. It is a lossy convenience over
    /// [`try_get`](DB::try_get): a read error (e.g. a corrupt block) is reported as `None`, like a
    /// missing key. Use [`try_get`](DB::try_get), [`get_into`](DB::get_into) or
    /// [`get_at`](DB::get_at) to tell the two apart.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.inner.get(key)
    }

    /// Reads the latest value for `key`. Returns `Ok(None)` if the key is not present, and
    /// `Err(_)` if the read failed (e.g. on a corrupt block).
    ///
    /// # Errors
    ///
    /// Fails with the error of reading a table file: `Corruption` for a damaged block or key, or
    /// the I/O error of opening or reading the file.
    pub fn try_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.inner.try_get(key)
    }

    /// Reads the value for `key` as of `snapshot`. Returns `Ok(None)` if the key is not present
    /// at the snapshot, and `Err(_)` if the read failed. A snapshot taken from another database
    /// handle (including an earlier handle of the same database) is rejected with
    /// `InvalidArgument`.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` for a snapshot of another handle, and otherwise as
    /// [`try_get`](DB::try_get) does.
    pub fn get_at(&self, snapshot: &Snapshot, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.inner.get_at(snapshot, key)
    }

    /// Reads the latest value for `key` into `buf`, returning `Ok(true)` if found, `Ok(false)` if
    /// not, and `Err(_)` if the read failed. `buf` is cleared first, whatever the outcome, and its
    /// capacity is reused.
    ///
    /// # Errors
    ///
    /// Fails as [`try_get`](DB::try_get) does.
    pub fn get_into(&self, key: &[u8], buf: &mut Vec<u8>) -> Result<bool> {
        self.inner.get_into(key, buf)
    }

    /// Returns the approximate number of bytes of file system space used by keys in each of the
    /// given `(start, limit)` ranges, one entry per range.
    ///
    /// The sizes measure file system space, so if the data compresses by a factor of ten, they
    /// are a tenth of the data's size. Keys that are only in the memtable are not counted.
    #[must_use]
    pub fn get_approximate_sizes(&self, ranges: &[(&[u8], &[u8])]) -> Vec<u64> {
        self.inner.get_approximate_sizes(ranges)
    }

    /// Returns the value of a database property, or `None` if there is no property called
    /// `name`. The properties are LevelDB's:
    ///
    /// * `leveldb.num-files-at-level<N>`: the number of table files at level `N` (`0..=6`).
    /// * `leveldb.stats`: a table with, for each level that has files or has been compacted into,
    ///   its file count and size, and the time spent compacting into it and the bytes those
    ///   compactions (including memtable flushes) read and wrote.
    /// * `leveldb.sstables`: every table file, level by level, with its size and key range.
    /// * `leveldb.approximate-memory-usage`: the bytes held by the memtables and the block cache.
    #[must_use]
    pub fn get_property(&self, name: &str) -> Option<String> {
        self.inner.get_property(name)
    }

    // ITERATORS AND SNAPSHOTS //

    /// Returns an iterator over the current state of the database. It does not see changes made
    /// after its creation.
    ///
    /// # Errors
    ///
    /// Fails with the I/O or `Corruption` error of opening a table file.
    pub fn new_iter(&self) -> Result<DBIterator> {
        self.inner.new_iter()
    }

    /// Returns an iterator over the database as of `snapshot`; the iterator keeps the snapshot
    /// alive. A snapshot taken from another database handle is rejected with `InvalidArgument`.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` for a snapshot of another handle, and otherwise as
    /// [`new_iter`](DB::new_iter) does.
    pub fn new_iter_at(&self, snapshot: &Snapshot) -> Result<DBIterator> {
        self.inner.new_iter_at(snapshot)
    }

    /// Returns a snapshot of the current state, to read the database as it is now with
    /// [`get_at`](DB::get_at) and [`new_iter_at`](DB::new_iter_at). Compaction keeps every entry
    /// the snapshot can see until its last clone is dropped.
    #[must_use]
    pub fn get_snapshot(&self) -> Snapshot {
        self.inner.get_snapshot()
    }

    // COMPACTION //

    /// Compacts the key range `[from, to]`; a `None` bound leaves that end unbounded, so
    /// `compact_range(None, None)` compacts the whole database. The memtable is flushed first.
    /// Returns once the compaction is done, whatever the [`CompactionMode`]: in `Background`
    /// mode the background thread does the work, otherwise the calling thread does.
    ///
    /// # Errors
    ///
    /// Fails with the latched background error once a compaction (including one this call ran)
    /// or a WAL write has failed, with `IOError` once the handle is closed, and with the I/O error
    /// of creating the WAL that replaces the flushed memtable's.
    pub fn compact_range(&self, from: Option<&[u8]>, to: Option<&[u8]>) -> Result<()> {
        self.inner.compact_range(from, to)
    }

    /// Runs pending compaction work until none is left: it flushes the immutable memtable if
    /// there is one, then runs level compactions until none is needed. It is the primary way to
    /// drive compaction in [`CompactionMode::Manual`], and forces a full catch-up in
    /// [`CompactionMode::Inline`]. In [`CompactionMode::Background`] it waits for the background
    /// thread to finish that work instead.
    ///
    /// # Errors
    ///
    /// Fails with the latched background error once a compaction has failed (including one this
    /// call ran), and with `IOError` once the handle is closed.
    pub fn maybe_compact(&self) -> Result<()> {
        self.inner.maybe_compact()
    }

    /// Does compaction work for roughly `budget` and returns whether more is pending: the
    /// incremental counterpart of [`maybe_compact`](DB::maybe_compact), for callers that cannot
    /// block until it is all done (e.g. a game loop) and call this until it returns `false`.
    ///
    /// A level compaction that outlives the budget is paused and resumed by the next call. A
    /// memtable flush or a piece of a [`compact_range`](DB::compact_range) is not split, so a
    /// call can overrun the budget by one of those. In [`CompactionMode::Background`] it does no
    /// work itself; it makes sure the background thread is busy and reports whether work is
    /// outstanding.
    ///
    /// # Errors
    ///
    /// Fails as [`maybe_compact`](DB::maybe_compact) does.
    pub fn compact_step(&self, budget: Duration) -> Result<bool> {
        self.inner.compact_step(budget)
    }
}

impl DBInner {
    // RECOVERY AND INITIALIZATION //

    /// new initializes a new `DBInner`, but doesn't touch disk.
    fn new<P: AsRef<Path>>(name: P, opt: SanitizedOptions, this: Weak<DBInner>) -> DBInner {
        let path = name.as_ref().to_owned();
        let opt = if opt.log.is_none() {
            let log = open_info_log(opt.env.as_ref(), &path);
            opt.with_log(log)
        } else {
            opt
        };

        // The block cache capacity is a BYTE budget; pass it through directly. Blocks are charged
        // their byte size at insert time (see table_reader::read_block).
        let block_cache = Arc::new(Cache::new(opt.block_cache_capacity_bytes));
        let cache = Arc::new(TableCache::new(
            &path,
            opt.clone(),
            block_cache.clone(),
            opt.max_open_files - NUM_NON_TABLE_CACHE_FILES,
        ));
        let vset = VersionSet::new(&path, opt.clone(), cache.clone());

        let mem = MemTable::new(opt.cmp.clone());

        DBInner {
            path,
            internal_cmp: Arc::new(InternalKeyCmp(opt.cmp.clone())),

            opt,

            log: Mutex::new(LogState {
                num: None,
                wal: Wal::Unopened,
            }),
            cache,
            block_cache,
            vset: share(vset),

            core: Mutex::new(DbCore {
                mem,
                imm: None,
                snaps: SnapshotList::new(),
                cstats: PerLevel::default(),
                file_lock: None,
                writers: VecDeque::new(),
                grouped_commits: 0,
                bg_scheduled: false,
                inline_lease: false,
                shutting_down: false,
                bg_error: None,
                manual: None,
                next_manual_id: 0,
                parked: None,
            }),
            write_cv: Condvar::new(),
            bg_cv: Condvar::new(),
            this,
        }
    }

    fn current(&self) -> Shared<Version> {
        self.vset.read().current()
    }

    /// `initialize_db` initializes a new database.
    fn initialize_db(&self) -> Result<()> {
        let manifest_num = FIRST_MANIFEST;
        let mut ve = VersionEdit::new();
        ve.set_comparator_name(self.opt.cmp.id());
        ve.set_log_num(None);
        ve.set_next_file(manifest_num.next()?);
        ve.set_last_seq(SequenceNumber::ZERO);

        {
            let manifest = manifest_file_name(&self.path, manifest_num);
            let manifest_file = self.opt.env.open_writable_file(Path::new(&manifest))?;
            let mut lw = LogWriter::new(manifest_file);
            lw.add_record(&ve.encode())?;
            lw.flush()?;
            // Make the initial MANIFEST durable before CURRENT references it,
            // mirroring the descriptor sync in log_and_apply.
            lw.sync()?;
        }
        set_current_file(self.opt.env.as_ref(), &self.path, manifest_num)
    }

    /// recover recovers from the existing state on disk. If the wrapped result is `true`, then
    /// `log_and_apply()` should be called after recovery has finished.
    fn recover(&self, ve: &mut VersionEdit) -> Result<bool> {
        let _ = self.opt.env.mkdir(Path::new(&self.path));
        self.acquire_lock()?;

        // Both create_if_missing and error_if_exists are decided by whether the CURRENT file
        // exists, not by whether the database *directory* exists: a directory-based
        // error_if_exists check would never fire on MemEnv, whose flat filesystem has no
        // directory entries. Any outcome other than NotFound means CURRENT exists, even if it is
        // unreadable or corrupt; such errors are reported as they are.
        match read_current_file(self.opt.env.as_ref(), &self.path) {
            Err(e) if e.code == StatusCode::NotFound => {
                if !self.opt.create_if_missing {
                    return err(
                        StatusCode::InvalidArgument,
                        "database does not exist and create_if_missing is false",
                    );
                }
                self.initialize_db()?;
            }
            _ if self.opt.error_if_exists => {
                return err(StatusCode::AlreadyExists, "database already exists");
            }
            Err(e) => return Err(e),
            Ok(_) => {}
        }

        // If save_manifest is true, log_and_apply() should run later to write the new manifest.
        let mut save_manifest = self.vset.write().recover()?;

        // Recover from all log files not in the descriptor.
        let mut max_seq = SequenceNumber::ZERO;
        let filenames = self.opt.env.children(&self.path)?;
        let mut expected = self.vset.write().live_files();
        let mut log_files = vec![];

        for file in &filenames {
            let Ok(parsed) = parse_file_name(file) else {
                continue;
            };
            if let Some(num) = parsed.number() {
                expected.remove(&num);
            }
            if let ParsedName::Log(num) = parsed {
                let vs = self.vset.read();
                if Some(num) >= vs.log_num || Some(num) == vs.prev_log_num {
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
            self.vset.write().mark_file_number_used(log_files[i])?;
        }

        self.vset.write().raise_last_sequence_to(max_seq);

        Ok(save_manifest)
    }

    /// `recover_log_file` reads a single log file into a memtable, writing new L0 tables if
    /// necessary. If `is_last` is true, it checks whether the log file can be reused, and sets up
    /// the database's logging handles appropriately if that's the case.
    fn recover_log_file(
        &self,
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
        let mut max_seq = SequenceNumber::ZERO;
        let mut save_manifest = false;
        let mut dropped_any = false;

        loop {
            // read() returns Ok(false) for a clean EOF (including a writer that crashed mid-record,
            // treated as a clean truncation), and Err only for a genuine read error. In-log
            // corruption is skipped by the reader and handled by report_log_corruption.
            //
            // A read error fails recovery even without paranoid_checks (LevelDB ignores it unless
            // paranoid_checks): the log is deleted once recovery succeeds, so replaying only the
            // readable prefix would lose the rest.
            let read = logreader.read(&mut scratch);
            for dropped in logreader.take_dropped() {
                dropped_any = true;
                self.report_log_corruption(&filename, dropped.bytes, dropped.reason)?;
            }
            if !read? {
                break;
            }
            if let Err(e) = batch.set_contents(&scratch) {
                self.report_log_corruption(&filename, scratch.len(), e)?;
                continue;
            }
            // The batch bytes come straight off disk and may be corrupt. A malformed batch
            // surfaces a Corruption error here, which fails recovery with paranoid_checks.
            // Otherwise, as in LevelDB, the error is logged and replay continues. The entries
            // inserted before the error stay in the memtable, so the batch still counts towards
            // max_seq: their sequence numbers must not be handed out again.
            let first_seq = match batch.sequence() {
                Ok(seq) => seq,
                Err(e) => {
                    self.report_log_corruption(&filename, scratch.len(), e)?;
                    continue;
                }
            };
            match batch.insert_into_memtable(first_seq, &mem) {
                Ok(0) => {}
                Ok(duplicates) => {
                    log!(
                        self.opt.log,
                        "log file {:06}: skipped {} entries already replayed",
                        log_num,
                        duplicates
                    );
                }
                Err(e) if self.opt.paranoid_checks => return Err(e),
                Err(e) => {
                    log!(
                        self.opt.log,
                        "log file {:06}: ignoring error: {}",
                        log_num,
                        e
                    );
                }
            }

            // `insert_into_memtable` fails before the first entry whose sequence number would be
            // out of range, so the ones that made it into the memtable end at or below this.
            let last_seq =
                SequenceNumber::new((first_seq.get() + u64::from(batch.count())).saturating_sub(1))
                    .unwrap_or(SequenceNumber::MAX);
            if last_seq > max_seq {
                max_seq = last_seq;
            }
            if mem.approx_mem_usage() > self.opt.write_buffer_size {
                compactions += 1;
                self.write_recovered_table(&mem, ve)?;
                save_manifest = true;
                mem = MemTable::new(cmp.clone());
            }
            batch.clear();
        }

        // Check if we can reuse the last log file. Only a log from which the reader dropped nothing
        // and that ends with a complete record is appended to: a torn or corrupt tail reads as the
        // end of the log, but its header would frame the records appended after it, losing them
        // on the next recovery. A record the reader returned intact but whose batch is malformed
        // does not prevent reuse, since the log's framing is still sound.
        let mut reuse = self.opt.reuse_logs && is_last && compactions == 0;
        if reuse
            && (dropped_any
                || logreader.last_record_end() != self.opt.env.size_of(Path::new(&filename))?)
        {
            log!(
                self.opt.log,
                "not reusing log file {:?}: it did not replay cleanly to its end",
                filename
            );
            reuse = false;
        }
        if reuse {
            log!(self.opt.log, "reusing log file {:?}", filename);
            let oldsize = logreader.last_record_end();
            let oldfile = self.opt.env.open_appendable_file(Path::new(&filename))?;
            let lw = LogWriter::new_with_off(BufWriter::new(oldfile), oldsize);
            {
                let mut ls = self.log.lock();
                assert!(matches!(ls.wal, Wal::Unopened));
                *ls = LogState::active(log_num, lw);
            }
            self.core.lock().mem = mem;
        } else if mem.len() > 0 {
            // Log is not reused, so write out the accumulated memtable.
            save_manifest = true;
            self.write_recovered_table(&mem, ve)?;
        }

        Ok((save_manifest, max_seq))
    }

    /// `write_recovered_table` writes a memtable replayed from a WAL to a table file and adds it
    /// to `ve`.
    fn write_recovered_table(&self, mem: &MemTable, ve: &mut VersionEdit) -> Result<()> {
        let mut core = self.core.lock();
        if let Some((level, stats, num)) = self.write_l0_table(mem, ve, None)? {
            Self::add_stats(&mut core, level, stats);
            // Recovery is single-threaded and `ve` is applied by the caller; the in-flight marker
            // is no longer needed once the file exists on disk.
            self.clear_pending_outputs(&[num]);
        }
        Ok(())
    }

    /// `report_log_corruption` handles `bytes` of a WAL that recovery has to skip because of
    /// `reason`: with `paranoid_checks` this fails recovery, otherwise the loss is only logged.
    fn report_log_corruption(&self, filename: &Path, bytes: usize, reason: Status) -> Result<()> {
        log!(
            self.opt.log,
            "{}{}: dropping {} bytes; {}",
            if self.opt.paranoid_checks {
                ""
            } else {
                "(ignoring error) "
            },
            filename.display(),
            bytes,
            reason
        );
        if self.opt.paranoid_checks {
            return Err(reason.annotate(filename.display().to_string()));
        }
        Ok(())
    }

    /// `clear_pending_outputs` releases the in-flight markers for a set of table file numbers once
    /// they are either installed in a version or have been cleaned up.
    fn clear_pending_outputs(&self, nums: &[FileNum]) {
        if nums.is_empty() {
            return;
        }
        let mut vset = self.vset.write();
        for &n in nums {
            vset.remove_pending_output(n);
        }
    }

    /// `delete_obsolete_files` removes files that are no longer needed from the file system.
    fn delete_obsolete_files(&self, core: &DbCore) -> Result<()> {
        // After a background error it is unknown whether a new version was committed, so the
        // in-memory live set may miss files the MANIFEST references.
        if core.bg_error.is_some() {
            return Ok(());
        }
        let files = self.vset.write().live_files();
        let filenames = self.opt.env.children(Path::new(&self.path))?;
        for name in filenames {
            let Ok(parsed) = parse_file_name(&name) else {
                continue;
            };
            let keep = match parsed {
                ParsedName::Log(num) => Some(num) >= self.vset.read().log_num,
                ParsedName::Descriptor(num) => num >= self.vset.read().manifest_num,
                // NOTE: In this non-concurrent implementation, we likely never find temp files.
                ParsedName::Table(num) | ParsedName::Temp(num) => files.contains(&num),
                ParsedName::Current | ParsedName::Lock | ParsedName::InfoLog => true,
            };
            if keep {
                continue;
            }

            if let ParsedName::Table(num) = parsed {
                let _ = self.cache.evict(num);
            }
            log!(self.opt.log, "Deleting file {:?}", parsed);
            if let Err(e) = self.opt.env.delete(&self.path.join(&name)) {
                log!(self.opt.log, "Deleting file {:?} failed: {}", parsed, e);
            }
        }
        Ok(())
    }

    /// `acquire_lock` acquires the lock file.
    fn acquire_lock(&self) -> Result<()> {
        let lock_r = self.opt.env.lock(Path::new(&lock_file_name(&self.path)));
        match lock_r {
            Ok(lockfile) => {
                self.core.lock().file_lock = Some(lockfile);
                Ok(())
            }
            Err(ref e) if e.code == StatusCode::LockError => err(
                StatusCode::LockError,
                "database lock is held by another instance",
            ),
            Err(e) => Err(e),
        }
    }

    /// `release_lock` releases the lock file, if it's currently held.
    fn release_lock(&self) -> Result<()> {
        let l = self.core.lock().file_lock.take();
        if let Some(l) = l {
            self.opt.env.unlock(l)
        } else {
            Ok(())
        }
    }
}

impl DBInner {
    // WRITE //

    /// See [`DB::put`].
    pub(crate) fn put(&self, k: &[u8], v: &[u8]) -> Result<()> {
        let mut wb = WriteBatch::new();
        wb.put(k, v);
        self.write(wb, false)
    }

    /// See [`DB::delete`].
    pub(crate) fn delete(&self, k: &[u8]) -> Result<()> {
        let mut wb = WriteBatch::new();
        wb.delete(k);
        self.write(wb, false)
    }

    /// See [`DB::write`].
    ///
    /// This is the group-commit path. Every caller enqueues a `Writer` and waits until it is either
    /// finished by an earlier leader or becomes the front of the queue. The front writer runs
    /// `make_room_for_write`, merges the batches of the writers behind it (`build_batch_group`),
    /// assigns consecutive sequence numbers, appends to the WAL and inserts into the memtable with
    /// the core lock RELEASED (safe because it alone owns the log while it is the front writer),
    /// then re-locks, advances `last_seq`, and wakes every writer in the group with the shared
    /// result.
    ///
    /// `validate` is a defensive check: batches built through the public API are well-formed, but
    /// a malformed one must never reach the WAL or the memtable.
    pub(crate) fn write(&self, batch: WriteBatch, sync: bool) -> Result<()> {
        batch.validate()?;
        let w = Writer::new(WriterKind::Write { batch, sync });

        let mut core = self.core.lock();
        core.writers.push_back(w.clone());

        // Wait until this writer is finished by a leader, or reaches the front of the queue.
        while w.outcome.get().is_none() && !Self::is_front(&core, &w) {
            self.write_cv.wait(&mut core);
        }
        if let Some(outcome) = w.outcome.get() {
            // Finished as part of an earlier leader's group.
            return outcome.clone();
        }

        // This writer is now the front of the queue -- it is the group leader.
        let (mut core, status, len) = self.as_front_writer(&w, || self.lead_write_group(core, &w));

        // Pop every writer in this group, fan the shared status out to each follower and wake it.
        // Then signal the new front, if any.
        let mut group = core.writers.drain(..len);
        let leader = group.next().expect("writer queue underflow");
        debug_assert!(Arc::ptr_eq(&leader, &w));
        for follower in group {
            let first = follower.outcome.set(status.clone());
            debug_assert!(first.is_ok(), "a writer was committed twice");
        }

        // A memtable may have been rotated to `imm` by make_room_for_write, or this batch may have
        // pushed a level over its compaction threshold: wake the background thread if there is now
        // work to do. This also covers seek-triggered needs_compaction.
        self.maybe_schedule_compaction(&mut core);
        drop(core);
        // A single shared condvar: wake all waiters so the new front (and any newly-finished
        // followers) re-check their predicate.
        self.write_cv.notify_all();

        status
    }

    /// `as_front_writer` runs `lead` on behalf of `w`, the front of the writer queue. If `lead`
    /// panics, the panic is latched as a background error and `w` is popped before the panic
    /// resumes, so the writers queued behind it take their turn and fail fast instead of waiting
    /// forever for a front writer that is gone. Followers already grouped under `w` get that
    /// error too, even though their batch may be in the WAL and replay on reopen — the same
    /// contract as a failed WAL append. `lead` must own any core guard it uses, so that the lock
    /// is free once it has unwound.
    fn as_front_writer<T>(&self, w: &Arc<Writer>, lead: impl FnOnce() -> T) -> T {
        match panic::catch_unwind(AssertUnwindSafe(lead)) {
            Ok(r) => r,
            Err(payload) => {
                let mut core = self.core.lock();
                self.record_background_error(&mut core, panic_status("write panicked", &*payload));
                let front = core.writers.pop_front().expect("writer queue underflow");
                debug_assert!(Arc::ptr_eq(&front, w));
                drop(core);
                self.write_cv.notify_all();
                panic::resume_unwind(payload);
            }
        }
    }

    /// `lead_write_group` does the group leader's part of `write`: make room, merge the batches
    /// queued behind `w` into one group, append it to the WAL and insert it into the memtable.
    /// Returns the core guard, the group's status and the number of writers in the group (at the
    /// front of the queue, `w` first).
    fn lead_write_group<'a>(
        &'a self,
        core: MutexGuard<'a, DbCore>,
        w: &Arc<Writer>,
    ) -> (MutexGuard<'a, DbCore>, Result<()>, usize) {
        // make_room_for_write may release the core lock to sleep, or to wait for or run a
        // compaction.
        let (mut core, room) = self.make_room_for_write(core, false);

        let mut status: Result<()>;
        // The number of writers in this leader's group; defaults to just the leader.
        let mut len = 1;

        if let Err(e) = room {
            status = Err(e);
        } else {
            // Build the merged group batch, assign sequence numbers.
            let last_seq = self.vset.read().last_sequence();
            let WriteGroup {
                batch: group,
                len: group_len,
                sync,
            } = Self::build_batch_group(&core, w);
            len = group_len;
            let count = u64::from(group.count());
            if len > 1 {
                core.grouped_commits += 1;
            }
            let Some(seq_start) = last_seq
                .checked_add(1)
                .filter(|_| last_seq.checked_add(count).is_some())
            else {
                return (
                    core,
                    err(StatusCode::InvalidArgument, "sequence numbers exhausted"),
                    len,
                );
            };

            // Clone the live memtable handle, then RELEASE the core lock for the WAL append + fsync +
            // memtable insert. This is safe because w is the sole front writer and therefore the
            // sole owner of the log and the sole writer into `mem` right now.
            let mem = core.mem.clone();
            drop(core);

            let wal_bytes = group.encode_with_seq(seq_start);
            let appended = self.append_to_log(&wal_bytes, sync);
            status = appended.clone();
            if status.is_ok() {
                // WAL-before-memtable: the record is durable (or at least buffered/fsynced) before
                // it becomes visible.
                status = group
                    .insert_into_memtable(seq_start, &mem)
                    .map(|duplicates| {
                        debug_assert_eq!(duplicates, 0, "fresh sequence numbers collided");
                    });
            }

            core = self.core.lock();
            if let Err(e) = appended {
                // A failed append or fsync may have left part of the record in the log, so
                // anything appended after it could be misframed and lost on recovery. Poison the
                // DB, as LevelDB does for a failed sync and RocksDB for any WAL error: every
                // subsequent write then fails fast.
                self.record_background_error(&mut core, e);
            }
            // Advance last_seq ONLY after the whole group is in the memtable, and under the core
            // lock, so a concurrent reader capturing last_seq never observes half a group. Advance
            // it even when the write failed: the group's record may already be in the WAL, and a
            // later write reusing its sequence numbers would replay as duplicate internal keys.
            self.vset.write().advance_last_sequence(count);
        }
        (core, status, len)
    }

    /// Returns true if `w` is the front of the writer queue.
    fn is_front(core: &DbCore, w: &Arc<Writer>) -> bool {
        core.writers.front().is_some_and(|f| Arc::ptr_eq(f, w))
    }

    /// `build_batch_group` merges the batches of the leader (`leader`, which must be the front of
    /// the queue) and the writers immediately behind it into a single group batch, subject to these
    /// limits:
    ///   * total size capped at 1 MiB, or `size + 128 KiB` when the leader's batch is <= 128 KiB
    ///     (so a small leader is not slowed down too much);
    ///   * a sync follower is never merged into a non-sync leader's group.
    fn build_batch_group(core: &DbCore, leader: &Arc<Writer>) -> WriteGroup {
        let WriterKind::Write {
            batch: leader_batch,
            sync,
        } = &leader.kind
        else {
            unreachable!("a barrier never leads a write group");
        };
        let mut group = WriteGroup {
            batch: WriteBatch::new(),
            len: 1,
            sync: *sync,
        };
        let mut size = leader_batch.approximate_size();
        group.batch.append(leader_batch);

        let mut max_size = 1 << 20;
        if size <= (128 << 10) {
            max_size = size + (128 << 10);
        }

        // Iterate writers after the leader.
        for w in core.writers.iter().skip(1) {
            let WriterKind::Write { batch, sync } = &w.kind else {
                // A barrier has no batch and must take its own turn as the front writer; never
                // absorb it into a group.
                break;
            };
            if *sync && !group.sync {
                // Do not include a sync write into a batch handled by a non-sync write.
                break;
            }
            size += batch.approximate_size();
            if size > max_size {
                // Do not make the batch too big.
                break;
            }
            group.batch.append(batch);
            group.len += 1;
        }
        group
    }

    /// `append_to_log` writes `bytes` to the WAL and, when `sync` is set, fsyncs it. Called by the
    /// front writer with the CORE lock released; the log's own mutex (uncontended, since only the
    /// front writer touches the log) provides exclusion.
    ///
    /// On failure the WAL is closed without flushing: part of the record may still be buffered,
    /// and writing it out later would misframe the log.
    fn append_to_log(&self, bytes: &[u8], sync: bool) -> Result<()> {
        let mut ls = self.log.lock();
        let log = match &mut ls.wal {
            Wal::Active(log) => log,
            Wal::Poisoned => {
                return err(
                    StatusCode::IOError,
                    "the WAL was closed after a write error",
                );
            }
            Wal::Unopened => return err(StatusCode::IOError, "the WAL is not open"),
        };
        let mut r = log.add_record(bytes).map(|_| ());
        if r.is_ok() && sync {
            // A sync write must be durable before we acknowledge it: flush the buffer into the file
            // and fsync.
            r = log.sync();
        }
        if r.is_err()
            && let Wal::Active(log) = mem::replace(&mut ls.wal, Wal::Poisoned)
        {
            let (_file, _discarded) = log.into_inner().into_parts();
        }
        r
    }

    /// `enter_barrier` queues a barrier writer and waits until it is the FRONT of the writer queue,
    /// i.e. until every earlier write has finished. The barrier carries no batch and is never
    /// absorbed into a group (see `build_batch_group`), so once it is the front writer its holder
    /// alone owns `mem`/the log. Must be paired with `leave_barrier`.
    fn enter_barrier(&self) -> (MutexGuard<'_, DbCore>, Arc<Writer>) {
        let w = Writer::new(WriterKind::Barrier);

        let mut core = self.core.lock();
        core.writers.push_back(w.clone());
        while !Self::is_front(&core, &w) {
            self.write_cv.wait(&mut core);
        }
        (core, w)
    }

    /// `leave_barrier` pops the barrier `w` from the front of the writer queue and wakes the next
    /// writer.
    fn leave_barrier(&self, mut core: MutexGuard<'_, DbCore>, w: &Arc<Writer>) {
        let front = core.writers.pop_front().expect("writer queue underflow");
        debug_assert!(Arc::ptr_eq(&front, w));
        drop(core);
        self.write_cv.notify_all();
    }

    /// `force_memtable_compaction` rotates the current memtable and compacts it, taking a turn as
    /// the FRONT of the writer queue so the rotation can never race a group leader that is
    /// inserting into `mem` with the core lock released.
    fn force_memtable_compaction(&self) -> Result<()> {
        let (core, w) = self.enter_barrier();

        // make_room_for_write with force=true rotates a non-empty memtable into `imm` (allocating a
        // new WAL) and schedules the background thread to flush it; it does NOT wait for the flush.
        // An empty memtable is left as-is (no pointless rotation).
        let (mut core, r) = self.as_front_writer(&w, || self.make_room_for_write(core, true));
        self.maybe_schedule_compaction(&mut core);

        self.leave_barrier(core, &w);
        r
    }

    /// `stop_modifications` makes this handle stop touching the database's files: it waits for the
    /// write in progress and, in Inline/Manual mode, for the inline compaction driver, then sets
    /// `shutting_down`, after which every write, flush and compaction fails fast. In Background
    /// mode the caller must still join the background thread, which may be mid-compaction.
    fn stop_modifications(&self) {
        let (mut core, w) = self.enter_barrier();
        if self.opt.compaction_mode == CompactionMode::Background {
            core.shutting_down = true;
        } else {
            core = self.with_driver_lease(core, |mut core| {
                core.shutting_down = true;
                core
            });
        }
        self.bg_cv.notify_all();
        self.leave_barrier(core, &w);
    }

    /// `flush_wal` flushes the write-ahead log's buffer to its file (durability of the WAL bytes).
    /// It does NOT compact the memtable, so data written since the last L0 flush stays recoverable
    /// only via the WAL. Used by `Drop` and by tests that specifically exercise WAL recovery.
    fn flush_wal(&self) -> Result<()> {
        if let Wal::Active(log) = &mut self.log.lock().wal {
            log.flush()?;
        }
        Ok(())
    }

    /// See [`DB::flush`].
    pub(crate) fn flush(&self) -> Result<()> {
        self.flush_wal()?;
        // Rotate a non-empty memtable into `imm` and let the background thread write it to L0.
        self.force_memtable_compaction()?;
        // Wait until the background thread has drained `imm` into an L0 table.
        self.wait_for_imm_flushed()
    }

    /// `wait_for_imm_flushed` drains `imm` to an L0 table. In `Background` mode it blocks until the
    /// background thread has written `imm` to L0 (or fails fast on a latched background error /
    /// shutdown). In `Inline`/`Manual` mode there is no thread to wait on, so it flushes `imm`
    /// INLINE on the calling thread under the driver lease. Callers must NOT hold the core lock.
    fn wait_for_imm_flushed(&self) -> Result<()> {
        let mut core = self.core.lock();
        if self.opt.compaction_mode != CompactionMode::Background {
            // Inline/Manual: flush the frozen memtable ourselves (single-driver via the lease).
            core = self.with_driver_lease(core, |mut core| {
                while core.imm.is_some() && core.bg_error.is_none() && !core.shutting_down {
                    core = self.bg_compact_memtable(core);
                }
                core
            });
            return core.check_usable();
        }
        loop {
            core.check_usable()?;
            if core.imm.is_none() {
                return Ok(());
            }
            self.maybe_schedule_compaction(&mut core);
            self.bg_cv.wait(&mut core);
        }
    }
}

impl DBInner {
    // READ //

    /// Captures a consistent read snapshot -- the memtable handle, the immutable-memtable handle,
    /// and the current version -- under one brief hold of the core lock. Since writers run
    /// concurrently through `&self`, this is what prevents torn reads: the front writer only mutates
    /// `mem`/`imm`/current-version and advances `last_seq` while holding this same lock, so a reader
    /// that captures here sees a coherent set. The seq is supplied by the caller (a snapshot seq, or
    /// `last_seq` captured under this lock for a "latest" read).
    fn capture(&self, core: &DbCore) -> (MemTable, Option<MemTable>, Shared<Version>) {
        (
            core.mem.clone(),
            core.imm.clone(),
            self.vset.read().current(),
        )
    }

    /// `do_get` performs a lookup without holding any DB-wide lock across I/O. It is `&self` so
    /// several gets (and concurrent writers) may run at once.
    ///
    /// Concurrency model: the `(mem, imm, current)` handles are captured together under one brief
    /// core lock (see `capture`) and are cheap clones sharing storage. The `SkipMap` supports one
    /// writer + many lock-free readers, which is exactly what group commit produces (only the front
    /// writer inserts). The table-cache/disk I/O below runs holding NO internal DB lock.
    fn do_get(
        &self,
        seq: SequenceNumber,
        key: &[u8],
        mem: &MemTable,
        imm: Option<&MemTable>,
        current: &Shared<Version>,
    ) -> Result<Option<Vec<u8>>> {
        // Using this lookup key will skip all entries with higher sequence numbers, because they
        // will compare "Lesser" using the InternalKeyCmp
        let lkey = LookupKey::new(key, seq);

        // Lock-free memtable / immutable-memtable lookups (SkipMap readers need no lock).
        for table in std::iter::once(mem).chain(imm) {
            match table.get(&lkey) {
                LookupResult::Value(v) => return Ok(Some(v)),
                LookupResult::Deleted => return Ok(None),
                LookupResult::NotFound => {}
            }
        }

        // The Version is read-locked only to pick the candidate tables, not while they are read: a
        // reader parked on the lock across slow I/O would stall the Version's writers (a flush's
        // log_and_apply, note_seek_compaction below), and every reader queued behind them.
        // `current` keeps the Version, and so its files, alive until the search is done.
        let lookup = current.read().lookup(lkey.internal_key());
        // A read error (corrupt block, checksum mismatch, failed decompression) must propagate to
        // the caller; only a miss or a deletion yields `None`. Swallowing the error here would turn
        // undecodable data into a silent "key not found".
        let (result, stats) = lookup.get(lkey.internal_key())?;
        let candidate = crate::db::version::charge_seek(stats);

        // Rare path: a file's seek budget hit zero. Escalate to a brief Version *write* lock to
        // record the seek-compaction candidate, then take the core lock briefly to schedule a
        // background compaction. `get` is `&self`, but scheduling only sets a flag and notifies the
        // background thread; it never runs the compaction inline.
        if let Some((file, level)) = candidate {
            current.write().note_seek_compaction(file, level);
            let mut core = self.core.lock();
            self.maybe_schedule_compaction(&mut core);
        }
        Ok(result)
    }

    /// `get_internal` captures a consistent read snapshot (mem/imm/current under one brief core
    /// lock) and performs the lookup at sequence `seq`. Lets unit tests read at an arbitrary
    /// sequence.
    #[cfg(test)]
    fn get_internal(&self, seq: SequenceNumber, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (mem, imm, current) = {
            let core = self.core.lock();
            self.capture(&core)
        };
        self.do_get(seq, key, &mem, imm.as_ref(), &current)
    }

    /// See [`DB::get_at`]. The ownership check and the capture share one hold of the core lock.
    pub(crate) fn get_at(&self, snapshot: &Snapshot, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (mem, imm, current) = {
            let core = self.core.lock();
            core.snaps.check_owned(snapshot)?;
            self.capture(&core)
        };
        self.do_get(snapshot.sequence(), key, &mem, imm.as_ref(), &current)
    }

    /// See [`DB::try_get`].
    pub(crate) fn try_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (seq, mem, imm, current) = {
            let core = self.core.lock();
            // last_seq is read under the core lock so it is consistent with the captured mem/imm.
            let seq = self.vset.read().last_sequence();
            let (mem, imm, current) = self.capture(&core);
            (seq, mem, imm, current)
        };
        self.do_get(seq, key, &mem, imm.as_ref(), &current)
    }

    /// See [`DB::get`].
    #[must_use]
    pub(crate) fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.try_get(key).unwrap_or_default()
    }

    /// See [`DB::get_into`]. The lookup itself still allocates internally for now.
    pub(crate) fn get_into(&self, key: &[u8], buf: &mut Vec<u8>) -> Result<bool> {
        buf.clear();
        let (seq, mem, imm, current) = {
            let core = self.core.lock();
            let seq = self.vset.read().last_sequence();
            let (mem, imm, current) = self.capture(&core);
            (seq, mem, imm, current)
        };
        match self.do_get(seq, key, &mem, imm.as_ref(), &current)? {
            Some(v) => {
                buf.extend_from_slice(&v);
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

impl DBInner {
    // SIZES //

    /// See [`DB::get_approximate_sizes`].
    pub(crate) fn get_approximate_sizes(&self, ranges: &[(&[u8], &[u8])]) -> Vec<u64> {
        // Tables are opened without the VersionSet or Version lock; `current` keeps their files
        // alive meanwhile.
        let current = self.current();
        let tables = current.read().tables();
        ranges
            .iter()
            .map(|(start, limit)| {
                let start_ikey = LookupKey::new(start, SequenceNumber::MAX);
                let limit_ikey = LookupKey::new(limit, SequenceNumber::MAX);
                let start_offset = tables.approximate_offset(start_ikey.internal_key()) as u64;
                let limit_offset = tables.approximate_offset(limit_ikey.internal_key()) as u64;
                limit_offset.saturating_sub(start_offset)
            })
            .collect()
    }
}

impl DBInner {
    // PROPERTIES //

    /// See [`DB::get_property`].
    pub(crate) fn get_property(&self, name: &str) -> Option<String> {
        let name = name.strip_prefix("leveldb.")?;
        if let Some(level) = name.strip_prefix("num-files-at-level") {
            let level = parse_level(level)?;
            return Some(self.current().read().num_level_files(level).to_string());
        }
        match name {
            "stats" => Some(self.stats_property()),
            "sstables" => Some(self.current().read().debug_string()),
            "approximate-memory-usage" => {
                let memtables = {
                    let core = self.core.lock();
                    core.mem.approx_mem_usage()
                        + core.imm.as_ref().map_or(0, MemTable::approx_mem_usage)
                };
                let block_cache = self.block_cache.usage();
                Some((memtables + block_cache).to_string())
            }
            _ => None,
        }
    }

    // The byte and microsecond counts are only displayed, rounded to whole MB and seconds; f64
    // represents every count below 2^53 exactly, far beyond any real database.
    #[allow(clippy::cast_precision_loss)]
    fn stats_property(&self) -> String {
        use std::fmt::Write as _;

        const MB: f64 = 1_048_576.0;
        let (cstats, current) = {
            let core = self.core.lock();
            (core.cstats, self.current())
        };
        let v = current.read();
        let mut out = String::from(
            "                               Compactions\n\
             Level  Files Size(MB) Time(sec) Read(MB) Write(MB)\n\
             --------------------------------------------------\n",
        );
        for (level, stats) in cstats.iter_levels() {
            let files = v.num_level_files(level);
            if stats.micros > 0 || files > 0 {
                writeln!(
                    out,
                    "{:3} {:8} {:8.0} {:9.0} {:8.0} {:9.0}",
                    level,
                    files,
                    v.num_level_bytes(level) as f64 / MB,
                    stats.micros as f64 / 1e6,
                    stats.read as f64 / MB,
                    stats.written as f64 / MB,
                )
                .expect("writing to a String cannot fail");
            }
        }
        out
    }
}

/// Parses the level of `leveldb.num-files-at-level<N>`: decimal digits only, below `NUM_LEVELS`.
fn parse_level(digits: &str) -> Option<Level> {
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok().and_then(Level::new)
}

impl DBInner {
    // ITERATOR //

    /// See [`DB::new_iter`].
    pub(crate) fn new_iter(&self) -> Result<DBIterator> {
        let snapshot = self.get_snapshot();
        self.new_iter_at(&snapshot)
    }

    /// See [`DB::new_iter_at`]. The memtable/immutable-memtable iterators and the current version
    /// are captured together under one brief core lock, so the iterator sees a coherent view even
    /// while writers run concurrently (newly-inserted keys may or may not appear).
    pub(crate) fn new_iter_at(&self, ss: &Snapshot) -> Result<DBIterator> {
        self.core.lock().snaps.check_owned(ss)?;
        let (merge, version) = self.merge_iterators()?;
        Ok(DBIterator::new(
            self.opt.cmp.clone(),
            self.this.clone(),
            merge,
            ss.clone(),
            version,
        ))
    }

    /// `merge_iterators` produces a `MergingIter` merging the entries in the memtable, the
    /// immutable memtable, and table files from all levels. The memtables and the current version
    /// are captured together under one brief core lock so the set is consistent; the tables are
    /// opened after it is released (and without the Version's lock), so a slow open does not hold
    /// up writers, snapshots or flushes.
    ///
    /// Returns the merging iterator together with the `Shared<Version>` it was built from, so the
    /// caller (a `DBIterator`) can hold a strong reference to that version for its whole lifetime.
    /// That keeps the version registered as live in the `VersionSet` and prevents
    /// `delete_obsolete_files` from removing the sstables the iterator still reads.
    fn merge_iterators(&self) -> Result<(MergingIter, Shared<Version>)> {
        let mut iters: Vec<Box<dyn LdbIterator + Send>> = vec![];
        let current = {
            let core = self.core.lock();
            if core.mem.len() > 0 {
                iters.push(Box::new(core.mem.iter()));
            }
            if let Some(ref imm) = core.imm
                && imm.len() > 0
            {
                iters.push(Box::new(imm.iter()));
            }
            self.vset.read().current()
        };

        let tables = current.read().tables();
        iters.extend(tables.new_iters()?);

        Ok((MergingIter::new(self.internal_cmp.clone(), iters), current))
    }
}

impl DBInner {
    // SNAPSHOTS //

    /// See [`DB::get_snapshot`].
    pub(crate) fn get_snapshot(&self) -> Snapshot {
        let mut core = self.core.lock();
        // last_seq under the core lock is consistent with concurrent writers' visibility.
        let seq = self.vset.read().last_sequence();
        core.snaps.new_snapshot(seq)
    }
}

impl DBInner {
    // STATISTICS //
    fn add_stats(core: &mut DbCore, level: Level, cs: CompactionStats) {
        core.cstats[level].add(cs);
    }

    /// `record_read_sample` charges a read sample for `k` and, if that marks a seek-compaction
    /// candidate, schedules a background compaction. In Inline/Manual mode the candidate is left
    /// marked for the next foreground compaction driver.
    pub(crate) fn record_read_sample(&self, k: &InternalKey) {
        let current = self.current();
        let candidate = current.read().sample_read(k);
        if let Some((file, level)) = candidate
            && current.write().note_seek_compaction(file, level)
        {
            let mut core = self.core.lock();
            self.maybe_schedule_compaction(&mut core);
        }
    }
}

impl DBInner {
    // COMPACTIONS //

    /// `num_level_0_files` returns the number of files currently in level 0 of the current version.
    /// Used to drive L0 write throttling (slowdown/stop triggers).
    fn num_level_0_files(&self) -> usize {
        self.current().read().num_level_files(Level::ZERO)
    }

    /// `make_room_for_write` ensures there is room for a new write. It applies L0 backpressure and,
    /// if the memtable has become too large, switches to a new memtable and triggers a compaction.
    ///
    /// This runs on the FRONT writer while it holds the core lock (passed in as `core`). It returns
    /// the guard back so the caller keeps the lock.
    ///
    /// In `Background` mode this is WAIT-based. At the slowdown trigger it sleeps 1ms with the core
    /// lock released. At the stop trigger, or when a previous memtable is still pending compaction
    /// (`imm`), it schedules a background compaction and WAITS on `bg_cv` (the background thread
    /// signals it on completion). When the memtable is full and `imm` is free, it rotates `mem`
    /// into `imm`, opens a new WAL, schedules the flush, and CONTINUES the loop (`force = false`);
    /// the loop then returns because the fresh `mem` is empty. Every wait re-checks its predicate
    /// AND `bg_error`/`shutting_down`, so a latched background error is returned rather than waited
    /// on forever, and shutdown never hangs a writer.
    ///
    /// In `Inline`/`Manual` mode there is NO background thread, so waiting on `bg_cv` for it would
    /// hang forever. Instead:
    ///   * imm-pending: flush `imm` to L0 INLINE (under the driver lease), on this thread.
    ///   * stop-trigger (Inline only): drive automatic compactions INLINE until L0 is back under
    ///     the stop trigger.
    ///   * Manual mode DISABLES the slowdown/stop throttles entirely (L0 grows unbounded); it still
    ///     flushes `imm` inline on rotation, because otherwise a full memtable could never drain.
    ///
    /// The 1ms slowdown sleep is kept (Inline), still with the core lock released.
    fn make_room_for_write<'a>(
        &'a self,
        mut core: MutexGuard<'a, DbCore>,
        force: bool,
    ) -> (MutexGuard<'a, DbCore>, Result<()>) {
        let bg = self.opt.compaction_mode == CompactionMode::Background;
        // Manual mode never applies L0 write throttling: no slowdown sleep, no stop stall.
        let throttle = self.opt.compaction_mode != CompactionMode::Manual;
        let mut force = force;
        // Do not delay a single write more than once per call.
        let mut allow_delay = !force;

        loop {
            // Fail fast on a latched background error, and never wait through shutdown.
            if let Err(e) = core.check_usable() {
                return (core, Err(e));
            }

            if throttle && allow_delay && self.num_level_0_files() >= L0_SLOWDOWN_WRITES_TRIGGER {
                // We are getting close to hitting a hard limit on the number of L0 files. Rather
                // than delaying a single write by a long time when we hit the hard limit, start
                // delaying each individual write by 1ms to let compaction catch up. Release the core
                // lock around the sleep.
                drop(core);
                self.opt.env.sleep_for(Duration::from_millis(1));
                core = self.core.lock();
                allow_delay = false;
                continue;
            }

            if !force && core.mem.approx_mem_usage() <= self.opt.write_buffer_size
                || core.mem.len() == 0
            {
                // There is room in the current memtable (or it is empty). An empty memtable is never
                // rotated even under `force`, so a forced compaction with nothing buffered is a
                // no-op (preserves file-number allocation order).
                return (core, Ok(()));
            }

            if core.imm.is_some() {
                if bg {
                    // A previous memtable is still being flushed by the background thread. Wait.
                    log!(self.opt.log, "Current memtable full; waiting for flush...");
                    self.maybe_schedule_compaction(&mut core);
                    self.bg_cv.wait(&mut core);
                    continue;
                }
                // Inline/Manual: no thread -- flush the frozen memtable to L0 on this thread, under
                // the driver lease so we never race another inline driver.
                log!(self.opt.log, "Current memtable full; flushing inline...");
                core = self.with_driver_lease(core, |core| {
                    if core.imm.is_some() && core.bg_error.is_none() && !core.shutting_down {
                        self.bg_compact_memtable(core)
                    } else {
                        core
                    }
                });
                continue;
            }

            if throttle && self.num_level_0_files() >= L0_STOP_WRITES_TRIGGER {
                if bg {
                    // Too many L0 files; wait for the background thread to compact some away.
                    log!(self.opt.log, "Too many L0 files; waiting...");
                    self.maybe_schedule_compaction(&mut core);
                    self.bg_cv.wait(&mut core);
                    continue;
                }
                // Inline: drive automatic compactions on this thread until L0 drops back under the
                // stop trigger (bounded). Reuses the same per-round driver the bg thread uses.
                log!(self.opt.log, "Too many L0 files; compacting inline...");
                core = self.with_driver_lease(core, |mut core| {
                    let mut rounds: u32 = 0;
                    while core.bg_error.is_none()
                        && !core.shutting_down
                        && self.num_level_0_files() >= L0_STOP_WRITES_TRIGGER
                        && self.vset.read().needs_compaction()
                    {
                        core = self.background_compaction(core);
                        rounds += 1;
                        if rounds >= MAX_INLINE_COMPACTION_ROUNDS {
                            break;
                        }
                    }
                    core
                });
                continue;
            }

            // Switch to a new memtable and schedule a background compaction of the old one.
            let log_num = match self.vset.write().new_file_number() {
                Ok(n) => n,
                Err(e) => return (core, Err(e)),
            };
            let log_file = self
                .opt
                .env
                .open_writable_file(Path::new(&log_file_name(&self.path, log_num)));

            match log_file {
                Ok(log) => {
                    *self.log.lock() =
                        LogState::active(log_num, LogWriter::new(BufWriter::new(log)));

                    let imm = mem::replace(&mut core.mem, MemTable::new(self.opt.cmp.clone()));
                    core.imm = Some(imm);
                    force = false;
                    if self.opt.compaction_mode == CompactionMode::Inline {
                        // Inline: after rotating, flush `imm` AND run any needed automatic
                        // level/seek compaction INLINE (under the driver lease), so ordinary
                        // compaction debt (score-based deeper-level and seek-triggered compactions
                        // -- `vset.needs_compaction()`) is consumed on the write path, not only
                        // when L0 reaches the stop trigger. Manual mode deliberately skips
                        // automatic level compaction (it only flushes `imm`, via the imm-pending
                        // branch on the next iteration); Background schedules the thread.
                        core = self.drive_compactions_to_quiescence(core);
                    } else {
                        self.maybe_schedule_compaction(&mut core);
                    }
                    // Loop again: the fresh memtable is empty, so the next iteration returns Ok. In
                    // Background mode the flush of `imm` happens on the background thread; in Manual
                    // mode the imm-pending branch flushes `imm` inline next iteration.
                }
                Err(e) => {
                    self.vset.write().reuse_file_number(log_num);
                    return (core, Err(e));
                }
            }
        }
    }

    // -- Background compaction scheduling & the background thread -- //

    /// `maybe_schedule_compaction` wakes the background compaction thread if there is work to do
    /// and none is already in flight. Must be called with the core lock held.
    fn maybe_schedule_compaction(&self, core: &mut DbCore) {
        match self.opt.compaction_mode {
            CompactionMode::Background => {}
            // No thread to wake: inline drivers run compaction directly instead.
            CompactionMode::Inline | CompactionMode::Manual => return,
        }
        if core.bg_scheduled || core.shutting_down || core.bg_error.is_some() {
            return;
        }
        let needs =
            core.imm.is_some() || core.manual_pending() || self.vset.read().needs_compaction();
        if !needs {
            return;
        }
        core.bg_scheduled = true;
        self.bg_cv.notify_all();
    }

    /// `with_driver_lease` runs `drive` holding the single inline-compaction-driver lease
    /// (Inline/Manual mode), then releases it and wakes any waiting driver. The `inline_lease` flag
    /// serializes every inline driver against every other. If another driver already holds the
    /// lease, this waits on `bg_cv` (releasing `core`) until it is released. The lease is held for
    /// the entire drive -- including
    /// the windows where `drive` releases `core` for file I/O -- so no two drivers ever install
    /// version edits concurrently.
    ///
    /// If `drive` panics, the panic is latched as a background error and the lease released before
    /// the panic resumes: other drivers would otherwise wait for the lease forever, and nothing may
    /// compact on top of whatever the panicking round left half done. The lease is scoped by a
    /// closure rather than a `Drop` guard because releasing it takes the core lock: `drive` owns
    /// the core guard, so once it has unwound the lock is known to be free, whereas a guard
    /// dropped mid-unwind cannot tell whether its thread still holds it.
    fn with_driver_lease<'a>(
        &'a self,
        mut core: MutexGuard<'a, DbCore>,
        drive: impl FnOnce(MutexGuard<'a, DbCore>) -> MutexGuard<'a, DbCore>,
    ) -> MutexGuard<'a, DbCore> {
        debug_assert_ne!(self.opt.compaction_mode, CompactionMode::Background);
        while core.inline_lease && !core.shutting_down {
            self.bg_cv.wait(&mut core);
        }
        core.inline_lease = true;
        let mut core = match panic::catch_unwind(AssertUnwindSafe(|| drive(core))) {
            Ok(core) => core,
            Err(payload) => {
                let mut core = self.core.lock();
                self.record_background_error(
                    &mut core,
                    panic_status("compaction panicked", &*payload),
                );
                core.inline_lease = false;
                drop(core);
                self.bg_cv.notify_all();
                panic::resume_unwind(payload);
            }
        };
        core.inline_lease = false;
        self.bg_cv.notify_all();
        core
    }

    /// `drive_compactions_to_quiescence` runs pending compaction work SYNCHRONOUSLY on the calling
    /// thread until nothing more is needed (Inline/Manual mode). It flushes `imm` if present, then
    /// runs automatic level compactions until `needs_compaction()` is false, reusing the exact same
    /// per-round driver the background thread uses (`background_compaction`, which releases `core`
    /// for file I/O). Holds the driver lease throughout, so it never races another inline driver.
    /// Bounded by `MAX_INLINE_COMPACTION_ROUNDS` as a safety net.
    fn drive_compactions_to_quiescence<'a>(
        &'a self,
        core: MutexGuard<'a, DbCore>,
    ) -> MutexGuard<'a, DbCore> {
        self.with_driver_lease(core, |mut core| {
            let mut rounds: u32 = 0;
            loop {
                if core.bg_error.is_some() || core.shutting_down {
                    break;
                }
                if !self.compaction_pending(&core) {
                    break;
                }
                core = self.background_compaction(core);
                rounds += 1;
                if rounds >= MAX_INLINE_COMPACTION_ROUNDS {
                    log!(
                        self.opt.log,
                        "drive_compactions_to_quiescence hit the round cap ({}); stopping",
                        MAX_INLINE_COMPACTION_ROUNDS
                    );
                    break;
                }
            }
            core
        })
    }

    /// `background_loop` is the entry point of the long-lived background compaction thread. It
    /// waits for scheduled work, performs ONE compaction round (releasing the core lock for all
    /// file I/O), then re-checks for more work (cascading compactions) and signals waiters. It
    /// exits when `shutting_down` is set.
    ///
    /// A panicking round is latched as a background error rather than ending the thread: writers
    /// and `flush`/`compact_range` waiters would otherwise wait forever for a round that never
    /// finishes. With the error latched the DB only serves reads, and the round is not cleaned up:
    /// its output file numbers deliberately stay registered as pending outputs, so
    /// `delete_obsolete_files` keeps away from the half-written tables. A panic inside
    /// `log_and_apply` may also leave the `VersionSet` half updated (`parking_lot` locks do not
    /// poison), so reads after such a panic are best effort.
    fn background_loop(&self) {
        let mut core = self.core.lock();
        loop {
            while !core.shutting_down && !core.bg_scheduled {
                self.bg_cv.wait(&mut core);
            }
            if core.shutting_down {
                return;
            }
            // Do one round with the core lock released across file I/O.
            core = match panic::catch_unwind(AssertUnwindSafe(|| self.background_compaction(core)))
            {
                Ok(core) => core,
                Err(payload) => {
                    let mut core = self.core.lock();
                    let e = panic_status("compaction thread panicked", &*payload);
                    self.record_background_error(&mut core, e);
                    core
                }
            };
            // Clear the scheduled flag, then re-evaluate: a writer may have queued more work while
            // we ran with the lock released, and a finished compaction may have cascaded into
            // another.
            core.bg_scheduled = false;
            self.maybe_schedule_compaction(&mut core);
            // Wake make_room_for_write / compact_range / flush waiters.
            self.bg_cv.notify_all();
        }
    }

    /// `record_background_error` latches the first background compaction failure and wakes everyone
    /// so no writer or waiter hangs. Once latched, `maybe_schedule_compaction` stops scheduling
    /// and every write fails fast with this error, instead of a background compaction failing
    /// silently.
    fn record_background_error(&self, core: &mut DbCore, e: Status) {
        if core.bg_error.is_none() {
            log!(self.opt.log, "Background compaction error latched: {}", e);
            core.bg_error = Some(e);
            self.bg_cv.notify_all();
            self.write_cv.notify_all();
        }
    }

    /// `background_compaction` performs ONE unit of background work: flush the immutable memtable
    /// if present (highest priority), else service a pending manual range compaction, else pick and
    /// run an automatic compaction. Takes and returns the core guard; releases it internally for
    /// I/O.
    fn background_compaction<'a>(
        &'a self,
        mut core: MutexGuard<'a, DbCore>,
    ) -> MutexGuard<'a, DbCore> {
        if core.bg_error.is_some() {
            return core;
        }
        // Highest priority: flush a frozen memtable to L0 so writers stop stalling.
        if core.imm.is_some() {
            return self.bg_compact_memtable(core);
        }
        // A compaction paused by `compact_step` must finish before anything else is picked.
        if let Some(parked) = core.parked.take() {
            return self.run_stepped_compaction(core, parked, None);
        }
        // Manual (compact_range) has priority over automatic size/seek compactions.
        if core.manual_pending() {
            return self.bg_manual_compaction(core);
        }
        // Automatic compaction.
        if !self.vset.read().needs_compaction() {
            return core;
        }
        let c = self.vset.write().pick_compaction();
        match c {
            Some(c) => self.run_compaction_bg(core, c),
            None => core,
        }
    }

    /// `bg_manual_compaction` runs the next piece of the pending manual range compaction, advancing
    /// its progress.
    fn bg_manual_compaction<'a>(
        &'a self,
        mut core: MutexGuard<'a, DbCore>,
    ) -> MutexGuard<'a, DbCore> {
        // Find the next compaction piece, advancing past levels with nothing left to compact.
        let (id, compaction) = loop {
            let m = core.manual.as_mut().expect("no manual compaction pending");
            let Some((level, begin)) = m.next_piece() else {
                self.bg_cv.notify_all();
                return core;
            };
            let c = self
                .vset
                .write()
                .compact_range(level, begin, m.end.as_deref());
            match c {
                Some(c) => break (m.id, c),
                None => m.finish_level(),
            }
        };
        // The next piece starts at this piece's largest key (that of its last L0-side input file).
        let last_input = compaction.inputs().level.last().unwrap();
        let new_begin = last_input.largest.clone();

        core = self.run_compaction_bg(core, compaction);

        let has_err = core.bg_error.is_some();
        // The core lock was released for the run; only advance the request this piece belongs to.
        if let Some(m) = core.manual.as_mut().filter(|m| m.id == id) {
            if has_err {
                m.progress = ManualProgress::Done;
            } else if let ManualProgress::Level { resume, .. } = &mut m.progress {
                *resume = ManualResume::After(new_begin);
            }
        }
        self.bg_cv.notify_all();
        core
    }

    /// `run_compaction_bg` runs a single already-picked compaction on the background thread.
    /// Trivial moves are installed under the core lock (metadata only). A real compaction releases
    /// the core lock for the heavy table-building I/O (`do_compaction_work`), then re-acquires it
    /// to install the results and delete obsolete files. Errors are latched via
    /// `record_background_error`.
    fn run_compaction_bg<'a>(
        &'a self,
        mut core: MutexGuard<'a, DbCore>,
        compaction: Compaction,
    ) -> MutexGuard<'a, DbCore> {
        if compaction.is_trivial_move() {
            if let Err(e) = self.apply_trivial_move(compaction) {
                self.record_background_error(&mut core, e);
            }
            return core;
        }
        let smallest = if core.snaps.empty() {
            self.vset.read().last_sequence()
        } else {
            core.snaps.oldest()
        };
        let level = compaction.output_level();
        let mut state = CompactionState::new(compaction, smallest);

        // Release the core lock for the heavy compaction I/O. Writers and readers run meanwhile.
        drop(core);
        let work = self.do_compaction_work(&mut state);
        let core = self.core.lock();
        self.complete_compaction(core, state, level, work)
    }

    /// `complete_compaction` installs the results of a finished compaction (or cleans up after a
    /// failed one) and deletes the files it made obsolete. Runs with the core lock held.
    fn complete_compaction<'a>(
        &'a self,
        mut core: MutexGuard<'a, DbCore>,
        mut state: CompactionState,
        output_level: Level,
        work: Result<CompactionStats>,
    ) -> MutexGuard<'a, DbCore> {
        let allocated = state.allocated.clone();
        match work {
            Ok(work_stats) => {
                // Charged to the level written, as LevelDB does.
                Self::add_stats(&mut core, output_level, work_stats);
                if let Err(e) = self.install_compaction_results(state) {
                    self.clear_pending_outputs(&allocated);
                    self.record_background_error(&mut core, e);
                } else {
                    log!(
                        self.opt.log,
                        "Compaction finished: {}",
                        self.vset.read().current_summary()
                    );
                    // Outputs are now referenced by the installed version; clear their in-flight
                    // markers before delete_obsolete_files so live_files reflects the real state.
                    self.clear_pending_outputs(&allocated);
                    if let Err(e) = self.delete_obsolete_files(&core) {
                        log!(self.opt.log, "Error deleting obsolete files: {}", e);
                    }
                }
            }
            Err(e) => {
                state.cleanup(self.opt.env.as_ref(), &self.path);
                self.clear_pending_outputs(&allocated);
                log!(self.opt.log, "Compaction work failed: {}", e);
                self.record_background_error(&mut core, e);
            }
        }
        core
    }

    /// `bg_compact_memtable` flushes the immutable memtable to an L0 table on the background
    /// thread, releasing the core lock for the file I/O. Crucially, `imm` stays installed in
    /// `core.imm` until the L0 table's version edit is durable: the frozen imm skiplist is read
    /// lock-free via a cheap handle clone, so a concurrent reader always sees either the imm or the
    /// new L0 file, never a gap. The old WAL is only removed by the subsequent
    /// `delete_obsolete_files`, by which point the front writer is appending only to the NEW log.
    fn bg_compact_memtable<'a>(&'a self, core: MutexGuard<'a, DbCore>) -> MutexGuard<'a, DbCore> {
        debug_assert!(core.imm.is_some());
        // Clone the frozen imm handle (shares storage) WITHOUT removing it from core.imm.
        let imm = core.imm.clone().unwrap();
        let base = self.vset.read().current();

        // Release the core lock for the L0 table build (file I/O).
        drop(core);
        let mut ve = VersionEdit::new();
        let write_result = self.write_l0_table(&imm, &mut ve, Some(&base));

        let mut core = self.core.lock();
        match write_result {
            Ok(Some((level, stats, num))) => {
                Self::add_stats(&mut core, level, stats);
                let logn = self.log.lock().num;
                ve.set_log_num(logn);
                if let Err(e) = self.vset.write().log_and_apply(ve) {
                    self.clear_pending_outputs(&[num]);
                    self.record_background_error(&mut core, e);
                    return core;
                }
                // The L0 table is now referenced by the installed version; clear its in-flight
                // marker before delete_obsolete_files.
                self.clear_pending_outputs(&[num]);
                // Now that the L0 table is durably installed, drop the imm.
                core.imm = None;
                if let Err(e) = self.delete_obsolete_files(&core) {
                    log!(self.opt.log, "Error deleting obsolete files: {}", e);
                }
            }
            Ok(None) => {
                // Empty imm (nothing was buffered). Just clear it.
                core.imm = None;
            }
            Err(e) => {
                self.record_background_error(&mut core, e);
            }
        }
        core
    }

    /// `apply_trivial_move` installs a trivial-move compaction (a single file promoted one level
    /// down with no rewrite). Metadata only -- no table I/O -- so it runs under the core lock.
    fn apply_trivial_move(&self, mut compaction: Compaction) -> Result<()> {
        assert_eq!(1, compaction.inputs().level.len());
        let f = compaction.inputs().level[0].to_new_file();
        let num = f.num;
        let size = f.size;
        let level = compaction.level();
        let output_level = compaction.output_level();

        compaction.edit().delete_file(level, num);
        compaction.edit().add_file(output_level, f);

        // Bind the result to a local so the vset write guard (a temporary) is released BEFORE the
        // `current_summary()` read below -- otherwise the write lock would still be held across the
        // match arms and the read would deadlock on the same RwLock.
        let r = self.vset.write().log_and_apply(compaction.into_edit());
        if let Err(e) = r {
            log!(self.opt.log, "trivial move failed: {}", e);
            return Err(e);
        }
        log!(
            self.opt.log,
            "Moved num={} bytes={} from L{} to L{}",
            num,
            size,
            level,
            output_level
        );
        log!(
            self.opt.log,
            "Summary: {}",
            self.vset.read().current_summary()
        );
        Ok(())
    }

    /// See [`DB::compact_range`].
    ///
    /// The memtable is rotated via the writer-queue barrier, then a manual-compaction request is
    /// serviced -- flushing the frozen memtable to L0 first, then compacting the requested range
    /// piece by piece. In `Background` mode the request is handed to the background thread and this
    /// call BLOCKS on `bg_cv` until it reports done. In `Inline`/`Manual` mode the same request is
    /// driven INLINE on the calling thread (under the driver lease), reusing the same
    /// `background_compaction` per-round code the thread uses. Either way file numbers are
    /// allocated in the same order.
    pub(crate) fn compact_range(&self, from: Option<&[u8]>, to: Option<&[u8]>) -> Result<()> {
        // The deepest level overlapping the range is the compaction target; it is not itself
        // pushed further down.
        let mut last_level = Level::ZERO;
        {
            let v = self.vset.read().current();
            let v = v.read();
            for (above, l) in Level::all().zip(Level::all().skip(1)) {
                if v.overlap_in_level(
                    l,
                    from.map(UserKey::from_bytes),
                    to.map(UserKey::from_bytes),
                ) {
                    last_level = above;
                }
            }
        }

        // Rotate the memtable through the writer queue: a group leader inserts into `mem` with the
        // core lock RELEASED, so rotating `mem` out from under it here would lose acknowledged
        // writes. Taking a turn as the front writer is what makes the forced rotation safe. The
        // resulting `imm` is flushed to L0 before the range pieces, so file numbers are allocated
        // in a consistent order.
        self.force_memtable_compaction()?;

        let ifrom = from.map(|k| InternalKeyBuf::new(k, SequenceNumber::MAX, ValueType::TypeValue));
        let iend =
            to.map(|k| InternalKeyBuf::new(k, SequenceNumber::ZERO, ValueType::TypeDeletion));

        if self.opt.compaction_mode != CompactionMode::Background {
            // Inline/Manual: drive the manual compaction on this thread. Take the driver lease
            // BEFORE installing the manual request so the single slot is ours exclusively, then run
            // background_compaction rounds until it flushes any `imm` and reports the manual done.
            let mut result = Ok(());
            let core = self.core.lock();
            let _core = self.with_driver_lease(core, |mut core| {
                let id = core.next_manual_id;
                core.next_manual_id = core.next_manual_id.wrapping_add(1);
                core.manual = Some(ManualCompaction::new(
                    id,
                    Level::ZERO,
                    last_level,
                    ifrom,
                    iend,
                ));
                let mut rounds: u32 = 0;
                result = loop {
                    if let Err(e) = core.check_usable() {
                        break Err(e);
                    }
                    if !core.manual_pending() && core.imm.is_none() {
                        break Ok(());
                    }
                    core = self.background_compaction(core);
                    rounds += 1;
                    if rounds >= MAX_INLINE_COMPACTION_ROUNDS {
                        break Ok(());
                    }
                };
                core.manual = None;
                core
            });
            return result;
        }

        let mut core = self.core.lock();
        // The single `core.manual` slot must be shared by concurrent callers. Mirror the
        // original: WAIT until the slot is free (idle) before installing our own request,
        // and only ever clear the slot when it still holds OUR request (request-identity check via
        // `id`). Blindly clobbering or clearing would let a second caller either overwrite the
        // first's in-flight request or return Ok() while its own range was never compacted.
        let my_id = core.next_manual_id;
        core.next_manual_id = core.next_manual_id.wrapping_add(1);

        let result = loop {
            if let Err(e) = core.check_usable() {
                break Err(e);
            }
            match core.manual.as_ref() {
                // Our request is installed and the background thread reported it done.
                Some(m) if m.id == my_id => {
                    if m.is_done() {
                        break Ok(());
                    }
                    // Ours is still running; wait for the background thread to make progress.
                    self.bg_cv.wait(&mut core);
                }
                // The slot is idle: install our request and kick the background thread.
                None => {
                    core.manual = Some(ManualCompaction::new(
                        my_id,
                        Level::ZERO,
                        last_level,
                        ifrom.clone(),
                        iend.clone(),
                    ));
                    self.maybe_schedule_compaction(&mut core);
                }
                // Another caller's request occupies the slot; wait for it to free.
                Some(_) => {
                    self.bg_cv.wait(&mut core);
                }
            }
        };

        // Clear the slot only if it still holds OUR request, then wake the next waiting caller so
        // it can install its own. If we aborted on bg_error/shutdown before ever installing (or the
        // slot now belongs to someone else), leave it untouched for its owner to clear.
        if core.manual.as_ref().is_some_and(|m| m.id == my_id) {
            core.manual = None;
            self.bg_cv.notify_all();
        }
        result
    }

    /// See [`DB::maybe_compact`].
    pub(crate) fn maybe_compact(&self) -> Result<()> {
        if self.opt.compaction_mode != CompactionMode::Background {
            let core = self.core.lock();
            let core = self.drive_compactions_to_quiescence(core);
            return core.check_usable();
        }

        // Background: schedule and wait for the background thread to reach quiescence. We never
        // install inline here -- the single-driver invariant forbids running compaction concurrently
        // with the background thread.
        let mut core = self.core.lock();
        loop {
            core.check_usable()?;
            let busy = core.bg_scheduled
                || core.imm.is_some()
                || core.manual_pending()
                || self.vset.read().needs_compaction();
            if !busy {
                return Ok(());
            }
            // Make sure the background thread is actually working on the outstanding backlog, then
            // wait for it to signal progress.
            self.maybe_schedule_compaction(&mut core);
            self.bg_cv.wait(&mut core);
        }
    }

    /// See [`DB::compact_step`]. A paused compaction is finished by every other driver
    /// (`maybe_compact`, `compact_range`, the write path) before it picks new work. The core lock
    /// is released across all file I/O, as on the background thread.
    pub(crate) fn compact_step(&self, budget: Duration) -> Result<bool> {
        let mut core = self.core.lock();
        if self.opt.compaction_mode == CompactionMode::Background {
            core.check_usable()?;
            self.maybe_schedule_compaction(&mut core);
            return Ok(self.compaction_pending(&core) || core.bg_scheduled);
        }

        let deadline = Instant::now() + budget;
        let mut more = false;
        core = self.with_driver_lease(core, |mut core| {
            while core.bg_error.is_none() && !core.shutting_down {
                if let Some(parked) = core.parked.take() {
                    core = self.run_stepped_compaction(core, parked, Some(deadline));
                } else if core.imm.is_some() || core.manual_pending() {
                    core = self.background_compaction(core);
                } else if self.vset.read().needs_compaction() {
                    let Some(c) = self.vset.write().pick_compaction() else {
                        break;
                    };
                    core = self.start_stepped_compaction(core, c, deadline);
                } else {
                    break;
                }
                if Instant::now() >= deadline {
                    break;
                }
            }
            more = self.compaction_pending(&core);
            core
        });

        core.check_usable()?;
        Ok(more)
    }

    /// `compaction_pending` reports whether a memtable flush, a manual range or an automatic level
    /// compaction is outstanding.
    fn compaction_pending(&self, core: &DbCore) -> bool {
        core.imm.is_some()
            || core.manual_pending()
            || core.parked.is_some()
            || self.vset.read().needs_compaction()
    }

    /// `start_stepped_compaction` begins an automatic compaction for `compact_step`, running it
    /// until `deadline`. Trivial moves are metadata-only and complete immediately.
    fn start_stepped_compaction<'a>(
        &'a self,
        mut core: MutexGuard<'a, DbCore>,
        compaction: Compaction,
        deadline: Instant,
    ) -> MutexGuard<'a, DbCore> {
        if compaction.is_trivial_move() {
            if let Err(e) = self.apply_trivial_move(compaction) {
                self.record_background_error(&mut core, e);
            }
            return core;
        }
        let smallest = if core.snaps.empty() {
            self.vset.read().last_sequence()
        } else {
            core.snaps.oldest()
        };
        let level = compaction.output_level();
        let state = CompactionState::new(compaction, smallest);

        drop(core);
        let cursor = self.start_compaction_work(&state);
        let core = self.core.lock();
        match cursor {
            Ok(cursor) => self.run_stepped_compaction(
                core,
                Box::new(SteppedCompaction { state, cursor }),
                Some(deadline),
            ),
            Err(e) => self.complete_compaction(core, state, level, Err(e)),
        }
    }

    /// `run_stepped_compaction` continues a paused compaction until `deadline` (or to the end when
    /// there is none) with the core lock released, then either parks it again or installs it.
    fn run_stepped_compaction<'a>(
        &'a self,
        core: MutexGuard<'a, DbCore>,
        mut stepped: Box<SteppedCompaction>,
        deadline: Option<Instant>,
    ) -> MutexGuard<'a, DbCore> {
        let level = stepped.state.compaction.output_level();
        drop(core);
        let work = match self.continue_compaction_work(
            &mut stepped.state,
            &mut stepped.cursor,
            deadline,
        ) {
            Ok(false) => {
                debug_assert_ne!(self.opt.compaction_mode, CompactionMode::Background);
                let mut core = self.core.lock();
                core.parked = Some(stepped);
                return core;
            }
            Ok(true) => self.finish_compaction_work(&mut stepped.state, &stepped.cursor),
            Err(e) => Err(e),
        };
        let core = self.core.lock();
        self.complete_compaction(core, stepped.state, level, work)
    }

    /// `write_l0_table` writes the given memtable to a table file. It does NOT touch the core lock
    /// (only vset/cache, which are independently synchronized), so it is safe to call from the
    /// background thread with the core lock released. Returns the chosen output level and its write
    /// stats, or None if the memtable was empty (no table produced).
    ///
    /// `base` is passed unlocked because this takes the `VersionSet` lock; it is locked only to
    /// pick the output level.
    fn write_l0_table(
        &self,
        memt: &MemTable,
        ve: &mut VersionEdit,
        base: Option<&Shared<Version>>,
    ) -> Result<Option<(Level, CompactionStats, FileNum)>> {
        let start_ts = self.opt.env.micros();
        let num = {
            let mut vset = self.vset.write();
            let num = vset.new_file_number()?;
            // Protect the L0 table while it is being written from a concurrent
            // delete_obsolete_files.
            vset.add_pending_output(num);
            num
        };
        log!(self.opt.log, "Start write of L0 table {:06}", num);
        let fmd = match build_table(&self.path, &self.opt, memt.iter(), num) {
            Ok(fmd) => fmd,
            Err(e) => {
                self.clear_pending_outputs(&[num]);
                return Err(e);
            }
        };
        log!(
            self.opt.log,
            "L0 table {:06} has {} bytes",
            num,
            fmd.as_ref().map_or(0, |f| f.size)
        );

        let Some(fmd) = fmd else {
            // Wrote empty table.
            self.clear_pending_outputs(&[num]);
            self.vset.write().reuse_file_number(num);
            return Ok(None);
        };

        let cache_result = self.cache.get_table(num);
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
            self.clear_pending_outputs(&[num]);
            return Err(e);
        }

        let stats = CompactionStats {
            micros: self.opt.env.micros().saturating_sub(start_ts),
            written: fmd.size,
            ..Default::default()
        };

        let level = base.map_or(Level::ZERO, |b| {
            b.read()
                .pick_memtable_output_level(fmd.smallest.user_key(), fmd.largest.user_key())
        });

        ve.add_file(level, fmd);

        // NOTE: `num` remains a pending output; the caller clears it (clear_pending_outputs) only
        // after log_and_apply installs it into a version, so it is never deletable in the gap.
        Ok(Some((level, stats, num)))
    }

    /// `do_compaction_work` performs the heavy merge of a compaction's input files into new output
    /// tables. It does NOT hold the core lock while iterating (only vset/cache/table I/O), but
    /// periodically re-acquires it to (a) abort promptly on shutdown and (b) flush a newly-frozen
    /// memtable so writers don't stall during a long compaction. Returns the compaction's stats;
    /// the caller adds them to `cstats` under the core lock.
    fn do_compaction_work(&self, cs: &mut CompactionState) -> Result<CompactionStats> {
        let mut cursor = self.start_compaction_work(cs)?;
        self.continue_compaction_work(cs, &mut cursor, None)?;
        self.finish_compaction_work(cs, &cursor)
    }

    /// `start_compaction_work` opens the merged input iterator of a compaction.
    fn start_compaction_work(&self, cs: &CompactionState) -> Result<MergeCursor> {
        {
            let current = self.vset.read().current();
            assert!(current.read().num_level_files(cs.compaction.level()) > 0);
            assert!(cs.open.is_none());
        }
        let start_ts = self.opt.env.micros();
        log!(
            self.opt.log,
            "Compacting {} files at L{} and {} files at L{}",
            cs.compaction.inputs().level.len(),
            cs.compaction.level(),
            cs.compaction.inputs().next.len(),
            cs.compaction.output_level()
        );

        let mut input = make_input_iterator(&cs.compaction, &self.cache, &self.opt)?;
        input.seek_to_first();

        Ok(MergeCursor {
            input,
            last_seq_for_key: SequenceNumber::MAX,
            have_ukey: false,
            current_ukey: vec![],
            start_ts,
        })
    }

    /// `continue_compaction_work` runs the merge loop from `cursor`. It returns `true` once the
    /// input is exhausted, or `false` when `deadline` passed first; the cursor then holds where to
    /// resume. It always merges a few entries before checking the deadline, so every call makes
    /// progress. An input that stops at a read error fails the compaction, so that it installs
    /// nothing and keeps its input files.
    fn continue_compaction_work(
        &self,
        cs: &mut CompactionState,
        cursor: &mut MergeCursor,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        let MergeCursor {
            input,
            last_seq_for_key,
            have_ukey,
            current_ukey,
            ..
        } = cursor;
        let mut merged: u32 = 0;

        // Periodic background bookkeeping counter, checked every 1024 iterations of the merge loop
        // to re-check shutdown and flush a newly-frozen memtable.
        let mut since_check: u32 = 0;

        while input.valid() {
            if let Some(deadline) = deadline {
                merged += 1;
                if merged.is_multiple_of(64) && Instant::now() >= deadline {
                    return Ok(false);
                }
            }
            since_check += 1;
            if since_check >= 1024 {
                since_check = 0;
                self.compaction_check_in()?;
            }
            let (key, val) = input
                .current_entry()
                .expect("Iterator should be valid here");
            let key = InternalKey::from_bytes(key);

            if cs.output_cursor.should_stop_before(&cs.compaction, key) && cs.open.is_some() {
                self.finish_compaction_output(cs)?;
            }
            let drop = match key.parse() {
                Err(e) => {
                    // The entries after an unparseable one start a new user key.
                    *last_seq_for_key = SequenceNumber::MAX;
                    *have_ukey = false;
                    current_ukey.clear();
                    // A key too short for a tag cannot bound an output table (the MANIFEST rejects
                    // it, and a filter policy cannot hash it), so it is dropped. A key with an
                    // unknown type byte is kept, as in LevelDB: it is not data to throw away, and
                    // reads report it as corruption.
                    let short = key.tag().is_none();
                    log!(
                        self.opt.log,
                        "Compaction {} corrupt key {:?}: {}",
                        if short { "drops" } else { "keeps" },
                        key,
                        e
                    );
                    short
                }
                Ok(ParsedInternalKey {
                    user_key: ukey,
                    seq,
                    value_type,
                }) => {
                    if !*have_ukey
                        || self.opt.cmp.cmp(ukey.as_bytes(), current_ukey) != Ordering::Equal
                    {
                        // First occurrence of this key.
                        current_ukey.clear();
                        current_ukey.extend_from_slice(ukey.as_bytes());
                        *have_ukey = true;
                        *last_seq_for_key = SequenceNumber::MAX;
                    }
                    // A newer entry for this user key is visible to every live snapshot, so this
                    // one is hidden. Otherwise, if the entry is a deletion, no older version is
                    // observable by any snapshot, and this is the base level for the key, the
                    // deletion marker itself can be dropped.
                    let drop = *last_seq_for_key <= cs.smallest_seq
                        || (value_type == ValueType::TypeDeletion
                            && seq <= cs.smallest_seq
                            && cs.output_cursor.is_base_level_for(&cs.compaction, ukey));
                    *last_seq_for_key = seq;
                    drop
                }
            };
            if drop {
                input.advance();
                continue;
            }

            if cs.open.is_none() {
                let fnum = {
                    let mut vset = self.vset.write();
                    let fnum = vset.new_file_number()?;
                    // Protect this output file from delete_obsolete_files while it is being written
                    // (e.g. by a mid-compaction memtable flush on this same thread).
                    vset.add_pending_output(fnum);
                    fnum
                };
                // Record the number BEFORE opening the file: the caller clears the pending markers
                // of `cs.allocated`, so if `open_writable_file` fails the number must already be
                // there or its pending marker would leak forever.
                cs.allocated.push(fnum);
                let fname = table_file_name(&self.path, fnum);
                let f = self.opt.env.open_writable_file(Path::new(&fname))?;
                cs.open = Some(OpenOutput {
                    meta: NewFile {
                        num: fnum,
                        size: 0,
                        smallest: key.to_owned(),
                        largest: key.to_owned(),
                    },
                    builder: TableBuilder::new(Options::clone(&self.opt), BufWriter::new(f)),
                });
            }
            let out = cs.open.as_mut().expect("an output table is open");
            out.meta.largest.assign(key);
            out.builder.add(key.as_bytes(), val)?;
            // NOTE: Adjust max file size based on level.
            if out.builder.size_estimate() > self.opt.max_file_size {
                self.finish_compaction_output(cs)?;
            }

            input.advance();
        }
        input.status()?;
        Ok(true)
    }

    /// `compaction_check_in` is the merge loop's periodic visit to the core lock. It aborts the
    /// compaction once the database is shutting down, so `Drop`'s join doesn't wait behind a long
    /// one, and otherwise flushes a memtable a writer froze meanwhile, so writers don't stall
    /// behind this compaction.
    fn compaction_check_in(&self) -> Result<()> {
        let mut core = self.core.lock();
        if core.shutting_down {
            return err(
                StatusCode::IOError,
                "compaction aborted: database is shutting down",
            );
        }
        if core.imm.is_some() {
            core = self.bg_compact_memtable(core);
            // Wake make_room_for_write waiters that were stalled on the imm flush.
            self.bg_cv.notify_all();
        }
        drop(core);
        Ok(())
    }

    /// `finish_compaction_work` closes the last output table of a fully merged compaction.
    fn finish_compaction_work(
        &self,
        cs: &mut CompactionState,
        cursor: &MergeCursor,
    ) -> Result<CompactionStats> {
        if cs.open.is_some() {
            self.finish_compaction_output(cs)?;
        }

        let mut stats = CompactionStats {
            micros: self.opt.env.micros().saturating_sub(cursor.start_ts),
            ..Default::default()
        };
        let inputs = cs.compaction.inputs();
        for f in inputs.level.iter().chain(&inputs.next) {
            stats.read += f.size;
        }
        stats.written = cs.output_bytes();
        Ok(stats)
    }

    fn finish_compaction_output(&self, cs: &mut CompactionState) -> Result<()> {
        let OpenOutput { mut meta, builder } = cs.open.take().expect("an output table is open");
        let output_num = meta.num;

        let entries = builder.entries();
        let bytes = builder.finish_and_sync()?;
        meta.size = bytes;
        cs.finished.push(meta);

        if entries > 0 {
            // Verify that the new table can be opened.
            let r = self.cache.get_table(output_num);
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
            cs.compaction.inputs().level.len(),
            cs.compaction.level(),
            cs.compaction.inputs().next.len(),
            cs.compaction.output_level(),
            cs.output_bytes()
        );
        debug_assert!(cs.open.is_none());
        cs.compaction.add_input_deletions();
        let level = cs.compaction.output_level();
        for output in cs.finished.drain(..) {
            cs.compaction.edit().add_file(level, output);
        }
        self.vset.write().log_and_apply(cs.compaction.into_edit())
    }
}

impl Drop for DB {
    fn drop(&mut self) {
        // Signal the background compaction thread to stop, wake it (and any waiter), and join it.
        // The background loop re-checks `shutting_down` after every wait AND periodically inside a
        // long compaction (continue_compaction_work's periodic check), so the join never waits
        // behind a huge compaction.
        {
            let mut core = self.inner.core.lock();
            core.shutting_down = true;
        }
        self.inner.bg_cv.notify_all();
        self.inner.write_cv.notify_all();
        if let Some(handle) = self.bg_thread.get_mut().take() {
            let _ = handle.join();
        }
        // Flush the WAL buffer for durability (but do NOT force a memtable compaction: the
        // background thread is gone). Then release the lock. After `close` the lock is already
        // released and another handle may own the files, so leave them alone.
        if self.inner.core.lock().file_lock.is_some() {
            self.inner.flush_wal().ok();
        }
        let _ = self.inner.release_lock();
    }
}

/// Where a compaction's merge loop stopped, so it can be resumed later.
struct MergeCursor {
    input: Box<dyn LdbIterator + Send>,
    last_seq_for_key: SequenceNumber,
    have_ukey: bool,
    current_ukey: Vec<u8>,
    start_ts: u64,
}

/// A compaction `compact_step` runs a slice at a time. The input files stay alive through the
/// compaction's input version until its results are installed.
struct SteppedCompaction {
    state: CompactionState,
    cursor: MergeCursor,
}

struct CompactionState {
    compaction: Compaction,
    output_cursor: OutputCursor,
    smallest_seq: SequenceNumber,
    /// Every output file number allocated so far, each registered as a pending output: the
    /// finished outputs, the open one, and one whose file failed to open.
    allocated: Vec<FileNum>,
    finished: Vec<NewFile>,
    open: Option<OpenOutput>,
}

/// The output table a compaction is writing.
struct OpenOutput {
    /// Its number and key range so far; the size is filled in when it is finished.
    meta: NewFile,
    builder: TableBuilder<BufWriter<Box<dyn WritableFile + Send + Sync>>>,
}

impl CompactionState {
    fn new(c: Compaction, smallest: SequenceNumber) -> CompactionState {
        CompactionState {
            compaction: c,
            output_cursor: OutputCursor::default(),
            smallest_seq: smallest,
            allocated: vec![],
            finished: vec![],
            open: None,
        }
    }

    /// `output_bytes` is the total size of the finished output tables.
    fn output_bytes(&self) -> usize {
        self.finished.iter().map(|f| f.size).sum()
    }

    /// cleanup cleans up after an aborted compaction.
    fn cleanup<P: AsRef<Path>>(&mut self, env: &dyn Env, name: P) {
        // Close the unfinished output before deleting it.
        self.open = None;
        for &num in &self.allocated {
            let name = table_file_name(name.as_ref(), num);
            let _ = env.delete(&name);
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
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

/// `build_table` writes the entries of `from` to table file `num`. An empty `from` leaves no file
/// behind and returns `None`.
pub fn build_table<I: LdbIterator, P: AsRef<Path>>(
    dbname: P,
    opt: &Options,
    mut from: I,
    num: FileNum,
) -> Result<Option<NewFile>> {
    from.reset();
    let filename = table_file_name(dbname.as_ref(), num);

    let mut kbuf = vec![];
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
            let (key, val) = from.current_entry().expect("Iterator should be valid here");
            if firstkey.is_none() {
                firstkey = Some(key.to_vec());
            }
            kbuf.clear();
            kbuf.extend_from_slice(key);
            builder.add(key, val)?;
        }
        builder.finish_and_sync()?;
        Ok(())
    })();

    if let Err(e) = r {
        let _ = opt.env.delete(Path::new(&filename));
        return Err(e);
    }

    match firstkey {
        None => {
            let _ = opt.env.delete(Path::new(&filename));
            Ok(None)
        }
        Some(key) => Ok(Some(NewFile {
            num,
            size: opt.env.size_of(Path::new(&filename))?,
            smallest: InternalKeyBuf::from_vec(key),
            largest: InternalKeyBuf::from_vec(kbuf),
        })),
    }
}

/// `panic_status` turns a caught panic into the error latched for it: `what` followed by the
/// panic's message (`panic!` payloads are a `&str` or a `String`).
fn panic_status(what: &str, payload: &(dyn Any + Send)) -> Status {
    let msg = if let Some(s) = payload.downcast_ref::<&str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "unknown panic payload"
    };
    Status::new(StatusCode::Unknown, &format!("{what}: {msg}"))
}

fn log_file_name(db: &Path, num: FileNum) -> PathBuf {
    db.join(format!("{num:06}.log"))
}

fn lock_file_name(db: &Path) -> PathBuf {
    db.join("LOCK")
}

/// Destroys the database at the given path, deleting all files that belong to it.
///
/// Acquires the database lock to ensure no other process or instance is using the database, then
/// deletes all recognized database files (log
/// files, table files, descriptor/manifest files, the CURRENT file, temp files, and info log
/// files). The lock file is deleted last, after unlocking. Finally, the directory itself is
/// removed if that left it empty; files that don't belong to the database are kept.
///
/// If the directory does not exist (i.e. `children()` fails), `Ok(())` is returned — there is
/// nothing to destroy. If the lock cannot be acquired (another instance holds it), the lock
/// error is returned and no files are deleted.
///
/// The first deletion error encountered is tracked and returned at the end, but deletion
/// continues for the remaining files.
///
/// # Errors
///
/// Fails with the lock error if the database is in use, and otherwise with the first error of
/// deleting one of its files.
// `opt` is taken by value like `DB::open` and `repair_db` take theirs; borrowing it would break
// the public signature, which is left to a crate-wide API pass.
#[allow(clippy::needless_pass_by_value)]
pub fn destroy_db<P: AsRef<Path>>(name: P, opt: Options) -> Result<()> {
    let dir = name.as_ref();
    let env = opt.env.as_ref();

    // List directory children. If the directory doesn't exist, return Ok(()).
    let Ok(children) = env.children(dir) else {
        return Ok(());
    };

    // Acquire the DB file lock. If another process/instance holds it, return the error.
    let lockname = lock_file_name(dir);
    let lock = env.lock(&lockname)?;

    let mut first_error: Option<crate::util::error::Status> = None;

    // Delete all recognized DB files except the lock file.
    for child in &children {
        if let Ok(parsed) = parse_file_name(child) {
            if parsed == ParsedName::Lock {
                // Lock file is deleted last.
                continue;
            }
            let full_path = dir.join(child);
            if let Err(e) = env.delete(&full_path)
                && first_error.is_none()
            {
                first_error = Some(e);
            }
        }
        // Files that don't parse as DB files are skipped (not deleted).
    }

    // Unlock and delete the lock file, then remove the directory. Errors are ignored: the
    // database's files are already gone, and rmdir fails by design when foreign files remain.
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
/// The repair process:
/// 1. **Find files**: scans the directory for log files, table files, and manifest files,
///    tracking the maximum file number seen.
/// 2. **Convert logs to tables**: replays each WAL log file into a memtable and writes it out
///    as a new SSTable, then archives the log file.
/// 3. **Extract metadata**: opens every table file (pre-existing + newly converted from logs),
///    iterates it to determine smallest/largest internal keys and the maximum sequence number.
///    A table with unreadable blocks is rebuilt from the entries that can still be read. Tables
///    that cannot be read at all are archived (moved to a `lost/` subdirectory).
/// 4. **Write descriptor**: writes a brand-new MANIFEST containing all recovered tables at
///    level 0, sets CURRENT to point at it, and archives old manifests.
///
/// After `repair_db`, a subsequent `DB::open` should succeed and see the recovered data.
/// Some data may be lost if files were irrecoverably corrupted.
///
/// # Errors
///
/// Fails with `InvalidArgument` if `opt` names a compressor missing from its `compressor_list`,
/// with `IOError` if the directory holds no files, with `Corruption` if a file is numbered
/// `u64::MAX`, and with the I/O error of listing the directory or of writing and installing the
/// new MANIFEST. Damaged logs and tables are skipped or archived rather than failing the repair.
pub fn repair_db<P: AsRef<Path>>(name: P, opt: Options) -> Result<()> {
    let opt = sanitize_options(opt)?;
    let dbname = name.as_ref().to_owned();
    let env = opt.env.clone();

    // Ensure the directory exists.
    let _ = env.mkdir(&dbname);

    // -- Phase 1: find files --
    let filenames = env.children(&dbname)?;
    if filenames.is_empty() {
        return err(StatusCode::IOError, "repair found no files");
    }

    let mut log_numbers: Vec<FileNum> = Vec::new();
    let mut table_numbers: Vec<FileNum> = Vec::new();
    let mut manifests: Vec<PathBuf> = Vec::new();
    let mut file_nums = FileNumAllocator::new();

    for file in &filenames {
        let Ok(parsed) = parse_file_name(file) else {
            continue;
        };
        if let ParsedName::Descriptor(_) = parsed {
            manifests.push(file.clone());
            continue;
        }
        if let Some(num) = parsed.number() {
            file_nums.mark_used(num)?;
        }
        match parsed {
            ParsedName::Log(num) => log_numbers.push(num),
            ParsedName::Table(num) => table_numbers.push(num),
            _ => {} // Ignore other files
        }
    }

    // -- Phase 2: convert log files to tables --
    for &log_num in &log_numbers {
        let log_path = log_file_name(&dbname, log_num);
        match convert_log_to_table(&dbname, &opt, log_num, &mut file_nums) {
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

    // -- Phase 3: extract metadata --
    // For each table file, open it, scan its entries, and build FileMetaData. As in LevelDB,
    // paranoid_checks makes the scan verify block checksums, so that a corrupt block is left out
    // of the rebuilt table.
    let scan_opt = sanitize_options(Options {
        verify_checksums: opt.verify_checksums || opt.paranoid_checks,
        ..Options::clone(&opt)
    })?;
    let cache = Arc::new(TableCache::new(
        &dbname,
        scan_opt,
        Arc::new(Cache::new(opt.block_cache_capacity_bytes)),
        10, // Small cache since we open each table once.
    ));

    let mut tables: Vec<RepairTableInfo> = Vec::new();
    for &num in &table_numbers {
        match scan_table(&dbname, &opt, &cache, num, &mut file_nums) {
            Ok(info) => {
                tables.push(info);
            }
            Err(e) => {
                log!(opt.log, "Table #{}: dropped: {}", num, e);
                archive_file(env.as_ref(), &dbname, &table_file_name(&dbname, num));
                archive_file(env.as_ref(), &dbname, &sst_table_file_name(&dbname, num));
            }
        }
    }

    // -- Phase 4: write descriptor --
    write_repair_descriptor(&dbname, &opt, file_nums.next, &tables, &manifests)
}

/// Phase 4 of `repair_db`: writes a new MANIFEST holding every recovered table at level 0 (with
/// `next_file` as the next file number), archives the old `manifests` and points CURRENT at it.
fn write_repair_descriptor(
    dbname: &Path,
    opt: &Options,
    next_file: FileNum,
    tables: &[RepairTableInfo],
    manifests: &[PathBuf],
) -> Result<()> {
    let env = opt.env.as_ref();

    // Compute the maximum sequence number across all tables.
    let mut max_sequence = SequenceNumber::ZERO;
    for t in tables {
        if t.max_sequence > max_sequence {
            max_sequence = t.max_sequence;
        }
    }

    // Build a VersionEdit with all recovered tables at level 0.
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.id());
    edit.set_log_num(None);
    edit.set_next_file(next_file);
    edit.set_last_seq(max_sequence);

    for t in tables {
        edit.add_file(Level::ZERO, t.meta.clone());
    }

    // Write the edit as a new MANIFEST file (descriptor number 1).
    let manifest_num = FIRST_MANIFEST;
    let tmp = dbname.join(format!("{manifest_num:06}.dbtmp"));
    {
        let manifest_file = env.open_writable_file(Path::new(&tmp))?;
        let mut lw = LogWriter::new(manifest_file);
        lw.add_record(&edit.encode())?;
        lw.flush()?;
        lw.sync()?;
    }

    // Archive old manifests.
    for manifest in manifests {
        archive_file(env, dbname, &dbname.join(manifest));
    }

    // Install new manifest: rename temp to MANIFEST-000001.
    let new_manifest = manifest_file_name(dbname, manifest_num);
    env.rename(Path::new(&tmp), Path::new(&new_manifest))?;

    // Set CURRENT to point at the new manifest.
    set_current_file(env, dbname, manifest_num)
}

/// Hands out the numbers of the files `repair_db` writes, above every number already in use.
struct FileNumAllocator {
    next: FileNum,
}

impl FileNumAllocator {
    fn new() -> FileNumAllocator {
        FileNumAllocator {
            next: FileNum::new(1).unwrap(),
        }
    }

    fn mark_used(&mut self, num: FileNum) -> Result<()> {
        self.next = self.next.max(num.next()?);
        Ok(())
    }

    fn allocate(&mut self) -> Result<FileNum> {
        let num = self.next;
        self.next = num.next()?;
        Ok(num)
    }
}

/// Replays a single WAL log file into a memtable and writes it as a new SSTable.
/// Returns the table number of the new table, or None if the log was empty.
fn convert_log_to_table(
    dbname: &Path,
    opt: &Options,
    log_num: FileNum,
    file_nums: &mut FileNumAllocator,
) -> Result<Option<FileNum>> {
    let filename = log_file_name(dbname, log_num);
    let logfile = opt.env.open_sequential_file(Path::new(&filename))?;
    let cmp: Arc<dyn Cmp + Send + Sync> = opt.cmp.clone();

    let mut logreader = LogReader::new(logfile, true);
    let mut scratch = vec![];
    let mem = MemTable::new(cmp);
    let mut batch = WriteBatch::new();

    loop {
        let read = logreader.read(&mut scratch);
        for dropped in logreader.take_dropped() {
            log!(
                opt.log,
                "Log #{}: dropping {} bytes; {}",
                log_num,
                dropped.bytes,
                dropped.reason
            );
        }
        match read {
            Ok(false) => break,
            Ok(true) => {}
            Err(e) => {
                log!(
                    opt.log,
                    "Log #{}: stopping replay at corruption: {}",
                    log_num,
                    e
                );
                break;
            }
        }
        if let Err(e) = batch.set_contents(&scratch) {
            log!(opt.log, "Log #{}: skipping record: {}", log_num, e);
            continue;
        }
        let inserted = batch
            .sequence()
            .and_then(|seq| batch.insert_into_memtable(seq, &mem));
        if let Err(e) = inserted {
            log!(opt.log, "Log #{}: ignoring insert error: {}", log_num, e);
            // Keep going with the rest of the file.
        }
        batch.clear();
    }

    if mem.len() == 0 {
        return Ok(None);
    }

    // Write the memtable out as a new table file.
    let table_num = file_nums.allocate()?;

    if build_table(dbname, opt, mem.iter(), table_num)?.is_none() {
        return Ok(None);
    }

    Ok(Some(table_num))
}

/// Metadata extracted from scanning a single table file.
struct RepairTableInfo {
    meta: NewFile,
    max_sequence: SequenceNumber,
}

/// Opens and scans a table file to extract its metadata (smallest/largest key, max sequence). A
/// table with unreadable blocks is rebuilt from the entries that can still be read.
fn scan_table(
    dbname: &Path,
    opt: &Options,
    cache: &Arc<TableCache>,
    num: FileNum,
    file_nums: &mut FileNumAllocator,
) -> Result<RepairTableInfo> {
    let (fname, file_size) = match opt.env.size_of(&table_file_name(dbname, num)) {
        Ok(size) => (table_file_name(dbname, num), size),
        Err(e) => {
            let fname = sst_table_file_name(dbname, num);
            let size = opt.env.size_of(&fname).map_err(|_| e)?;
            (fname, size)
        }
    };

    // Open the table through the cache and iterate.
    let tbl = cache.get_table(num)?;
    let mut iter = tbl.salvage_iter();

    let mut entries: usize = 0;
    let mut smallest: Option<InternalKeyBuf> = None;
    let mut largest: Option<InternalKeyBuf> = None;
    let mut max_sequence = SequenceNumber::ZERO;

    while iter.advance() {
        if let Some((key, _val)) = iter.current() {
            let key = InternalKeyBuf::from_vec(key);
            // As in LevelDB, an unparseable key does not count towards the table's range.
            let seq = match key.parse() {
                Ok(parsed) => parsed.seq,
                Err(e) => {
                    log!(opt.log, "Table #{}: unparsable key {:?}: {}", num, key, e);
                    continue;
                }
            };

            entries += 1;
            if smallest.is_none() {
                smallest = Some(key.clone());
            }
            largest = Some(key);

            if seq > max_sequence {
                max_sequence = seq;
            }
        }
    }

    let mut info = match (smallest, largest) {
        (Some(s), Some(l)) => RepairTableInfo {
            meta: NewFile {
                num,
                size: file_size,
                smallest: s,
                largest: l,
            },
            max_sequence,
        },
        _ => {
            return Err(iter
                .status()
                .err()
                .unwrap_or_else(|| Status::new(StatusCode::Corruption, "table is empty")));
        }
    };
    if let Err(e) = iter.status() {
        log!(
            opt.log,
            "Table #{}: {} entries readable, rebuilding: {}",
            num,
            entries,
            e
        );
        info.meta.size = rebuild_table(dbname, opt, &tbl, &fname, num, file_nums)?;
    }
    Ok(info)
}

/// Copies the readable entries of the damaged table `tbl` (stored at `src`) into a new table that
/// takes over its number, and archives `src` (LevelDB's `RepairTable`). Returns the new table's
/// size.
fn rebuild_table(
    dbname: &Path,
    opt: &Options,
    tbl: &Arc<Table>,
    src: &Path,
    num: FileNum,
    file_nums: &mut FileNumAllocator,
) -> Result<usize> {
    let copy = table_file_name(dbname, file_nums.allocate()?);

    let built = (|| -> Result<(usize, usize)> {
        let f = opt.env.open_writable_file(&copy)?;
        let mut builder = TableBuilder::new(opt.clone(), BufWriter::new(f));
        let mut iter = tbl.salvage_iter();
        while let Some((k, v)) = iter.next() {
            builder.add(&k, &v)?;
        }
        let entries = builder.entries();
        Ok((entries, builder.finish_and_sync()?))
    })();
    archive_file(opt.env.as_ref(), dbname, src);

    let installed = built.and_then(|(entries, size)| {
        // The scan found entries, but a second read may not: never install an empty table under
        // the scan's key range.
        if entries == 0 {
            return err(StatusCode::Corruption, "no entries could be salvaged");
        }
        opt.env.rename(&copy, &table_file_name(dbname, num))?;
        log!(opt.log, "Table #{}: {} entries repaired", num, entries);
        Ok(size)
    });
    if installed.is_err() {
        let _ = opt.env.delete(&copy);
    }
    installed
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

/// `open_info_log` moves the database's `LOG` file to `LOG.old` and opens a new one with
/// [`Env::new_logger`]. It transparently returns a /dev/null logger in case the open fails.
fn open_info_log<E: Env + ?Sized, P: AsRef<Path>>(env: &E, db: P) -> Logger {
    let db = db.as_ref();
    let logfilename = db.join("LOG");
    let oldlogfilename = db.join("LOG.old");
    let _ = env.mkdir(db);
    if let Ok(true) = env.exists(&logfilename) {
        let _ = env.rename(&logfilename, &oldlogfilename);
    }
    env.new_logger(&logfilename)
        .unwrap_or_else(|_| Logger::new(io::sink()))
}

#[cfg(test)]
pub mod testutil {
    use super::*;

    use crate::db::version::testutil::make_version;

    /// `build_db` creates a database filled with the tables created by `make_version()`.
    pub fn build_db() -> (DB, Options) {
        let name = "db";
        let (v, mut opt) = make_version();
        opt.reuse_logs = false;
        opt.reuse_manifest = false;
        let mut ve = VersionEdit::new();
        ve.set_comparator_name(opt.cmp.id());
        ve.set_log_num(None);
        // 9 files + 1 manifest we write below.
        ve.set_next_file(FileNum::of(11));
        // 30 entries in these tables.
        ve.set_last_seq(SequenceNumber::of(30));

        for (l, files) in v.files.iter_levels() {
            for f in files {
                ve.add_file(l, f.to_new_file());
            }
        }

        let manifest = manifest_file_name(name, FileNum::of(10));
        let manifest_file = opt.env.open_writable_file(Path::new(&manifest)).unwrap();
        let mut lw = LogWriter::new(manifest_file);
        lw.add_record(&ve.encode()).unwrap();
        lw.flush().unwrap();
        set_current_file(opt.env.as_ref(), name, FileNum::of(10)).unwrap();

        (DB::open(name, opt.clone()).unwrap(), opt)
    }

    /// `set_file_to_compact` ensures that the specified table file will be compacted next.
    pub fn set_file_to_compact(db: &mut DB, num: u64) {
        let num = FileNum::of(num);
        let v = db.current();
        let mut v = v.write();

        let mut ftc = None;
        for (l, files) in v.files.iter_levels() {
            for f in files {
                if f.num == num {
                    ftc = Some((f.clone(), l));
                }
            }
        }
        if let Some((f, l)) = ftc {
            v.file_to_compact = Some((f, l));
        } else {
            panic!("file number not found");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testutil::{build_db, set_file_to_compact};
    use super::*;

    use crate::db::version::testutil::{file_meta, make_version};
    use crate::db::version_set::Inputs;
    use crate::env::mem_env::MemEnv;
    use crate::options;
    use crate::util::error::Status;
    use crate::util::key_types::LookupKey;
    use crate::util::test_util::LdbIteratorIter;

    #[test]
    fn test_db_impl_open_info_log() {
        let e = MemEnv::new();
        let first_log_size;
        {
            let l = Some(open_info_log(&e, "abc"));
            assert!(e.exists(&Path::new("abc").join("LOG")).unwrap());
            log!(l, "hello {}", "world");
            first_log_size = e.size_of(&Path::new("abc").join("LOG")).unwrap();
            // "hello world" + newline + timestamp prefix
            assert!(first_log_size > 12);
        }
        {
            let l = Some(open_info_log(&e, "abc"));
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
        let keys = ["abc", "def", "ghi", "jkl", "mno", "aabc", "test123"];
        for (i, k) in (1..).zip(keys) {
            assert!(mt.add(
                SequenceNumber::of(i),
                ValueType::TypeValue,
                k.as_bytes(),
                b"looooongval"
            ));
        }
        mt
    }

    /// `compact_once` runs a pending memtable flush, then one automatic compaction round, on the
    /// test thread. Returns the error it latched, if any.
    fn compact_once(db: &DB) -> Result<()> {
        let mut core = db.core.lock();
        if core.imm.is_some() {
            core = db.background_compaction(core);
        }
        let core = db.background_compaction(core);
        core.bg_error.clone().map_or(Ok(()), Err)
    }

    /// `wait_for_quiescence` blocks (up to `timeout_ms`) until the background compaction thread has
    /// no scheduled work and no immutable memtable pending -- i.e. all background compaction has
    /// drained. Returns true on quiescence, false on timeout. Used by tests that trigger background
    /// work and then assert on the resulting state.
    fn wait_for_quiescence(db: &DB, timeout_ms: u64) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
        let mut core = db.core.lock();
        loop {
            if !core.bg_scheduled && core.imm.is_none() {
                return true;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let res = db.bg_cv.wait_for(&mut core, deadline - now);
            if res.timed_out() && core.bg_scheduled {
                // fall through to re-check at loop top
            }
        }
    }

    #[test]
    fn test_options_default_reuse_is_false() {
        // Documents that the public default matches upstream LevelDB: reuse is opt-in.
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
    fn test_db_open_path_is_not_resolved_against_host_fs() {
        // The Env alone interprets the path. A MemEnv DB named like a host directory, spelled so
        // that resolving it on the host would change it, must open and reopen under that name.
        let base = std::env::temp_dir().join(format!(
            "rusty-leveldb-path-spelling-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(base.join("sub")).unwrap();
        std::fs::create_dir_all(base.join("db")).unwrap();
        let name = base.join("sub").join("..").join("db");
        assert_ne!(name.canonicalize().unwrap(), name);

        let opt = options::in_memory();
        let opened = DB::open(&name, opt.clone()).and_then(|db| {
            db.put(b"k", b"v")?;
            db.close()?;
            DB::open(&name, opt.clone())
        });
        let _ = std::fs::remove_dir_all(&base);
        let db = opened.unwrap();
        assert_eq!(b"v", db.get(b"k").unwrap().as_slice());
        assert!(opt.env.exists(&name.join("CURRENT")).unwrap());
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
    fn test_db_impl_manifest_records_user_comparator_name() {
        // The MANIFEST must carry the user comparator's name, as C++ LevelDB writes and checks
        // it; the internal key comparator's name would make the DB unopenable there.
        for reuse_manifest in [true, false] {
            let mut opt = options::for_test();
            opt.reuse_manifest = reuse_manifest;
            let env = opt.env.clone();
            let dbname = Path::new("manifest_cmp_name");
            drop(DB::open(dbname, opt).unwrap());

            let current = read_current_file(env.as_ref(), dbname).unwrap();
            let manifest = dbname.join(current.trim_end());
            let mut reader = LogReader::new(env.open_sequential_file(&manifest).unwrap(), true);
            let mut names = vec![];
            let mut record = vec![];
            while reader.read(&mut record).unwrap() {
                let edit = VersionEdit::decode_from(&record).unwrap();
                names.extend(edit.comparator_name().map(str::to_string));
            }
            assert_eq!(names, ["leveldb.BytewiseComparator"], "{manifest:?}");
        }
    }

    #[test]
    fn test_db_impl_open_rejects_manifest_level_out_of_range() {
        let name = "db";
        let opt = options::for_test();
        let mut ve = VersionEdit::new();
        ve.set_comparator_name(opt.cmp.id());
        ve.set_log_num(None);
        ve.set_next_file(FileNum::of(11));
        ve.set_last_seq(SequenceNumber::of(30));
        let mut encoded = ve.encode();
        // A new-file record at level 99: one at level 0, with the level byte after its tag
        // replaced.
        let mut new_file = VersionEdit::new();
        new_file.add_file(Level::ZERO, file_meta(1, b"a", 1, b"b", 2).to_new_file());
        let mut new_file = new_file.encode();
        new_file[1] = 99;
        encoded.extend_from_slice(&new_file);

        let manifest = manifest_file_name(name, FileNum::of(10));
        let manifest_file = opt.env.open_writable_file(Path::new(&manifest)).unwrap();
        let mut lw = LogWriter::new(manifest_file);
        lw.add_record(&encoded).unwrap();
        lw.flush().unwrap();
        set_current_file(opt.env.as_ref(), name, FileNum::of(10)).unwrap();

        let e = DB::open(name, opt).expect_err("open must fail");
        assert_eq!(e.code, StatusCode::Corruption);
    }

    // One recovery scenario: each block reopens the database the previous block left behind, so
    // splitting it into functions would only scatter that sequence.
    #[allow(clippy::too_many_lines)]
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
            assert!(
                !env.exists(&Path::new("otherdb").join("MANIFEST-000001"))
                    .unwrap()
            );
            assert!(
                env.exists(&Path::new("otherdb").join("MANIFEST-000002"))
                    .unwrap()
            );
            assert!(
                env.exists(&Path::new("otherdb").join("000003.log"))
                    .unwrap()
            );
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
            assert!(
                env.exists(&Path::new("db").join("MANIFEST-000001"))
                    .unwrap()
            );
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
            assert!(
                !env.exists(&Path::new("db").join("MANIFEST-000001"))
                    .unwrap()
            );
            // New manifest is created.
            assert!(
                env.exists(&Path::new("db").join("MANIFEST-000002"))
                    .unwrap()
            );
            // Obsolete log file is deleted.
            assert!(!env.exists(&Path::new("db").join("000003.log")).unwrap());
            // New L0 table has been added.
            assert!(env.exists(&Path::new("db").join("000003.ldb")).unwrap());
            assert!(env.exists(&Path::new("db").join("000004.log")).unwrap());
            // Check that entry exists and is correct. Phew, long call chain!
            let current = db.current();
            log!(opt.log, "files: {:?}", current.read().files);
            assert_eq!(
                b"def",
                current
                    .write()
                    .get(LookupKey::new(b"abc", SequenceNumber::of(1)).internal_key())
                    .unwrap()
                    .0
                    .unwrap()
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
            assert!(
                !env.exists(&Path::new("db").join("MANIFEST-000001"))
                    .unwrap()
            );
            assert!(
                env.exists(&Path::new("db").join("MANIFEST-000002"))
                    .unwrap()
            );
            assert!(
                !env.exists(&Path::new("db").join("MANIFEST-000005"))
                    .unwrap()
            );
            assert!(env.exists(&Path::new("db").join("000004.log")).unwrap());
            // 000004 should be reused, no new log file should be created.
            assert!(!env.exists(&Path::new("db").join("000006.log")).unwrap());
            // Log is reused, so memtable should contain last written entry from above.
            let core = db.core.lock();
            assert_eq!(1, core.mem.len());
            assert_eq!(
                core.mem.get(&LookupKey::new(b"abe", SequenceNumber::of(3))),
                LookupResult::Value(b"def".to_vec())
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
        db.compact_range(Some(&b"aaa"[..]), Some(&b"dba"[..]))
            .unwrap();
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
                .size_of(&Path::new("db").join("000014.ldb"))
                .unwrap()
        );
        // L2 is the deepest level overlapping the range: L0 and L1 are compacted into it, but it is
        // not pushed down itself.
        assert_eq!(2, db.current().read().num_level_files(Level::of(2)));
        assert_eq!(2, db.current().read().num_level_files(Level::of(3)));

        assert!(!opt.env.exists(&Path::new("db").join("000001.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000002.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000004.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000005.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000006.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000013.ldb")).unwrap());

        assert_eq!(b"val1".to_vec(), db.get(b"aaa").unwrap());
        assert_eq!(b"val2".to_vec(), db.get(b"cab").unwrap());
        assert_eq!(b"val3".to_vec(), db.get(b"aba").unwrap());
        assert_eq!(b"val3".to_vec(), db.get(b"fab").unwrap());
    }

    #[test]
    fn test_db_impl_compact_range_unbounded_compacts_everything() {
        let (db, _) = build_db();
        let populated_levels = |db: &DB| -> Vec<Level> {
            let v = db.current();
            let v = v.read();
            Level::all().filter(|&l| v.num_level_files(l) > 0).collect()
        };
        let deepest = *populated_levels(&db).last().unwrap();

        db.compact_range(None, None).unwrap();

        // Every file was compacted into the deepest previously populated level.
        assert_eq!(vec![deepest], populated_levels(&db));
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
        db.compact_range(Some(&b"aaa"[..]), Some(&b"dba"[..]))
            .unwrap();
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
                .size_of(&Path::new("db").join("000016.ldb"))
                .unwrap()
        );
        assert_eq!(3, db.current().read().num_level_files(Level::of(2)));
        assert_eq!(2, db.current().read().num_level_files(Level::of(3)));

        assert!(!opt.env.exists(&Path::new("db").join("000001.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000002.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000003.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000004.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000005.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000006.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000015.ldb")).unwrap());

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

        let f = build_table("db", &opt, mt.iter(), FileNum::of(123))
            .unwrap()
            .unwrap();
        let path = &Path::new("db").join("000123.ldb");

        assert_eq!(
            LookupKey::new(b"aabc", SequenceNumber::of(6)).internal_key(),
            &*f.smallest
        );
        assert_eq!(
            LookupKey::new(b"test123", SequenceNumber::of(7)).internal_key(),
            &*f.largest
        );
        assert_eq!(383, f.size);
        assert_eq!(123, f.num.get());
        assert!(opt.env.exists(path).unwrap());

        {
            // Read table back in.
            let tc = TableCache::new(
                "db",
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
                100,
            );
            let tbl = tc.get_table(FileNum::of(123)).unwrap();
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

            let tc = TableCache::new(
                "db",
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
                100,
            );
            let tbl = tc.get_table(FileNum::of(123)).unwrap();
            // The last two entries are skipped due to the corruption above.
            assert_eq!(
                5,
                LdbIteratorIter::wrap(&mut tbl.iter())
                    .map(|v| eprintln!("{v:?}"))
                    .count()
            );
        }
    }

    #[allow(unused_variables)]
    #[test]
    fn test_db_impl_build_db_sanity() {
        let db = build_db().0;
        let env = &db.opt.env;
        let name = &db.path;

        assert!(
            env.exists(Path::new(&log_file_name(name, FileNum::of(12))))
                .unwrap()
        );
    }

    #[test]
    fn test_db_impl_sync_write() {
        // A sync write must drive the WAL sync() path end to end without error.
        // On MemEnv sync() is a no-op success, so this exercises the wiring (and
        // the WritableFile::sync trait object dispatch) rather than real fsync.
        let db = build_db().0;
        let seq_before = db.vset.read().last_sequence();

        let mut wb = WriteBatch::new();
        wb.put(b"sync-key", b"sync-val");
        // sync = true takes the log.sync() branch in write().
        db.write(wb, true).unwrap();

        assert_eq!(
            db.vset.read().last_sequence(),
            seq_before.checked_add(1).unwrap()
        );
        assert_eq!(b"sync-val", db.get(b"sync-key").unwrap().as_slice());
    }

    #[test]
    fn test_db_impl_get_from_table_with_snapshot() {
        let db = build_db().0;

        assert_eq!(30, db.vset.read().last_sequence().get());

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
        assert!(
            db.get_internal(SequenceNumber::of(31), b"xyy")
                .unwrap()
                .is_some()
        );
        assert!(
            db.get_internal(SequenceNumber::of(32), b"xyy")
                .unwrap()
                .is_some()
        );

        assert!(
            db.get_internal(SequenceNumber::of(31), b"xyz")
                .unwrap()
                .is_none()
        );
        assert!(
            db.get_internal(SequenceNumber::of(32), b"xyz")
                .unwrap()
                .is_some()
        );

        // table get
        assert_eq!(b"val2", db.get(b"eab").unwrap().as_slice());
        assert!(
            db.get_internal(SequenceNumber::of(3), b"eab")
                .unwrap()
                .is_none()
        );
        assert!(
            db.get_internal(SequenceNumber::of(32), b"eab")
                .unwrap()
                .is_some()
        );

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
        compact_once(&db).unwrap();

        let env = &db.opt.env;
        let name = &db.path;
        assert!(
            !env.exists(Path::new(&table_file_name(name, FileNum::of(3))))
                .unwrap()
        );
        assert!(
            !env.exists(Path::new(&table_file_name(name, FileNum::of(4))))
                .unwrap()
        );
        assert!(
            !env.exists(Path::new(&table_file_name(name, FileNum::of(5))))
                .unwrap()
        );
        assert!(
            env.exists(Path::new(&table_file_name(name, FileNum::of(13))))
                .unwrap()
        );
    }

    #[test]
    fn test_db_impl_get_miss_charges_seek() {
        // "aay" lies within L0 files 2 and 1 and L1 file 3, but none of them holds it. Like a hit
        // that needed a second file, each miss charges the first file read.
        let db = build_db().0;
        let allowed_seeks = |db: &DB| {
            let v = db.current();
            let v = v.read();
            let f = v.files[Level::ZERO]
                .iter()
                .find(|f| f.num.get() == 2)
                .unwrap();
            f.allowed_seeks.load(std::sync::atomic::Ordering::SeqCst)
        };

        let before = allowed_seeks(&db);
        for _ in 0..3 {
            assert!(db.get(b"aay").is_none());
        }
        assert_eq!(before - 3, allowed_seeks(&db));
    }

    #[test]
    fn test_db_impl_record_read_sample_schedules_compaction() {
        // When a read sample charges a file whose allowed_seeks have run out, record_read_sample
        // marks a seek-compaction candidate and SCHEDULES a background compaction, so the candidate
        // file is compacted away. This runs on the background thread, so the test waits for
        // quiescence before asserting the candidate was consumed.
        let db = build_db().0;

        // Exhaust allowed_seeks on every file so the first charge marks a candidate.
        {
            let v = db.current();
            let v = v.read();
            for files in v.files.iter() {
                for f in files {
                    f.allowed_seeks
                        .store(0, std::sync::atomic::Ordering::SeqCst);
                }
            }
        }

        // "aab" overlaps more than one file (L0 files 1 and 2), so record_read_sample charges the
        // first file read and -- with allowed_seeks already 0 -- warrants a compaction.
        let key = LookupKey::new(b"aab", SequenceNumber::MAX);
        db.record_read_sample(key.internal_key());

        // Wait for the background thread to run the scheduled compaction.
        assert!(
            wait_for_quiescence(&db, 5000),
            "background compaction did not quiesce"
        );

        // After the background compaction the marked candidate has been consumed.
        assert!(db.current().read().file_to_compact.is_none());
        assert!(!db.vset.read().needs_compaction());
    }

    #[test]
    fn test_db_impl_compaction_trivial_move() {
        let db = DB::open("db", options::for_test()).unwrap();

        db.put(b"abc", b"xyz").unwrap();
        db.put(b"ab3", b"xyz").unwrap();
        db.put(b"ab0", b"xyz").unwrap();
        db.put(b"abz", b"xyz").unwrap();
        {
            let mut core = db.core.lock();
            assert_eq!(4, core.mem.len());
            let imm = mem::replace(&mut core.mem, MemTable::new(db.opt.cmp.clone()));
            core.imm = Some(imm);
            let core = db.bg_compact_memtable(core);
            assert!(core.bg_error.is_none(), "{:?}", core.bg_error);
        }

        eprintln!(
            "children after: {:?}",
            db.opt.env.children(Path::new("db")).unwrap()
        );
        assert!(
            db.opt
                .env
                .exists(&Path::new("db").join("000004.ldb"))
                .unwrap()
        );

        {
            let v = db.current();
            let mut v = v.write();
            v.file_to_compact = Some((v.files[Level::of(2)][0].clone(), Level::of(2)));
        }

        compact_once(&db).unwrap();

        {
            let v = db.current();
            let v = v.write();
            assert_eq!(1, v.files[Level::of(3)].len());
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
            let k = format!("key{i:04}");
            db.put(k.as_bytes(), b"value").unwrap();
            // L0 must never blow past the stop trigger by more than a small slack (a single write
            // can add one file before backpressure runs on the next write).
            let l0 = db.current().read().num_level_files(Level::ZERO);
            assert!(
                l0 <= super::L0_STOP_WRITES_TRIGGER + 1,
                "L0 grew unbounded: {l0} files"
            );
        }

        // All writes are still present.
        for i in 0..n {
            let k = format!("key{i:04}");
            assert_eq!(
                db.get(k.as_bytes()).as_deref(),
                Some(&b"value"[..]),
                "missing key {k}"
            );
        }
    }

    #[test]
    fn test_db_impl_memtable_compaction() {
        let mut opt = options::for_test();
        opt.write_buffer_size = 25;
        let db = DB::new("db", options::sanitized(&opt));

        // Fill up memtable.
        db.core.lock().mem = build_memtable();

        // Trigger a memtable rotation. make_room_for_write does not flush synchronously -- it
        // rotates `mem` into `imm` and schedules the background thread. This DB was built with
        // `DB::new`, which has NO background thread, so drive the flush on this thread instead.
        {
            let core = db.core.lock();
            let (_core, r) = db.make_room_for_write(core, true);
            r.unwrap();
        }
        compact_once(&db).unwrap();
        assert_eq!(0, db.core.lock().mem.len());
        assert!(
            db.opt
                .env
                .exists(&Path::new("db").join("000002.log"))
                .unwrap()
        );
        assert!(
            db.opt
                .env
                .exists(&Path::new("db").join("000003.ldb"))
                .unwrap()
        );
        assert_eq!(
            351,
            db.opt
                .env
                .size_of(&Path::new("db").join("000003.ldb"))
                .unwrap()
        );
        assert_eq!(
            7,
            LdbIteratorIter::wrap(&mut db.cache.get_table(FileNum::of(3)).unwrap().iter()).count()
        );
    }

    #[test]
    fn test_db_impl_compaction() {
        let db = build_db().0;
        {
            let v = db.current();
            v.write().size_compaction = Some((Level::of(1), 2.0));
        }
        // `v` must be dropped before compacting: holding a Shared<Version> legitimately keeps that
        // version's files alive, so 000003.ldb would not be deleted while a strong reference to the
        // pre-compaction version is still in scope.

        compact_once(&db).unwrap();

        assert!(
            !db.opt
                .env
                .exists(&Path::new("db").join("000003.ldb"))
                .unwrap()
        );
        assert!(
            db.opt
                .env
                .exists(&Path::new("db").join("000013.ldb"))
                .unwrap()
        );
        assert_eq!(
            345,
            db.opt
                .env
                .size_of(&Path::new("db").join("000013.ldb"))
                .unwrap()
        );

        // New current version.
        let v = db.current();
        assert_eq!(0, v.read().files[Level::of(1)].len());
        assert_eq!(2, v.read().files[Level::of(2)].len());
    }

    #[test]
    fn test_db_impl_compaction_trivial() {
        let (mut v, opt) = make_version();

        let to_compact = v.files[Level::of(2)][0].clone();
        v.file_to_compact = Some((to_compact, Level::of(2)));

        let db = DB::new("db", options::sanitized(&opt));
        db.vset.write().add_version(v);
        db.vset.write().next_file_num = FileNum::of(10);

        compact_once(&db).unwrap();

        assert!(opt.env.exists(&Path::new("db").join("000006.ldb")).unwrap());
        assert!(!opt.env.exists(&Path::new("db").join("000010.ldb")).unwrap());
        assert_eq!(
            218,
            opt.env
                .size_of(&Path::new("db").join("000006.ldb"))
                .unwrap()
        );

        let v = db.current();
        assert_eq!(1, v.read().files[Level::of(2)].len());
        assert_eq!(3, v.read().files[Level::of(3)].len());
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
        let opt = options::for_test();
        let cache = TableCache::new(
            name,
            options::sanitized(&opt),
            Arc::new(Cache::new(128)),
            100,
        );
        let version = share(Version::new(Arc::new(cache), &opt));
        let compaction = Compaction::new(
            &opt,
            version,
            Level::of(2),
            Inputs::default(),
            vec![],
            false,
        );
        let mut cs = CompactionState::new(compaction, SequenceNumber::of(12));
        cs.allocated = vec![FileNum::of(1)];
        cs.cleanup(env.as_ref(), name);

        assert!(!env.exists(&Path::new("db").join("000001.ldb")).unwrap());
    }

    /// `prepend_empty_log_record` inserts the zero-length FULL record that LevelDB writes for an
    /// empty slice at the start of the (single-block) log file at `path`.
    fn prepend_empty_log_record(env: &dyn Env, path: &Path) {
        use crate::log::mask_crc;
        use crate::util::crc;
        use integer_encoding::FixedInt;

        let mut contents = vec![];
        env.open_sequential_file(path)
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        assert!(contents.len() < 32 * 1024 - 7, "log must stay in one block");

        let full_type = 1;
        let mut record = mask_crc(crc::crc32([full_type])).encode_fixed_vec();
        record.extend_from_slice(&[0, 0, full_type]);
        record.extend_from_slice(&contents);
        let mut file = env.open_writable_file(path).unwrap();
        file.write_all(&record).unwrap();
        file.flush().unwrap();
    }

    #[test]
    fn test_db_impl_recover_manifest_past_empty_record() {
        let (db, opt) = build_db();
        drop(db);
        let current = read_current_file(opt.env.as_ref(), Path::new("db")).unwrap();
        prepend_empty_log_record(opt.env.as_ref(), &Path::new("db").join(current.trim_end()));

        let db = DB::open("db", opt).unwrap();
        assert_eq!(db.get(b"aaa"), Some(b"val1".to_vec()));
    }

    #[test]
    fn test_db_impl_recover_wal_past_empty_record() {
        let (db, opt) = build_db();
        db.put(b"xx1", b"111").unwrap();
        drop(db);
        let wal = opt
            .env
            .children(Path::new("db"))
            .unwrap()
            .into_iter()
            .filter(|f| matches!(parse_file_name(f), Ok(ParsedName::Log(_))))
            .max()
            .unwrap();
        prepend_empty_log_record(opt.env.as_ref(), &Path::new("db").join(wal));

        let db = DB::open("db", opt).unwrap();
        assert_eq!(db.get(b"xx1"), Some(b"111".to_vec()));
    }

    #[test]
    fn test_db_impl_open_close_reopen() {
        let opt;
        {
            let db = build_db().0;
            opt = Options::clone(&db.opt);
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

            assert_eq!(Some(b"113".to_vec()), db.get_at(&ss, b"xx3").unwrap());
            assert_eq!(None, db.get_at(&ss, b"xx2").unwrap());
            assert_eq!(None, db.get_at(&ss, b"xx5").unwrap());

            assert_eq!(Some(b"114".to_vec()), db.get_at(&ss, b"xx4").unwrap());
            assert_eq!(Some(b"222".to_vec()), db.get_at(&ss2, b"xx4").unwrap());
        }

        {
            let db = DB::open("db", opt).unwrap();

            let ss = db.get_snapshot();
            assert_eq!(Some(b"113".to_vec()), db.get_at(&ss, b"xx3").unwrap());
            assert_eq!(Some(b"222".to_vec()), db.get_at(&ss, b"xx4").unwrap());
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
        let max_num = 100_000;
        while cnt < max_num {
            let mut write_batch = WriteBatch::new();
            for i in 0..entries_per_batch {
                buf.clear();
                buf.extend_from_slice(format!("{cnt}-{i}").as_bytes());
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
            db.compact_range(Some(&b"key1"[..]), Some(&b"key3"[..]))
                .unwrap();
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
        // An error means the directory is gone, which is also fine.
        if let Ok(c) = env.children(Path::new(dbname)) {
            assert!(c.is_empty(), "Expected no files after destroy, got: {c:?}");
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

    #[cfg(feature = "fs")]
    #[test]
    fn test_destroy_db_keeps_foreign_files() {
        let dir = std::env::temp_dir().join(format!(
            "rusty-leveldb-destroy-foreign-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let opt = Options {
            env: Arc::new(crate::env::disk_env::PosixDiskEnv::new()),
            create_if_missing: true,
            ..Options::default()
        };
        {
            let db = DB::open(&dir, opt.clone()).unwrap();
            db.put(b"key", b"val").unwrap();
        }
        std::fs::write(dir.join("notes.txt"), b"not ours").unwrap();
        std::fs::create_dir(dir.join("subdir")).unwrap();
        std::fs::write(dir.join("subdir").join("inner.txt"), b"not ours").unwrap();

        destroy_db(&dir, opt.clone()).unwrap();

        let mut left = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect::<Vec<_>>();
        left.sort();
        assert_eq!(left, ["notes.txt", "subdir"]);
        assert!(dir.join("subdir").join("inner.txt").exists());

        std::fs::remove_file(dir.join("notes.txt")).unwrap();
        std::fs::remove_file(dir.join("subdir").join("inner.txt")).unwrap();
        std::fs::remove_dir(dir.join("subdir")).unwrap();
        destroy_db(&dir, opt).unwrap();
        assert!(!dir.exists());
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
            db.compact_range(Some(&b"key_sst_1"[..]), Some(&b"key_sst_3"[..]))
                .unwrap();

            // Write WAL-only keys (no flush after these).
            for &(k, v) in &wal_keys {
                db.put(k, v).unwrap();
            }
            db.flush_wal().unwrap(); // Flush the WAL writer buffer, but don't compact.
            // DB is dropped here; WAL data persists on disk but is not in any SST.
        }

        // Verify the DB has files before we break it.
        let children = env.children(Path::new(dbname)).unwrap();
        assert!(!children.is_empty());

        // Delete CURRENT and MANIFEST files to simulate a lost descriptor.
        for child in &children {
            if let Ok(ParsedName::Current | ParsedName::Descriptor(_)) = parse_file_name(child) {
                let _ = env.delete(&Path::new(dbname).join(child));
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
    fn test_repair_db_logs_dropped_wal_bytes() {
        let mut opt = options::for_test();
        let env = opt.env.clone();
        let dbname = "repair_drop_test";
        {
            let db = DB::open(dbname, opt.clone()).unwrap();
            db.put(b"key1", b"val1").unwrap();
            db.put(b"key2", b"val2").unwrap();
            db.flush_wal().unwrap();
        }
        let wal = env
            .children(Path::new(dbname))
            .unwrap()
            .into_iter()
            .filter(|f| matches!(parse_file_name(f), Ok(ParsedName::Log(_))))
            .max()
            .unwrap();
        let wal = Path::new(dbname).join(wal);
        let mut contents = vec![];
        env.open_sequential_file(&wal)
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        *contents.last_mut().unwrap() ^= 0x80;
        let mut file = env.open_writable_file(&wal).unwrap();
        file.write_all(&contents).unwrap();
        file.flush().unwrap();
        drop(file);

        opt.log = Some(open_info_log(env.as_ref(), dbname));
        repair_db(dbname, opt.clone()).unwrap();

        let mut info_log = String::new();
        env.open_sequential_file(&Path::new(dbname).join("LOG"))
            .unwrap()
            .read_to_string(&mut info_log)
            .unwrap();
        assert!(
            info_log.contains("dropping") && info_log.contains("checksum mismatch"),
            "repair must log dropped WAL bytes: {info_log}"
        );
    }

    #[test]
    fn test_repair_db_keeps_legacy_sst_tables() {
        let mut opt = options::for_test();
        opt.reuse_logs = false;
        let env = opt.env.clone();
        let dbname = Path::new("repair_sst_test");

        {
            let db = DB::open(dbname, opt.clone()).unwrap();
            db.put(b"key", b"val").unwrap();
            db.flush().unwrap();
        }
        let ldb: Vec<FileNum> = env
            .children(dbname)
            .unwrap()
            .iter()
            .filter(|c| c.extension().is_some_and(|e| e == "ldb"))
            .map(|c| parse_file_name(c).unwrap().number().unwrap())
            .collect();
        assert_eq!(ldb.len(), 1);
        let num = ldb[0];
        env.rename(
            &table_file_name(dbname, num),
            &sst_table_file_name(dbname, num),
        )
        .unwrap();

        repair_db(dbname, opt.clone()).unwrap();

        let db = DB::open(dbname, opt).unwrap();
        assert_eq!(db.get(b"key").as_deref(), Some(&b"val"[..]));
        assert!(env.exists(&sst_table_file_name(dbname, num)).unwrap());
    }

    // A table with an unreadable block is rebuilt from the entries that can still be read (as
    // LevelDB's RepairTable does) and the damaged file archived, so the repaired database no longer
    // fails reads or compactions on it.
    #[test]
    fn test_repair_db_rebuilds_table_with_unreadable_block() {
        for paranoid in [false, true] {
            let mut opt = options::for_test();
            opt.reuse_logs = false;
            // With paranoid_checks, repair verifies checksums even if reads don't.
            opt.paranoid_checks = paranoid;
            opt.verify_checksums = !paranoid;
            opt.block_size = 256;
            let env = opt.env.clone();
            let dbname = Path::new("repair_damaged_table");
            let key = |i: usize| format!("key{i:03}").into_bytes();

            {
                let db = DB::open(dbname, opt.clone()).unwrap();
                for i in 0..100 {
                    db.put(&key(i), &[b'v'; 100]).unwrap();
                }
                db.flush().unwrap();
            }
            let table = env
                .children(dbname)
                .unwrap()
                .into_iter()
                .find(|c| matches!(parse_file_name(c), Ok(ParsedName::Table(_))))
                .unwrap();
            let num = parse_file_name(&table).unwrap().number().unwrap();
            let path = dbname.join(&table);
            let mut contents = vec![];
            env.open_sequential_file(&path)
                .unwrap()
                .read_to_end(&mut contents)
                .unwrap();
            // Well inside the data blocks, which make up most of the file.
            let mid = contents.len() / 3;
            contents[mid] ^= 0x80;
            let mut file = env.open_writable_file(&path).unwrap();
            file.write_all(&contents).unwrap();
            file.flush().unwrap();
            drop(file);

            repair_db(dbname, opt.clone()).unwrap();
            assert!(env.exists(&dbname.join("lost").join(&table)).unwrap());
            assert!(env.exists(&table_file_name(dbname, num)).unwrap());

            let db = DB::open(dbname, opt).unwrap();
            let snapshot = db.get_snapshot();
            let mut found = 0;
            for i in 0..100 {
                if db.get_at(&snapshot, &key(i)).unwrap().is_some() {
                    found += 1;
                }
            }
            assert!((90..100).contains(&found), "{found} keys survived");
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
            let db = DB::open(dbname, opt).unwrap();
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
            let db = DB::open(dbname, opt).unwrap();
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
            let db = DB::open(dbname, opt).unwrap();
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
        let db = DB::open(dbname, opt).unwrap();
        assert!(env.exists(&log_path).unwrap());
        db.close().unwrap();
    }

    #[test]
    fn test_log_timestamp_prefix() {
        // Log lines should be prefixed with a timestamp in
        // "YYYY/MM/DD-HH:MM:SS.ffffff" format.
        let e = MemEnv::new();
        let l = Some(open_info_log(&e, "ts_test"));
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
            "Message not found in log output: {s}"
        );
    }

    // Static assertions: DB, Options, and the key shared types are Send + Sync.
    const _: () = {
        const fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<DB>();
        assert_send_sync::<Options>();
    };

    /// Because `get()` is `&self` and holds no DB-wide lock across the table-cache/disk I/O, a
    /// populated DB can be shared via a bare `Arc<DB>` (no Mutex!) and read concurrently from
    /// several threads. The data is first compacted into on-disk tables so the reads exercise the
    /// `Version::get` / table-cache path, not just the lock-free memtable.
    #[test]
    fn test_db_impl_concurrent_readers() {
        use std::thread;

        let db = DB::open("concurrent_readers", options::for_test()).unwrap();
        let n = 100;
        for i in 0..n {
            let k = format!("key{i:04}");
            let v = format!("value{i:04}");
            db.put(k.as_bytes(), v.as_bytes()).unwrap();
        }
        // Push the data down into SSTables so gets go through the version/table-cache I/O path.
        db.compact_range(Some(&b"key0000"[..]), Some(&b"key0099"[..]))
            .unwrap();

        let db = Arc::new(db);
        let mut handles = Vec::new();
        for _ in 0..4 {
            let db = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for _ in 0..5 {
                    for i in 0..n {
                        let k = format!("key{i:04}");
                        let want = format!("value{i:04}");
                        let got = db.get(k.as_bytes());
                        assert_eq!(
                            got.as_deref(),
                            Some(want.as_bytes()),
                            "concurrent read mismatch for {k}"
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
                    assert!(got.is_some(), "thread {t} key {i} missing");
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
                assert!(db.get(&[t, i]).is_some());
            }
        }
    }

    // Concurrent writers through &self. Four threads each write N disjoint keys through a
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
                    let k = format!("t{t}-k{i:05}");
                    let v = format!("t{t}-v{i:05}");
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
                let k = format!("t{t}-k{i:05}");
                let v = format!("t{t}-v{i:05}");
                assert_eq!(
                    db.get(k.as_bytes()).as_deref(),
                    Some(v.as_bytes()),
                    "missing key {k}"
                );
            }
        }

        // last_seq accounts for exactly one entry per put -- no gaps, no double counts.
        let total = threads * per_thread;
        assert_eq!(db.vset.read().last_sequence().get(), total);
    }

    // Mixed concurrent readers and writers on a shared Arc<DB>. Two writer threads and two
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
                    let k = format!("w{t}-{i:05}");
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
                let k = format!("w{t}-{i:05}");
                assert_eq!(
                    db.get(k.as_bytes()).as_deref(),
                    Some(&b"v"[..]),
                    "missing {k}"
                );
            }
        }
    }

    // A barrier at the front of the writer queue holds every writer back until all of them have
    // queued; once it leaves, the first writer leads and must merge every batch behind it into a
    // single group commit.
    #[test]
    fn test_db_impl_group_commit_merges() {
        use std::thread;
        use std::time::{Duration, Instant};

        let db = Arc::new(DB::open("group_commit", options::for_test()).unwrap());
        let writers = 8;

        let (core, barrier) = db.enter_barrier();
        drop(core);
        let handles: Vec<_> = (0..writers)
            .map(|t| {
                let db = Arc::clone(&db);
                thread::spawn(move || db.put(format!("g{t}").as_bytes(), b"x").unwrap())
            })
            .collect();

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut core = db.core.lock();
        while core.writers.len() < writers + 1 {
            assert!(Instant::now() < deadline, "writers did not queue up");
            drop(core);
            thread::sleep(Duration::from_millis(1));
            core = db.core.lock();
        }
        db.leave_barrier(core, &barrier);
        for h in handles {
            h.join().expect("writer thread panicked");
        }

        assert_eq!(db.core.lock().grouped_commits, 1);
        assert_eq!(db.vset.read().last_sequence().get(), writers as u64);
        for t in 0..writers {
            assert_eq!(
                db.get(format!("g{t}").as_bytes()).as_deref(),
                Some(&b"x"[..])
            );
        }
    }

    // A sync write interleaved with concurrent non-sync writes must still succeed and be
    // durable-ordered. build_batch_group must never fold a sync follower into a non-sync leader's
    // group; this asserts correctness and completion under that mix.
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
                    let k = format!("a{t}-{i:05}");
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
                    let k = format!("s-{i:05}");
                    wb.put(k.as_bytes(), b"sync");
                    db.write(wb, true).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().expect("thread panicked");
        }

        for i in 0..150u64 {
            let k = format!("s-{i:05}");
            assert_eq!(
                db.get(k.as_bytes()).as_deref(),
                Some(&b"sync"[..]),
                "missing {k}"
            );
        }
        for t in 0..3u64 {
            for i in 0..150u64 {
                let k = format!("a{t}-{i:05}");
                assert_eq!(
                    db.get(k.as_bytes()).as_deref(),
                    Some(&b"async"[..]),
                    "missing {k}"
                );
            }
        }
    }

    // Writes proceed WHILE background compaction runs. With a tiny write buffer, a burst of
    // puts rotates many memtables into L0 and keeps the background thread busy compacting. Because
    // the background thread releases the core lock across its file I/O, foreground puts must keep
    // making progress and the whole burst must finish well within a generous timeout (no unbounded
    // stall / deadlock).
    #[test]
    fn test_db_impl_writes_during_bg_compaction() {
        use std::time::{Duration, Instant};

        let mut opt = options::for_test();
        opt.write_buffer_size = 64; // rotate very frequently -> lots of L0 flushes + compactions
        let db = DB::open("writes_during_bg", opt).unwrap();

        let n = 400u64;
        let start = Instant::now();
        for i in 0..n {
            let k = format!("k{i:06}");
            db.put(k.as_bytes(), b"v").unwrap();
            // No single put should block anywhere near this long; if compaction stalled writers by
            // holding the core lock across I/O, this would blow up.
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "writes stalled behind background compaction"
            );
        }

        // Everything is still readable.
        for i in 0..n {
            let k = format!("k{i:06}");
            assert_eq!(
                db.get(k.as_bytes()).as_deref(),
                Some(&b"v"[..]),
                "missing {k}"
            );
        }
    }

    // A latched background error makes the next write fail fast. The latch is injected directly
    // (there is no clean I/O-failure hook in the mem env), then put() is asserted to return that
    // error rather than succeeding or hanging.
    #[test]
    fn test_db_impl_bg_error_fails_writes() {
        let db = DB::open("bg_error_latch", options::for_test()).unwrap();
        db.put(b"before", b"ok").unwrap();

        // Latch a background error directly (test-only; same field record_background_error sets).
        {
            let mut core = db.core.lock();
            core.bg_error = Some(Status::new(StatusCode::IOError, "injected bg failure"));
        }

        // The next write must fail fast with the latched error.
        let r = db.put(b"after", b"nope");
        assert!(r.is_err(), "write should fail fast on latched bg_error");
        assert_eq!(r.unwrap_err().code, StatusCode::IOError);
    }

    #[test]
    fn test_db_impl_bg_error_skips_obsolete_file_deletion() {
        let (db, opt) = build_db();
        // A table the in-memory version doesn't know, as when a failed log_and_apply may still
        // have made the edit adding it durable.
        let table = Path::new("db").join("000500.ldb");
        opt.env.open_writable_file(&table).unwrap();

        let mut core = db.core.lock();
        core.bg_error = Some(Status::new(StatusCode::IOError, "injected bg failure"));
        db.delete_obsolete_files(&core).unwrap();
        assert!(opt.env.exists(&table).unwrap());
    }

    /// An Env whose writable files fail `sync` while `armed` is set.
    mod sync_fault {
        use super::*;
        use crate::env::RandomAccess;
        use std::io::{Read, Write};
        use std::path::PathBuf;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct SyncFaultFile {
            inner: Box<dyn WritableFile + Send + Sync>,
            armed: Arc<AtomicBool>,
        }
        impl Write for SyncFaultFile {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.inner.write(buf)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                self.inner.flush()
            }
        }
        impl WritableFile for SyncFaultFile {
            fn sync(&mut self) -> Result<()> {
                if self.armed.load(Ordering::SeqCst) {
                    return err(StatusCode::IOError, "injected WAL sync fault");
                }
                self.inner.sync()
            }
        }

        pub(super) struct SyncFaultEnv {
            pub(super) inner: Arc<dyn Env + Send + Sync>,
            pub(super) armed: Arc<AtomicBool>,
        }
        impl Env for SyncFaultEnv {
            fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
                self.inner.open_sequential_file(p)
            }
            fn open_random_access_file(
                &self,
                p: &Path,
            ) -> Result<Box<dyn RandomAccess + Send + Sync>> {
                self.inner.open_random_access_file(p)
            }
            fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
                let f = self.inner.open_writable_file(p)?;
                Ok(Box::new(SyncFaultFile {
                    inner: f,
                    armed: self.armed.clone(),
                }))
            }
            fn open_appendable_file(
                &self,
                p: &Path,
            ) -> Result<Box<dyn WritableFile + Send + Sync>> {
                let f = self.inner.open_appendable_file(p)?;
                Ok(Box::new(SyncFaultFile {
                    inner: f,
                    armed: self.armed.clone(),
                }))
            }
            fn exists(&self, p: &Path) -> Result<bool> {
                self.inner.exists(p)
            }
            fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
                self.inner.children(p)
            }
            fn size_of(&self, p: &Path) -> Result<usize> {
                self.inner.size_of(p)
            }
            fn delete(&self, p: &Path) -> Result<()> {
                self.inner.delete(p)
            }
            fn mkdir(&self, p: &Path) -> Result<()> {
                self.inner.mkdir(p)
            }
            fn rmdir(&self, p: &Path) -> Result<()> {
                self.inner.rmdir(p)
            }
            fn rename(&self, a: &Path, b: &Path) -> Result<()> {
                self.inner.rename(a, b)
            }
            fn sync_directory(&self, p: &Path) -> Result<()> {
                self.inner.sync_directory(p)
            }
            fn lock(&self, p: &Path) -> Result<FileLock> {
                self.inner.lock(p)
            }
            fn unlock(&self, l: FileLock) -> Result<()> {
                self.inner.unlock(l)
            }
            fn new_logger(&self, p: &Path) -> Result<Logger> {
                self.inner.new_logger(p)
            }
            fn micros(&self) -> u64 {
                self.inner.micros()
            }
            fn sleep_for(&self, d: std::time::Duration) {
                self.inner.sleep_for(d);
            }
        }
    }

    // A WAL fsync failure leaves the on-disk log state indeterminate (the just-appended record may
    // or may not survive a reopen). Like the original -- which latches a background error on a
    // failed WAL sync -- it must POISON the DB:
    // the failing sync write returns an error AND every subsequent write fails fast on the latched
    // bg_error, even after the underlying fault clears. Injected through a wrapper Env whose
    // WritableFile::sync() fails while armed.
    #[test]
    fn test_db_impl_wal_sync_failure_poisons_db() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use sync_fault::SyncFaultEnv;

        let armed = Arc::new(AtomicBool::new(false));
        let mut opt = options::for_test();
        opt.env = Arc::new(SyncFaultEnv {
            inner: Arc::new(MemEnv::new()),
            armed: armed.clone(),
        });
        let db = DB::open("wal_sync_fault", opt).unwrap();

        // A sync write succeeds while the fault is disarmed.
        let mut wb = WriteBatch::new();
        wb.put(b"a", b"1");
        db.write(wb, true).unwrap();

        // Arm the fault: the next sync write's WAL fsync fails, so the write returns an error.
        armed.store(true, Ordering::SeqCst);
        let mut wb = WriteBatch::new();
        wb.put(b"b", b"2");
        let r = db.write(wb, true);
        assert!(
            r.is_err(),
            "a sync write must fail when the WAL fsync fails"
        );
        assert_eq!(r.unwrap_err().code, StatusCode::IOError);

        // Disarm the fault -- sync() would now succeed -- but the DB must STAY poisoned: a WAL sync
        // failure latches bg_error, so every later write (even a non-sync one) fails fast.
        armed.store(false, Ordering::SeqCst);
        let mut wb = WriteBatch::new();
        wb.put(b"c", b"3");
        let r2 = db.write(wb, false);
        assert!(
            r2.is_err(),
            "DB must stay poisoned after a WAL sync failure (bg_error latched)"
        );
        assert_eq!(r2.unwrap_err().code, StatusCode::IOError);
    }

    // Dropping the DB while background compaction work is pending/active must not hang. This fills
    // aggressively to keep the background thread busy, then drops immediately. The drop joins the
    // background thread, which re-checks shutting_down after every wait and inside long
    // compactions, so the join returns promptly. A watchdog thread bounds the whole test.
    #[test]
    fn test_db_impl_drop_during_bg_compaction_no_hang() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (tx, rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let mut opt = options::for_test();
            opt.write_buffer_size = 64;
            let db = DB::open("drop_during_bg", opt).unwrap();
            for i in 0..300u64 {
                let k = format!("k{i:06}");
                db.put(k.as_bytes(), b"v").unwrap();
            }
            // Drop immediately while compaction is very likely still scheduled/running.
            drop(db);
            let _ = tx.send(());
        });

        // The drop (and thus the background-thread join) must complete promptly.
        rx.recv_timeout(Duration::from_secs(60))
            .expect("Drop hung waiting for the background compaction thread");
        worker.join().expect("worker thread panicked");
    }

    // flush() pushes the current memtable all the way down to an L0 SSTable and waits for the
    // background thread to complete that flush. Afterwards the memtable is empty, no immutable
    // memtable is pending, and at least one on-disk table file exists holding the data.
    #[test]
    fn test_db_impl_flush_moves_memtable_to_l0() {
        let db = DB::open("flush_to_l0", options::for_test()).unwrap();

        for i in 0..20u64 {
            let k = format!("fk{i:04}");
            db.put(k.as_bytes(), b"v").unwrap();
        }
        // Data is in the memtable, not yet on disk.
        assert!(db.core.lock().mem.len() > 0);

        db.flush().unwrap();

        // The memtable has been drained to L0 and no imm is pending.
        assert_eq!(0, db.core.lock().mem.len());
        assert!(db.core.lock().imm.is_none());

        // At least one SSTable file exists on disk now.
        let table_files = db
            .opt
            .env
            .children(Path::new("flush_to_l0"))
            .unwrap()
            .into_iter()
            .filter(|f| matches!(parse_file_name(f), Ok(ParsedName::Table(_))))
            .count();
        assert!(table_files >= 1, "flush did not produce an SSTable");

        // And the data is still readable (now from the table).
        for i in 0..20u64 {
            let k = format!("fk{i:04}");
            assert_eq!(
                db.get(k.as_bytes()).as_deref(),
                Some(&b"v"[..]),
                "missing {k}"
            );
        }
    }

    // ---- CompactionMode: Inline ----------------------------------------------------------------

    fn inline_opts() -> Options {
        let mut opt = options::for_test();
        opt.compaction_mode = CompactionMode::Inline;
        opt
    }

    fn manual_opts() -> Options {
        let mut opt = options::for_test();
        opt.compaction_mode = CompactionMode::Manual;
        opt
    }

    // Inline mode spawns NO background thread, yet a heavy write workload (tiny write buffer, like
    // test_db_impl_l0_backpressure_keeps_l0_bounded) completes with L0 kept bounded by inline
    // compaction, and every write is readable. The compaction runs synchronously on the writer's
    // own thread.
    #[test]
    fn test_db_impl_inline_no_thread_and_l0_bounded() {
        let mut opt = inline_opts();
        opt.write_buffer_size = 32;
        let db = DB::open("inline_l0", opt).unwrap();
        // No background thread was spawned.
        assert!(
            db.bg_thread.lock().is_none(),
            "Inline mode must not spawn a thread"
        );

        let n = 200;
        for i in 0..n {
            let k = format!("key{i:04}");
            db.put(k.as_bytes(), b"value").unwrap();
            let l0 = db.current().read().num_level_files(Level::ZERO);
            assert!(
                l0 <= L0_STOP_WRITES_TRIGGER + 1,
                "L0 grew unbounded in Inline mode: {l0} files"
            );
        }
        for i in 0..n {
            let k = format!("key{i:04}");
            assert_eq!(
                db.get(k.as_bytes()).as_deref(),
                Some(&b"value"[..]),
                "missing key {k}"
            );
        }
    }

    // Inline mode: flush(), compact_range(), maybe_compact() and reopen all work end to end without
    // a background thread.
    #[test]
    fn test_db_impl_inline_flush_compact_reopen() {
        let opt = inline_opts();
        {
            let db = DB::open("inline_frc", opt.clone()).unwrap();
            assert!(db.bg_thread.lock().is_none());
            for i in 0..50u64 {
                let k = format!("k{i:04}");
                db.put(k.as_bytes(), b"v1").unwrap();
            }
            db.flush().unwrap();
            // After an inline flush, imm is drained and the memtable is empty.
            assert_eq!(0, db.core.lock().mem.len());
            assert!(db.core.lock().imm.is_none());

            db.put(b"zzz", b"late").unwrap();
            db.compact_range(Some(&b"k0000"[..]), Some(&b"k0049"[..]))
                .unwrap();
            // maybe_compact runs to quiescence inline.
            db.maybe_compact().unwrap();
            assert!(!db.vset.read().needs_compaction());

            for i in 0..50u64 {
                let k = format!("k{i:04}");
                assert_eq!(db.get(k.as_bytes()).as_deref(), Some(&b"v1"[..]));
            }
            assert_eq!(db.get(b"zzz").as_deref(), Some(&b"late"[..]));
        }
        // Reopen (also Inline) and confirm everything persisted.
        {
            let db = DB::open("inline_frc", opt).unwrap();
            assert!(db.bg_thread.lock().is_none());
            for i in 0..50u64 {
                let k = format!("k{i:04}");
                assert_eq!(db.get(k.as_bytes()).as_deref(), Some(&b"v1"[..]));
            }
            assert_eq!(db.get(b"zzz").as_deref(), Some(&b"late"[..]));
        }
    }

    // Inline mode: a compaction error latched into bg_error surfaces to the next write (same
    // fail-fast semantics as Background), proving the latch is honored without a thread.
    #[test]
    fn test_db_impl_inline_bg_error_fails_writes() {
        let db = DB::open("inline_bg_error", inline_opts()).unwrap();
        db.put(b"before", b"ok").unwrap();
        {
            let mut core = db.core.lock();
            core.bg_error = Some(Status::new(StatusCode::IOError, "injected inline failure"));
        }
        let r = db.put(b"after", b"nope");
        assert!(r.is_err(), "write should fail fast on latched bg_error");
        assert_eq!(r.unwrap_err().code, StatusCode::IOError);
        // maybe_compact also surfaces the latched error.
        assert!(db.maybe_compact().is_err());
    }

    // ---- CompactionMode: Manual ----------------------------------------------------------------

    // Manual mode: automatic level compaction NEVER runs, so a heavy write workload lets L0 grow
    // past the stop trigger WITHOUT stalling. Reads stay correct throughout. Then maybe_compact()
    // drains the backlog (L0 drops, needs_compaction clears) and the data is intact.
    #[test]
    fn test_db_impl_manual_l0_grows_then_drains() {
        let mut opt = manual_opts();
        opt.write_buffer_size = 32;
        let db = DB::open("manual_l0", opt).unwrap();
        assert!(
            db.bg_thread.lock().is_none(),
            "Manual mode must not spawn a thread"
        );

        // A small key pool written over and over: every flushed memtable OVERLAPS the previous L0
        // files (same user keys), so each flush is forced into L0 rather than pushed to a deeper
        // level. In Manual mode nothing compacts these away, so L0 grows past the stop trigger
        // WITHOUT any write ever stalling.
        let pool: &[&[u8]] = &[b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"];
        let n = 300;
        for i in 0..n {
            let k = pool[i % pool.len()];
            let v = format!("v{i:04}");
            db.put(k, v.as_bytes()).unwrap();
        }
        // L0 was allowed to grow past the stop trigger (no throttling in Manual mode).
        let l0_before = db.current().read().num_level_files(Level::ZERO);
        assert!(
            l0_before > L0_STOP_WRITES_TRIGGER,
            "expected L0 to exceed the stop trigger in Manual mode, got {l0_before}"
        );
        // Reads are correct despite the large L0: each key holds its last-written value.
        let last: std::collections::HashMap<&[u8], String> = {
            let mut m = std::collections::HashMap::new();
            for i in 0..n {
                m.insert(pool[i % pool.len()], format!("v{i:04}"));
            }
            m
        };
        for (k, v) in &last {
            assert_eq!(db.get(k).as_deref(), Some(v.as_bytes()));
        }

        // The user drives compaction to quiescence.
        db.maybe_compact().unwrap();
        assert!(!db.vset.read().needs_compaction());
        let l0_after = db.current().read().num_level_files(Level::ZERO);
        assert!(
            l0_after < l0_before,
            "maybe_compact should have reduced L0: {l0_before} -> {l0_after}"
        );
        // Data still intact after the drain.
        for (k, v) in &last {
            assert_eq!(db.get(k).as_deref(), Some(v.as_bytes()));
        }
    }

    // Writes enough distinct keys in Manual mode that an L0 compaction has far more than one
    // budget slice of entries to merge. Returns the expected value of every key.
    fn manual_step_backlog(db: &DB) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut expected = vec![];
        for round in 0..20 {
            for k in 0..200 {
                let key = format!("key{k:05}").into_bytes();
                let value = format!("v{round}-{k}").into_bytes();
                db.put(&key, &value).unwrap();
                if round == 19 {
                    expected.push((key, value));
                }
            }
            db.flush().unwrap();
        }
        assert!(db.current().read().num_level_files(Level::ZERO) > L0_STOP_WRITES_TRIGGER);
        expected
    }

    // Manual mode: compact_step with a zero budget pauses every merge after a few entries and
    // resumes it on the next call, so the backlog drains over many calls with the data intact
    // throughout.
    #[test]
    fn test_db_impl_manual_compact_step_drains_incrementally() {
        let db = DB::open("manual_step", manual_opts()).unwrap();
        let expected = manual_step_backlog(&db);
        let l0_before = db.current().read().num_level_files(Level::ZERO);

        let mut steps = 0;
        while db.compact_step(Duration::ZERO).unwrap() {
            steps += 1;
            assert!(steps < 100_000, "compact_step never reached quiescence");
            if steps % 7 == 0 {
                let (key, value) = &expected[steps % expected.len()];
                assert_eq!(db.get(key).as_deref(), Some(value.as_slice()));
            }
        }
        assert!(
            steps > 1,
            "a zero budget should have split the merge, took {steps} steps"
        );
        assert!(db.core.lock().parked.is_none());
        assert!(!db.vset.read().needs_compaction());
        assert!(db.current().read().num_level_files(Level::ZERO) < l0_before);
        assert!(!db.compact_step(Duration::ZERO).unwrap());

        for (key, value) in &expected {
            assert_eq!(db.get(key).as_deref(), Some(value.as_slice()));
        }
    }

    // A compaction paused by compact_step is finished by maybe_compact before it picks anything
    // else, and the database reopens with every value intact.
    #[test]
    fn test_db_impl_manual_maybe_compact_finishes_paused_step() {
        let mut opt = manual_opts();
        opt.env = Arc::new(MemEnv::new());
        let db = DB::open("manual_step_finish", opt.clone()).unwrap();
        let expected = manual_step_backlog(&db);

        assert!(db.compact_step(Duration::ZERO).unwrap());
        assert!(
            db.core.lock().parked.is_some(),
            "a zero budget should leave the merge paused"
        );

        db.maybe_compact().unwrap();
        assert!(db.core.lock().parked.is_none());
        assert!(!db.vset.read().needs_compaction());
        for (key, value) in &expected {
            assert_eq!(db.get(key).as_deref(), Some(value.as_slice()));
        }

        drop(db);
        let db = DB::open("manual_step_finish", opt).unwrap();
        for (key, value) in &expected {
            assert_eq!(db.get(key).as_deref(), Some(value.as_slice()));
        }
    }

    // Manual mode: compact_range runs inline, and reopen works.
    #[test]
    fn test_db_impl_manual_compact_range_and_reopen() {
        let opt = manual_opts();
        {
            let db = DB::open("manual_cr", opt.clone()).unwrap();
            for i in 0..40u64 {
                let k = format!("m{i:04}");
                db.put(k.as_bytes(), b"v").unwrap();
            }
            db.compact_range(Some(&b"m0000"[..]), Some(&b"m0039"[..]))
                .unwrap();
            for i in 0..40u64 {
                let k = format!("m{i:04}");
                assert_eq!(db.get(k.as_bytes()).as_deref(), Some(&b"v"[..]));
            }
        }
        {
            let db = DB::open("manual_cr", opt).unwrap();
            assert!(db.bg_thread.lock().is_none());
            for i in 0..40u64 {
                let k = format!("m{i:04}");
                assert_eq!(db.get(k.as_bytes()).as_deref(), Some(&b"v"[..]));
            }
        }
    }

    // ---- maybe_compact in Background mode -----------------------------------------------------

    // maybe_compact in Background mode schedules + waits for quiescence without racing the bg
    // thread. Run it concurrently with a bounded burst of writes; it must return once the DB is
    // quiescent, and all data must be present. Bounded by a watchdog via the harness timeout.
    #[test]
    fn test_db_impl_maybe_compact_background_quiescence() {
        use std::thread;

        let mut opt = options::for_test(); // default = Background
        opt.write_buffer_size = 64;
        let db = Arc::new(DB::open("maybe_compact_bg", opt).unwrap());
        assert!(
            db.bg_thread.lock().is_some(),
            "default mode spawns a thread"
        );

        let writer = {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for i in 0..300u64 {
                    let k = format!("k{i:06}");
                    db.put(k.as_bytes(), b"v").unwrap();
                }
            })
        };
        // Call maybe_compact a few times concurrently with writes; each must return.
        for _ in 0..3 {
            db.maybe_compact().unwrap();
        }
        writer.join().expect("writer panicked");
        // Final drain to full quiescence.
        db.maybe_compact().unwrap();
        {
            let core = db.core.lock();
            assert!(!core.bg_scheduled);
            assert!(core.imm.is_none());
        }
        assert!(!db.vset.read().needs_compaction());

        for i in 0..300u64 {
            let k = format!("k{i:06}");
            assert_eq!(
                db.get(k.as_bytes()).as_deref(),
                Some(&b"v"[..]),
                "missing {k}"
            );
        }
    }

    // ---- concurrent compact_range() in Background mode ----------------------------------------

    // REGRESSION (now fixed): two concurrent compact_range() calls in Background mode share a
    // single `DbCore::manual` slot. The old code blindly overwrote it on install and blindly
    // cleared it on exit, so a second caller could clobber `core.manual` with its own request
    // before the background thread serviced the first one; the first caller's wait loop then
    // observed the SECOND request's `done` flag and returned `Ok(())` even though its own range was
    // never compacted. The fix mirrors the original: a caller WAITS until the slot is
    // idle before installing, stamps its request with a unique `id`, and only clears the slot when
    // it still holds THAT request (request-identity check). This serializes concurrent callers so
    // every requested range is fully compacted.
    //
    // Uses the standard `build_db()` fixture (2 overlapping L0 files spanning "aaa".."bba", plus
    // L1/L2 files further out) and fires two compact_range() calls from a Barrier: one covering
    // the L0 range, one covering a disjoint L1-only range ("daa".."dba", which never touches L0).
    // Both calls must return Ok AND both ranges must be fully compacted, so L0 ends empty. Because
    // the fix serializes the two requests (whichever installs first runs to completion before the
    // other installs), the outcome is the same under every interleaving -- the test is
    // deterministic.
    #[test]
    fn test_db_impl_concurrent_compact_range_background() {
        use std::sync::Barrier;
        use std::thread;

        let (db, _opt) = build_db();
        assert!(
            db.bg_thread.lock().is_some(),
            "build_db uses Background mode"
        );
        assert_eq!(
            2,
            db.vset.read().current().read().num_level_files(Level::ZERO),
            "fixture should start with exactly the 2 known L0 files"
        );

        let db = Arc::new(db);
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        // Range A overlaps both L0 files; Range B is disjoint, L1-only (see make_version()).
        for (lo, hi) in [(&b"aaa"[..], &b"bba"[..]), (&b"daa"[..], &b"dba"[..])] {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                db.compact_range(Some(lo), Some(hi))
            }));
        }
        for h in handles {
            h.join().expect("compact_range thread panicked").unwrap();
        }

        assert_eq!(
            0,
            db.vset.read().current().read().num_level_files(Level::ZERO),
            "both compact_range calls reported success, but the L0-overlapping range's files \
             were never compacted away -- core.manual was clobbered by the concurrent caller"
        );
    }

    // Filename construction for this module's private log_file_name/lock_file_name helpers;
    // manifest/temp/CURRENT are covered in version_set.rs, table/legacy-sst in table_cache.rs.
    #[test]
    fn test_cpp_port_filename_construction_log_lock() {
        use crate::util::types::{ParsedName, parse_file_name};

        let fname = log_file_name(Path::new("foo"), FileNum::of(192));
        assert_eq!(fname.parent().unwrap(), Path::new("foo"));
        let parsed = parse_file_name(fname.file_name().unwrap()).unwrap();
        assert_eq!(parsed, ParsedName::Log(FileNum::of(192)));

        let fname = lock_file_name(Path::new("foo"));
        assert_eq!(fname.parent().unwrap(), Path::new("foo"));
        let parsed = parse_file_name(fname.file_name().unwrap()).unwrap();
        assert_eq!(parsed, ParsedName::Lock);
    }
}

#[cfg(test)]
mod compaction_tests;
