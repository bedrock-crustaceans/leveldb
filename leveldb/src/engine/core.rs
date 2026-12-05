use crate::cursor::Page;
use crate::engine::close::{Closing, closed_status};
use crate::engine::compact::Compact;
use crate::engine::flush::Flush;
use crate::engine::io::{BufferPool, FileScript, IoGate, IoId, IoRequest, IoResult, Syncs};
use crate::engine::manifest::ManifestCommit;
use crate::engine::manual::Manual;
use crate::engine::memtable::{LookupResult, MemTable};
use crate::engine::memtables::Memtables;
use crate::engine::needs::Reads;
use crate::engine::open::Open;
use crate::engine::snapshot::{Snapshot, SnapshotList};
use crate::engine::work::{JobReport, WorkId};
use crate::engine::write_batch::WriteBatch;
use crate::log::LogWriter;
use crate::options::{Durability, Options, ReadOptions};
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::key_types::LookupKey;
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::Versions;
use crate::versions::filename::ParsedName;
use crate::versions::level::{Level, PerLevel};

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Identifies a [`Request`] so its [`Output::Done`] can be matched to it. The caller picks the
/// ids; the engine only echoes them back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OpId(pub u64);

/// Identifies an iterator opened by [`Request::NewIterator`], assigned by the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IterId(pub u64);

/// The most entries one [`IterStep::Next`] or [`IterStep::Prev`] returns, so a step stays bounded.
pub const MAX_STEP_ENTRIES: usize = 4096;

/// A movement of an iterator, carried by [`Request::Iter`]. A seek is answered with a
/// [`Response::Entry`] holding the entry the iterator then points at, or `None` if it points at
/// none. [`IterStep::Next`] and [`IterStep::Prev`] are answered with a [`Response::Entries`].
#[derive(Debug)]
pub enum IterStep {
    /// Moves to the first entry.
    SeekFirst,
    /// Moves to the last entry.
    SeekLast,
    /// Moves to the first entry whose key is at or after the given key.
    Seek(Vec<u8>),
    /// Moves forward over up to `max_entries` entries (at least one, at most
    /// [`MAX_STEP_ENTRIES`]) and returns them, the first being the entry after the one the
    /// iterator points at. It stops after the entry that brings the total of key and value bytes
    /// to `max_bytes`, and when the data runs out. The iterator then points at the last entry
    /// returned, or at none if it ran out.
    Next {
        /// The most entries to return.
        max_entries: usize,
        /// The number of key and value bytes after which no more entries are added.
        max_bytes: usize,
    },
    /// Like [`IterStep::Next`], moving backward.
    Prev {
        /// The most entries to return.
        max_entries: usize,
        /// The number of key and value bytes after which no more entries are added.
        max_bytes: usize,
    },
}

/// An operation submitted with [`Input::Request`]. Requests that arrive before the engine has
/// finished opening wait until [`Output::Ready`], and all fail with the open error if it failed.
#[derive(Debug)]
pub enum Request {
    /// Applies a batch atomically. Answered with [`Response::Written`] once it is logged, and
    /// synced to disk first if `sync` is set. Writes are applied in the order submitted. Fails at
    /// once with [`ErrorKind::Busy`] while more than
    /// [`Options::max_queued_write_bytes`](crate::Options::max_queued_write_bytes) of writes
    /// wait to be applied.
    Write {
        /// The operations to apply.
        batch: WriteBatch,
        /// Whether to sync the write-ahead log before answering.
        sync: bool,
    },
    /// Reads the value of a key, answered with [`Response::Value`]. `None` means the key is
    /// absent or deleted.
    Get {
        /// The key to look up.
        key: Vec<u8>,
        /// The snapshot to read as of, or `None` to read the latest data. A snapshot taken from
        /// another database is rejected.
        snapshot: Option<Snapshot>,
        /// How to read.
        options: ReadOptions,
    },
    /// Takes a snapshot of the current state, answered with [`Response::Snapshot`].
    GetSnapshot {
        /// How to read.
        options: ReadOptions,
    },
    /// Opens an iterator, answered with [`Response::Iterator`]. It sees the data as of its
    /// snapshot, or as of now if there is none, and points at no entry until it is moved.
    ///
    /// With bounds the iterator only ever yields keys in `[lower, upper)`: seeks and movements
    /// are clamped to them, and it stops at the first key outside instead of reading on, so
    /// tables that hold only keys beyond a bound are not opened.
    NewIterator {
        /// The snapshot to iterate as of, or `None` for the latest data.
        snapshot: Option<Snapshot>,
        /// The first key the iterator yields, or `None` for no lower bound.
        lower: Option<Vec<u8>>,
        /// The first key the iterator does not yield, or `None` for no upper bound.
        upper: Option<Vec<u8>>,
        /// How to read.
        options: ReadOptions,
    },
    /// Moves an iterator, answered with [`Response::Entry`] or [`Response::Entries`]. Fails if the iterator does not
    /// exist or already has a step in flight. Once a step fails, the iterator is stopped: every later step, seeks
    /// included, fails with the same error. Close it and open a new one.
    Iter {
        /// The iterator to move.
        id: IterId,
        /// The movement to make.
        step: IterStep,
    },
    /// Closes an iterator, answered with [`Response::Closed`]. An unknown id is ignored.
    CloseIterator(IterId),
    /// Gives a snapshot back, answered with [`Response::Released`]. Call it once for each
    /// [`Request::GetSnapshot`] answered, when nothing reads as of it any more; until then
    /// compactions keep the versions it sees. A snapshot of another database, or one already
    /// given back, is ignored.
    ReleaseSnapshot(Snapshot),
    /// Cancels a read, answered with [`Response::Cancelled`] whether or not there was anything to
    /// cancel. A [`Request::Get`], [`Request::GetSnapshot`] or [`Request::NewIterator`] that is
    /// waiting for pending writes, or a [`Request::Get`], [`Request::ApproximateSizes`] or
    /// [`Request::Iter`] whose storage reads are in flight, is answered at once with
    /// [`ErrorKind::Cancelled`] and never answered again, even when the storage reads finish.
    /// Cancelling an iterator step is destructive: it closes the whole iterator, because the
    /// step has left it half-way, and later steps fail with `InvalidArgument`. An operation that
    /// was already answered, and any other kind of request, is left alone.
    Cancel(OpId),
    /// Closes the database, answered with [`Response::Closed`] once the database lock is
    /// released.
    ///
    /// The engine stops accepting requests, which fail with [`ErrorKind::Closed`]. Writes it
    /// already accepted, in flight or queued, complete normally without the slowdown delay; only
    /// a queued write stalled on a full level 0 (or, without `flush`, on a full memtable) fails
    /// with [`ErrorKind::Closed`] together with the writes behind it, since a close does not
    /// wait for a compaction. Waiting [`Request::WaitIdle`], manual compactions and iterator
    /// steps fail with [`ErrorKind::Closed`], and so do [`Request::Flush`] requests unless
    /// `flush` is set. With
    /// `flush` the memtable is first written to a table and committed, and the answer is that
    /// flush's error if it fails. The engine then waits for the storage requests in flight,
    /// ignores the result of a running job, and only then releases the lock. Nothing is
    /// requested from the caller after the lock is released. Closing a database that is still
    /// opening stops the open at its next completion: requests queued behind the open fail with
    /// [`ErrorKind::Closed`], [`Output::Ready`] reports the same error, a running recovery job is
    /// abandoned, the lock is released if it was taken, and what the open had not yet logged stays
    /// in the log files for the next open. Writes queued during an open are refused with
    /// [`ErrorKind::Busy`] past [`Options::max_queued_write_bytes`](crate::Options::max_queued_write_bytes).
    Close {
        /// Whether to write the memtable to a table before closing. Without it the log keeps the
        /// unflushed writes recoverable.
        flush: bool,
    },
    /// Writes the contents of the memtable to a table, answered with [`Response::Flushed`] once
    /// everything written before the request is in tables.
    Flush,
    /// Compacts the keys from `from` to `to` through every level, answered with
    /// [`Response::Compacted`]. Requests are served one at a time.
    CompactRange {
        /// The first key of the range, or `None` for the start of the database.
        from: Option<Vec<u8>>,
        /// The last key of the range, or `None` for the end of the database.
        to: Option<Vec<u8>>,
    },
    /// Reads a `leveldb.` property by name, answered with [`Response::Property`].
    Property(String),
    /// Waits until no compaction is pending, answered with [`Response::Idle`].
    WaitIdle,
    /// Estimates the file space used by each `(start, limit)` key range, answered with
    /// [`Response::Sizes`] in the same order.
    ApproximateSizes(Vec<(Vec<u8>, Vec<u8>)>),
}

/// The successful answer to a [`Request`], delivered by [`Output::Done`].
#[derive(Debug)]
pub enum Response {
    /// The answer to [`Request::Write`].
    Written,
    /// The answer to [`Request::Get`]: the value, or `None` if the key is absent or deleted.
    Value(Option<Vec<u8>>),
    /// The answer to [`Request::GetSnapshot`].
    Snapshot(Snapshot),
    /// The answer to [`Request::NewIterator`]: the id of the new iterator.
    Iterator(IterId),
    /// The answer to [`Request::Iter`]: the key and value the iterator points at, or `None` if
    /// it points at no entry.
    Entry(Option<(Vec<u8>, Vec<u8>)>),
    /// The answer to [`IterStep::Next`] and [`IterStep::Prev`]: the entries moved over, in the
    /// order of the movement, at least one unless the page is `exhausted`, which says the
    /// iterator ran out of entries (it then points at none).
    Entries(Page),
    /// The answer to [`Request::Close`] and [`Request::CloseIterator`].
    Closed,
    /// The answer to [`Request::ReleaseSnapshot`].
    Released,
    /// The answer to [`Request::Cancel`].
    Cancelled,
    /// The answer to [`Request::Flush`].
    Flushed,
    /// The answer to [`Request::CompactRange`].
    Compacted,
    /// The answer to [`Request::WaitIdle`].
    Idle,
    /// The answer to [`Request::ApproximateSizes`]: one size in bytes per range.
    Sizes(Vec<u64>),
    /// The answer to [`Request::Property`]: the value, or `None` for an unknown property.
    Property(Option<String>),
}

impl PartialEq for Response {
    fn eq(&self, other: &Response) -> bool {
        match (self, other) {
            (Response::Written, Response::Written)
            | (Response::Cancelled, Response::Cancelled)
            | (Response::Closed, Response::Closed)
            | (Response::Released, Response::Released)
            | (Response::Flushed, Response::Flushed)
            | (Response::Compacted, Response::Compacted)
            | (Response::Idle, Response::Idle) => true,
            (Response::Property(a), Response::Property(b)) => a == b,
            (Response::Sizes(a), Response::Sizes(b)) => a == b,
            (Response::Value(a), Response::Value(b)) => a == b,
            (Response::Snapshot(a), Response::Snapshot(b)) => a.sequence() == b.sequence(),
            (Response::Iterator(a), Response::Iterator(b)) => a == b,
            (Response::Entry(a), Response::Entry(b)) => a == b,
            (Response::Entries(a), Response::Entries(b)) => a == b,
            _ => false,
        }
    }
}

/// A message to the engine, passed to [`Engine::handle`].
#[derive(Debug)]
pub enum Input {
    /// Submits a [`Request`] under an id of the caller's choosing.
    Request(OpId, Request),
    /// Reports the result of the [`Output::Io`] that carried the same I/O id. Report each id once;
    /// a second completion, or one for an id never issued, is ignored and logged as a warning.
    Completed(IoId, IoResult),
    /// Reports what the [`Job`](crate::engine::Job) that came with the same [`WorkId`] in an
    /// [`Output::Work`] produced or needs: a streamed table, a wait for data, or its final output,
    /// see [`JobReport`]. Send a job's reports in the order it produced them. The engine writes
    /// each table at once and commits a compaction only after the job is done and every table is
    /// on disk. A report for a job the engine has abandoned is ignored silently, and one for a job
    /// it never handed out or already finished is ignored and logged as a warning.
    Work(WorkId, JobReport),
    /// Tells the engine the time has come to look at its [`Engine::deadline`]. The engine
    /// compares the `now` passed to [`Engine::handle`] with its own deadline, so a tick that
    /// arrives early, twice, or after the deadline was cleared does nothing.
    Tick,
}

/// A message from the engine, taken with [`Engine::poll`].
#[derive(Debug)]
pub enum Output {
    /// Asks the caller to carry out a file operation and report it with [`Input::Completed`].
    Io(IoId, IoRequest),
    /// The open finished: `Ok` if the database is ready, or the error that stopped it.
    Ready(Result<()>),
    /// The result of the [`Request`] submitted under the given id.
    Done(OpId, Result<Response>),
    /// Hands the caller a [`Job`](crate::engine::Job) to run anywhere, in slices or until it
    /// waits, and to report with [`Input::Work`]. A job that reports
    /// [`JobReport::Wait`](crate::engine::JobReport::Wait) because it needs data comes back here
    /// under the same id. The database makes no progress on the flush or compaction that waits
    /// for it until then, unless an [`Output::Abandon`] cancels it.
    Work(WorkId, crate::engine::Job),
    /// The engine no longer wants the result of the job it handed out under this id: the database
    /// closed without flushing, failed, or dropped a compaction. Stop stepping it and drop it,
    /// and drop what you queued of it. It may name a job you no longer hold, which is ignored. A
    /// report that still arrives for it is ignored too.
    Abandon(WorkId),
}

pub(super) struct Group {
    ops: Vec<(OpId, WriteBatch, SequenceNumber)>,
    write: FileScript,
}

#[derive(Clone, Copy, Default)]
pub(super) struct LevelStats {
    pub(super) micros: u64,
    pub(super) read: usize,
    pub(super) written: usize,
}

const WRITE_SLOWDOWN: Duration = Duration::from_millis(1);

pub(super) struct Parked {
    pub(super) op: OpId,
    pub(super) request: Request,
    after: u64,
}

pub(super) type ManualRequest = (OpId, Option<Vec<u8>>, Option<Vec<u8>>);

pub(super) struct WriteState {
    pub(super) wal: LogWriter,
    pub(super) wal_number: FileNum,
    pub(super) buffers: BufferPool,
    pub(super) queue: VecDeque<(OpId, WriteBatch, bool)>,
    pub(super) queued_bytes: usize,
    pub(super) accepted_writes: u64,
    pub(super) applied_writes: u64,
    pub(super) group: Option<Group>,
    pub(super) spare_ops: Vec<(OpId, WriteBatch, SequenceNumber)>,
    pub(super) delay_until: Option<Instant>,
    pub(super) head_slowed: bool,
}

pub(super) struct FlushState {
    pub(super) active: Option<Flush>,
    pub(super) frozen: u64,
    pub(super) flushed: u64,
    pub(super) force_flush: bool,
    pub(super) flush_waiters: Vec<(OpId, u64)>,
}

pub(super) struct Background {
    pub(super) compaction: Option<Compact>,
    pub(super) manual: Option<Manual>,
    pub(super) manual_queue: VecDeque<ManualRequest>,
    pub(super) obsolete: std::collections::BTreeSet<FileNum>,
    pub(super) removing: usize,
}

pub(super) struct Core {
    pub(super) opt: Options,
    pub(super) stats: PerLevel<LevelStats>,
    pub(super) idle_waiters: Vec<OpId>,
    pub(super) versions: Versions,
    pub(super) memtables: Memtables,
    pub(super) commit: ManifestCommit,
    pub(super) write: WriteState,
    pub(super) flush: FlushState,
    pub(super) background: Background,
    pub(super) buffer_size: usize,
    pub(super) parked: VecDeque<Parked>,
    pub(super) failed: Option<Error>,
    pub(super) closing: Option<Closing>,
    pub(super) reads: Reads,
    pub(super) snapshots: SnapshotList,
}

impl Core {
    pub(super) fn writes_blocked(&self) -> bool {
        let switching = self.flush.active.as_ref().is_some_and(Flush::is_switching);
        let stalled = self.memtables.immutable().is_some()
            && self.memtables.active.approx_mem_usage() >= self.buffer_size;
        let l0_full =
            self.versions.current().files[Level::ZERO].len() >= self.opt.l0_stop_writes_trigger;
        switching || stalled || l0_full || self.write.delay_until.is_some()
    }

    fn slowed(&self) -> bool {
        self.versions.current().files[Level::ZERO].len() >= self.opt.l0_slowdown_writes_trigger
    }
}

impl Core {
    pub(super) fn completed(&mut self, ox: &mut Outbox, waiting: Waiting, result: IoResult) {
        match waiting {
            Waiting::Write => self.write_progress(ox, result),
            Waiting::Flush if !self.ignores_background() => self.flush_progress(ox, result),
            Waiting::Manifest if !self.ignores_background() => self.manifest_io_done(ox, result),
            Waiting::WorkRead(id, file, offset) => {
                self.work_read_done(ox, id, file, offset, result);
            }
            Waiting::CompactWrite if !self.ignores_background() => {
                self.compact_io_done(ox, result);
            }
            Waiting::Obsolete => {
                if let Err(e) = result {
                    tracing::warn!("Could not remove an obsolete file: {}", e);
                }
                self.background.removing -= 1;
                self.release_idle_waiters(ox);
            }
            Waiting::TableOpen(file) => {
                if let Err(e) = result {
                    self.open_failed(ox, file, &e);
                }
            }
            Waiting::TableRead(file) if self.closing.is_none() => {
                self.table_read_done(ox, file, result);
            }
            Waiting::BlockRead(file, offset) if self.closing.is_none() => {
                self.block_read_done(ox, file, offset, result);
            }
            Waiting::Ignore
            | Waiting::Flush
            | Waiting::Manifest
            | Waiting::CompactWrite
            | Waiting::TableRead(_)
            | Waiting::BlockRead(..) => {}
            Waiting::Open | Waiting::Cleanup | Waiting::Close(_) => {
                tracing::warn!("Ignored a completion that nothing is waiting for: {waiting:?}");
            }
        }
    }

    pub(super) fn tick(&mut self, ox: &mut Outbox) {
        if self.write.delay_until.is_some_and(|at| ox.now() >= at) {
            self.write.delay_until = None;
        }
    }

    fn settle(&mut self, ox: &mut Outbox) {
        self.maybe_freeze(ox);
        self.pump_writes(ox);
        self.release_parked(ox, false);
        self.release_idle_waiters(ox);
    }

    pub(super) fn serve_get(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        key: &[u8],
        snapshot: Option<&Snapshot>,
        read: ReadOptions,
    ) {
        let seq = match snapshot {
            Some(snapshot) => match self.snapshots.check_owned(snapshot) {
                Ok(()) => snapshot.sequence(),
                Err(e) => {
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
            },
            None => self.versions.last_sequence(),
        };
        let lookup = LookupKey::new(key, seq);
        let found = match self.memtables.active.get(&lookup) {
            LookupResult::NotFound => self
                .memtables
                .immutable()
                .map_or(LookupResult::NotFound, |imm| imm.get(&lookup)),
            other => other,
        };
        let has_tables = self
            .versions
            .current()
            .files
            .iter()
            .any(|level| !level.is_empty());
        if matches!(found, LookupResult::NotFound) && has_tables {
            self.begin_table_get(ox, op, lookup, read);
            return;
        }
        let result = match found {
            LookupResult::Value(value) => Ok(Response::Value(Some(value))),
            LookupResult::Deleted | LookupResult::NotFound => Ok(Response::Value(None)),
        };
        ox.out.push_back(Output::Done(op, result));
    }

    pub(super) fn serve(&mut self, ox: &mut Outbox, op: OpId, request: Request) {
        if self.closing.is_some() {
            ox.out.push_back(Output::Done(op, Err(closed_status())));
            return;
        }
        let waits = match &request {
            Request::Get { options, .. }
            | Request::GetSnapshot { options }
            | Request::NewIterator { options, .. } => options.wait_for_pending_writes,
            Request::Flush | Request::WaitIdle => true,
            _ => false,
        };
        if waits && self.write.accepted_writes > self.write.applied_writes {
            self.parked.push_back(Parked {
                op,
                request,
                after: self.write.accepted_writes,
            });
            return;
        }
        self.serve_now(ox, op, request);
    }

    pub(super) fn drop_iterator(&mut self, ox: &mut Outbox, id: IterId, step_error: Error) {
        if let Some(iter) = self.reads.iters.remove(&id) {
            for &id in iter.pinned() {
                self.memtables.unpin(id);
            }
            if let Some(step_op) = iter.in_flight {
                ox.out.push_back(Output::Done(step_op, Err(step_error)));
            }
        }
    }

    fn remove_iterator(&mut self, ox: &mut Outbox, id: IterId, step_error: Error) {
        self.drop_iterator(ox, id, step_error);
        self.collect_obsolete(ox);
    }

    pub(super) fn flush_target(&mut self) -> u64 {
        if self.memtables.active.len() > 0 {
            self.flush.force_flush = true;
            self.flush.frozen + 1
        } else {
            self.flush.frozen
        }
    }

    fn cancel(&mut self, ox: &mut Outbox, target: OpId) {
        let cancelled = Error::new(ErrorKind::Cancelled, "the operation was cancelled");
        if let Some(index) = self.parked.iter().position(|parked| parked.op == target) {
            self.parked.remove(index);
            ox.respond(target, Err(cancelled));
        } else if self.reads.gets.remove(&target).is_some()
            || self.reads.sizes.remove(&target).is_some()
        {
            ox.respond(target, Err(cancelled));
        } else if let Some(id) = self
            .reads
            .iters
            .iter()
            .find_map(|(id, iter)| (iter.in_flight == Some(target)).then_some(*id))
        {
            self.remove_iterator(ox, id, cancelled);
        }
    }

    pub(super) fn release_parked(&mut self, ox: &mut Outbox, all: bool) {
        while let Some(parked) = self.parked.front() {
            if !all && parked.after > self.write.applied_writes {
                return;
            }
            let Parked { op, request, .. } = self.parked.pop_front().expect("a read is parked");
            self.serve_now(ox, op, request);
        }
    }

    fn serve_now(&mut self, ox: &mut Outbox, op: OpId, request: Request) {
        match request {
            Request::Get {
                key,
                snapshot,
                options,
            } => {
                self.serve_get(ox, op, &key, snapshot.as_ref(), options);
            }
            Request::GetSnapshot { .. } => {
                let snapshot = self.snapshots.new_snapshot(self.versions.last_sequence());
                ox.out
                    .push_back(Output::Done(op, Ok(Response::Snapshot(snapshot))));
            }
            Request::NewIterator {
                snapshot,
                lower,
                upper,
                options,
            } => self.new_iterator(ox, op, snapshot, (lower, upper), options),
            Request::Iter { id, step } => {
                self.begin_iter_step(ox, op, id, step);
            }
            Request::Flush => {
                if let Some(e) = self.failed.clone() {
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
                let target = self.flush_target();
                if self.flush.flushed >= target {
                    ox.out.push_back(Output::Done(op, Ok(Response::Flushed)));
                } else {
                    self.flush.flush_waiters.push((op, target));
                    self.maybe_freeze(ox);
                }
            }
            Request::CompactRange { from, to } => self.begin_manual(ox, op, from, to),
            Request::ApproximateSizes(ranges) => self.begin_sizes(ox, op, ranges),
            Request::WaitIdle => {
                if let Some(e) = self.failed.clone() {
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
                self.idle_waiters.push(op);
                self.maybe_compact(ox);
                self.release_idle_waiters(ox);
            }
            Request::Property(name) => {
                let value = self.property(&name);
                ox.out
                    .push_back(Output::Done(op, Ok(Response::Property(value))));
            }
            Request::Close { flush } => self.begin_close(ox, op, flush),
            Request::CloseIterator(id) => {
                let closed = Error::new(ErrorKind::InvalidArgument, "iterator closed");
                self.remove_iterator(ox, id, closed);
                ox.out.push_back(Output::Done(op, Ok(Response::Closed)));
            }
            Request::ReleaseSnapshot(snapshot) => {
                self.snapshots.release(snapshot);
                ox.out.push_back(Output::Done(op, Ok(Response::Released)));
            }
            Request::Cancel(target) => {
                self.cancel(ox, target);
                ox.out.push_back(Output::Done(op, Ok(Response::Cancelled)));
            }
            Request::Write { batch, sync } => {
                if let Some(e) = &self.failed {
                    let e = e.clone();
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
                if self.write_queue_full() {
                    let busy = Error::new(ErrorKind::Busy, "too many writes are queued");
                    ox.out.push_back(Output::Done(op, Err(busy)));
                    return;
                }
                self.write.queued_bytes += batch.approximate_size();
                self.write.accepted_writes += 1;
                self.write.queue.push_back((op, batch, sync));
                self.pump_writes(ox);
            }
        }
    }

    pub(super) fn pump_writes(&mut self, ox: &mut Outbox) {
        if self.write.group.is_some() || self.write.queue.is_empty() || self.writes_blocked() {
            return;
        }
        if self.slowed() && !self.write.head_slowed && self.closing.is_none() {
            self.write.head_slowed = true;
            self.write.delay_until = Some(ox.now() + WRITE_SLOWDOWN);
            return;
        }
        self.write.head_slowed = false;
        let mut seq = self.versions.last_sequence();
        let mut ops = std::mem::take(&mut self.write.spare_ops);
        let mut sync = false;
        let mut failure = None;
        while let Some((op, mut batch, wants_sync)) = self.write.queue.pop_front() {
            let Some(first) = seq.checked_add(1) else {
                failure = Some((
                    op,
                    Error::new(ErrorKind::InvalidArgument, "sequence numbers exhausted"),
                ));
                break;
            };
            let last = match u64::from(batch.count()).checked_sub(1) {
                Some(extra) => first.checked_add(extra),
                None => Some(seq),
            };
            let Some(last) = last else {
                failure = Some((
                    op,
                    Error::new(ErrorKind::InvalidArgument, "sequence numbers exhausted"),
                ));
                break;
            };
            batch.set_sequence(first);
            self.write.wal.add_record(batch.as_bytes());
            seq = last;
            sync |= wants_sync;
            ops.push((op, batch, first));
        }
        if let Some((op, e)) = failure {
            ox.out.push_back(Output::Done(op, Err(e.clone())));
            for (op, ..) in ops {
                ox.out.push_back(Output::Done(op, Err(e.clone())));
            }
            self.latch_failure(ox, &e);
            return;
        }
        let spare = self.write.buffers.take();
        let bytes = self.write.wal.swap_buffer(spare);
        let file = ParsedName::Log(self.write.wal_number);
        let syncs = Syncs::at_end(sync && self.opt.durability == Durability::Full);
        let mut write = FileScript::new(file, bytes).syncing(syncs);
        if let Some(request) = write.next_request() {
            ox.issue(Waiting::Write, request);
        }
        self.write.group = Some(Group { ops, write });
    }

    pub(super) fn write_progress(&mut self, ox: &mut Outbox, result: IoResult) {
        let Some(group) = self.write.group.as_mut() else {
            if self.failed.is_none() {
                tracing::warn!("Ignored a log append completion with no write group in flight");
            }
            return;
        };
        if let Err(e) = self.write.buffers.absorb(result) {
            self.latch_failure(ox, &e);
            return;
        }
        if let Some(request) = group.write.next_request() {
            ox.issue(Waiting::Write, request);
            return;
        }
        let Some(mut group) = self.write.group.take() else {
            return;
        };
        let mut total = 0_u64;
        for (op, batch, first) in group.ops.drain(..) {
            self.write.queued_bytes = self
                .write
                .queued_bytes
                .saturating_sub(batch.approximate_size());
            self.write.applied_writes += 1;
            let applied = batch.insert_into_memtable(first, &mut self.memtables.active);
            total += u64::from(batch.count());
            let response = applied.map(|_| Response::Written);
            ox.out.push_back(Output::Done(op, response));
        }
        self.write.spare_ops = group.ops;
        self.versions.advance_last_sequence(total);
    }

    pub(super) fn release_idle_waiters(&mut self, ox: &mut Outbox) {
        let idle = self.flush.active.is_none()
            && self.memtables.immutable().is_none()
            && self.background.compaction.is_none()
            && self.background.manual.is_none()
            && self.background.manual_queue.is_empty()
            && self.background.removing == 0
            && !self.versions.needs_compaction()
            && !self.writes_blocked();
        if !idle {
            return;
        }
        for op in std::mem::take(&mut self.idle_waiters) {
            ox.out.push_back(Output::Done(op, Ok(Response::Idle)));
        }
    }

    pub(super) fn latch_failure(&mut self, ox: &mut Outbox, e: &Error) {
        self.failed = Some(e.clone());
        self.write.delay_until = None;
        self.abandon_flush_job(ox);
        self.background.abandon_compaction_job(ox);
        self.write.queued_bytes = 0;
        self.write.applied_writes = self.write.accepted_writes;
        self.release_parked(ox, true);
        let mut ops: Vec<OpId> = Vec::new();
        if let Some(group) = self.write.group.take() {
            ops.extend(group.ops.into_iter().map(|(op, ..)| op));
        }
        ops.extend(self.write.queue.drain(..).map(|(op, ..)| op));
        ops.extend(self.flush.flush_waiters.drain(..).map(|(op, _)| op));
        ops.append(&mut self.idle_waiters);
        if let Some(manual) = self.background.manual.take() {
            ops.push(manual.op());
        }
        ops.extend(self.background.manual_queue.drain(..).map(|(op, ..)| op));
        for op in ops {
            ox.out.push_back(Output::Done(op, Err(e.clone())));
        }
    }
}

pub(super) enum State {
    Opening(Box<Open>),
    Ready(Box<Core>),
    Failed(Error),
    Closed,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Waiting {
    Open,
    Write,
    Flush,
    Manifest,
    TableOpen(FileNum),
    TableRead(FileNum),
    BlockRead(FileNum, u64),
    Close(OpId),
    WorkRead(WorkId, FileNum, u64),
    CompactWrite,
    Cleanup,
    Obsolete,
    Ignore,
}

/// The database as a state machine. [`handle`](Engine::handle) takes an [`Input`] and
/// [`poll`](Engine::poll) yields the resulting [`Output`]s; the engine never blocks and does no
/// I/O itself. See the [module documentation](crate::engine) for how to drive it.
pub struct Engine {
    pub(super) opt: Options,
    pub(super) state: State,
    pub(super) ox: Outbox,
    pub(super) backlog: VecDeque<(OpId, Request)>,
    pub(super) backlog_bytes: usize,
    pub(super) close_requested: bool,
    pub(super) span: tracing::Span,
}

pub(super) struct Outbox {
    pub(super) clock: Instant,
    pub(super) out: VecDeque<Output>,
    next_io: u64,
    pub(super) next_work: u64,
    pub(super) gate: IoGate<Waiting>,
}

impl Outbox {
    pub(super) fn now(&self) -> Instant {
        self.clock
    }

    pub(super) fn respond(&mut self, op: OpId, result: Result<Response>) {
        self.out.push_back(Output::Done(op, result));
    }

    pub(super) fn issue(&mut self, waiting: Waiting, request: IoRequest) {
        let id = IoId(self.next_io);
        self.next_io += 1;
        self.gate.issue(id, request, waiting, &mut self.out);
    }

    pub(super) fn close_open_handles(&mut self) {
        for file in self.gate.open_handles() {
            self.issue(Waiting::Ignore, IoRequest::Close(file));
        }
    }

    pub(super) fn finish_io(&mut self, id: IoId, succeeded: bool) -> Option<Waiting> {
        self.gate.finish(id, succeeded)
    }

    pub(super) fn release_io(&mut self) {
        self.gate.release(&mut self.out);
    }
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.state {
            State::Opening(_) => "opening",
            State::Ready(_) => "ready",
            State::Failed(_) => "failed",
            State::Closed => "closed",
        };
        f.debug_struct("Engine")
            .field("state", &state)
            .field("pending_outputs", &self.ox.out.len())
            .field("backlog", &self.backlog.len())
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// Starts opening the database described by `opt`, which is checked and clipped first like
    /// [`Options::default`] values are meant to be. The first outputs ask for the I/O of
    /// recovery; [`Output::Ready`] reports how it ended. Requests submitted before then wait.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `opt` cannot work, for instance because its compressor is
    /// not registered in its compressor list.
    pub fn open(opt: Options, now: Instant) -> Result<Engine> {
        let opt = opt.sanitized()?;
        let span = crate::options::database_span(&opt);
        let mem = MemTable::new(opt.cmp.clone());
        let slots = crate::engine::needs::table_slots(&opt);
        let mut engine = Engine {
            opt,
            state: State::Opening(Box::new(Open::new(mem, now))),
            ox: Outbox {
                clock: now,
                out: VecDeque::new(),
                next_io: 0,
                next_work: 0,
                gate: IoGate::new(slots),
            },
            backlog: VecDeque::new(),
            backlog_bytes: 0,
            close_requested: false,
            span,
        };
        engine.ox.issue(Waiting::Open, IoRequest::Lock);
        Ok(engine)
    }

    /// Takes the next output, or `None` once the engine waits for more input.
    pub fn poll(&mut self) -> Option<Output> {
        self.ox.out.pop_front()
    }

    /// Feeds the engine an input. Call [`poll`](Engine::poll) afterwards until it returns `None`.
    pub fn handle(&mut self, now: Instant, input: Input) {
        self.ox.clock = now;
        if self.span.is_disabled() {
            self.apply(input);
        } else {
            let span = self.span.clone();
            let _entered = span.enter();
            self.apply(input);
        }
    }

    fn apply(&mut self, input: Input) {
        if matches!(input, Input::Request(_, Request::Close { .. })) {
            self.close_requested = true;
        }
        match (input, &mut self.state) {
            (Input::Request(op, request), State::Opening(_)) => {
                self.request_while_opening(op, request);
            }
            (Input::Request(op, _), State::Failed(e)) => {
                self.ox.out.push_back(Output::Done(op, Err(e.clone())));
            }
            (Input::Request(op, _), State::Closed) => {
                self.ox
                    .out
                    .push_back(Output::Done(op, Err(closed_status())));
            }
            (Input::Request(op, request), State::Ready(core)) => {
                core.serve(&mut self.ox, op, request);
            }
            (Input::Completed(io, result), _) => self.completed(io, result),
            (Input::Work(id, report), State::Ready(core)) => {
                core.work_report(&mut self.ox, id, report);
            }
            (Input::Work(id, JobReport::Done(output)), State::Opening(_)) => {
                self.open_work_done(id, output);
            }
            (Input::Work(id, _), State::Opening(_)) => {
                tracing::warn!("Ignored a report for {id:?} that recovery does not expect");
            }
            (Input::Tick, State::Ready(core)) => core.tick(&mut self.ox),
            (Input::Tick, State::Opening(_)) => self.retry_lock(),
            (Input::Work(..) | Input::Tick, _) => {}
        }
        if let State::Ready(core) = &mut self.state {
            core.settle(&mut self.ox);
            core.advance_close(&mut self.ox);
        }
        self.ox.release_io();
    }

    fn completed(&mut self, io: IoId, result: IoResult) {
        let Some(waiting) = self.ox.finish_io(io, result.is_ok()) else {
            tracing::warn!("Ignored a completion for {io:?}, which is not an outstanding request");
            return;
        };
        match (waiting, &mut self.state) {
            (Waiting::Open, _) => self.open_progress(result),
            (Waiting::Cleanup, _) => self.cleanup_done(&result),
            (Waiting::Close(op), _) => self.finish_close(op, result),
            (waiting, State::Ready(core)) => core.completed(&mut self.ox, waiting, result),
            (Waiting::Ignore, _) => {}
            (waiting, _) => {
                tracing::warn!("Ignored a completion that nothing is waiting for: {waiting:?}");
            }
        }
    }

    pub(super) fn finish_close(&mut self, op: OpId, result: IoResult) {
        let flush_error = match &self.state {
            State::Ready(core) => core.closing.filter(|c| c.flush).and(core.failed.clone()),
            _ => None,
        };
        self.state = State::Closed;
        let response = match (result, flush_error) {
            (Err(e), _) | (Ok(_), Some(e)) => Err(e),
            (Ok(_), None) => Ok(Response::Closed),
        };
        self.ox.out.push_back(Output::Done(op, response));
    }

    /// The instant at which the engine wants to be sent [`Input::Tick`], if it does. A host
    /// sleeps until it after every poll and keeps no timer of its own: the engine sets it to slow
    /// writers while level 0 is crowded and to retry a database lock that is still held, and
    /// clears it when it no longer matters, on close and on failure included. An early or stale
    /// tick is ignored, so a host may tick whenever it wakes.
    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        match &self.state {
            State::Opening(open) => open.lock_retry_at,
            State::Ready(core) => core.write.delay_until,
            State::Failed(_) | State::Closed => None,
        }
    }

    /// The memtable pins held by iterators, and the retired memtables they keep readable.
    #[cfg(test)]
    #[must_use]
    pub fn memtable_pins(&self) -> (usize, usize) {
        match &self.state {
            State::Ready(core) => core.memtables.retained(),
            _ => (0, 0),
        }
    }

    /// Whether any snapshot is still held.
    #[cfg(test)]
    pub fn has_snapshots(&mut self) -> bool {
        match &mut self.state {
            State::Ready(core) => !core.snapshots.empty(),
            _ => false,
        }
    }

    #[cfg(test)]
    #[must_use]
    #[allow(missing_docs)]
    pub fn pooled_buffers(&self) -> (u64, usize) {
        match &self.state {
            State::Ready(core) => (core.write.buffers.reused(), core.write.buffers.pooled()),
            _ => (0, 0),
        }
    }

    /// The number of table files in the current version.
    #[cfg(test)]
    pub fn level_file_count(&self) -> usize {
        match &self.state {
            State::Ready(core) => core.versions.current().files.iter().map(Vec::len).sum(),
            _ => 0,
        }
    }

    /// The number of table files at each level of the current version.
    #[cfg(test)]
    pub fn level_file_counts(&self) -> Vec<usize> {
        match &self.state {
            State::Ready(core) => core.versions.current().files.iter().map(Vec::len).collect(),
            _ => Vec::new(),
        }
    }

    /// The bytes compactions have read and written, summed over all levels.
    #[cfg(test)]
    #[must_use]
    pub fn compaction_totals(&self) -> (usize, usize) {
        match &self.state {
            State::Ready(core) => core.stats.iter().fold((0, 0), |(read, written), s| {
                (read + s.read, written + s.written)
            }),
            _ => (0, 0),
        }
    }

    /// The numbers of the table files in the current version.
    #[cfg(test)]
    #[must_use]
    pub fn version_files(&self) -> std::collections::BTreeSet<FileNum> {
        match &self.state {
            State::Ready(core) => core
                .versions
                .current()
                .files
                .iter()
                .flat_map(|level| level.iter().map(|f| f.num))
                .collect(),
            _ => std::collections::BTreeSet::new(),
        }
    }

    /// Whether the database is open: true from a successful open until a close or a failure of the
    /// open has ended it. A close that is still under way counts as open, but it refuses requests.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        matches!(self.state, State::Ready(_))
    }

    /// Whether the engine is still opening.
    #[must_use]
    pub fn is_opening(&self) -> bool {
        matches!(self.state, State::Opening(_))
    }

    /// The error that stopped the open, if it failed.
    #[must_use]
    pub fn open_error(&self) -> Option<&Error> {
        match &self.state {
            State::Failed(e) => Some(e),
            _ => None,
        }
    }

    /// Whether a [`Request::Close`] finished, so the database lock is released.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        matches!(self.state, State::Closed)
    }

    /// Whether the engine still holds or is taking the database lock and no [`Request::Close`]
    /// was submitted, so a host going away must submit one.
    #[must_use]
    pub fn needs_close(&self) -> bool {
        !self.close_requested && matches!(self.state, State::Opening(_) | State::Ready(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::driver::{MemHost, call, get, open, opts, put};
    use crate::engine::io::{IO_CHUNK, IoDone};
    use crate::engine::open::LOCK_RETRY_INTERVAL;
    use crate::engine::work::JobKind;

    fn locked_open(lock_retry: Duration) -> (MemHost, Engine, Instant) {
        let mut driver = MemHost::new();
        driver.locked = true;
        let start = Instant::now();
        let mut engine = Engine::open(opts().lock_retry(lock_retry), start).unwrap();
        refuse_lock(&mut driver, &mut engine, start);
        (driver, engine, start)
    }

    fn refuse_lock(driver: &mut MemHost, engine: &mut Engine, now: Instant) -> Vec<Output> {
        let mut finished = Vec::new();
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(id, request) => {
                    let result = driver.execute_for_test(request);
                    engine.handle(now, Input::Completed(id, result));
                }
                other => finished.push(other),
            }
        }
        finished
    }

    #[test]
    fn test_a_held_lock_is_retried_through_the_deadline_and_taken_once_it_frees() {
        let (mut driver, mut engine, start) = locked_open(Duration::from_millis(50));
        assert_eq!(engine.deadline(), Some(start + LOCK_RETRY_INTERVAL));
        assert!(!engine.is_ready() && engine.open_error().is_none());
        driver.locked = false;
        engine.handle(start, Input::Tick);
        assert_eq!(engine.deadline(), Some(start + LOCK_RETRY_INTERVAL));
        let at = start + LOCK_RETRY_INTERVAL;
        engine.handle(at, Input::Tick);
        assert_eq!(engine.deadline(), None);
        let finished = refuse_lock(&mut driver, &mut engine, at);
        assert!(finished.iter().any(|o| matches!(o, Output::Ready(Ok(())))));
        assert!(engine.is_ready());
        assert!(engine.open_error().is_none());
    }

    #[test]
    fn test_a_lock_that_stays_held_fails_after_the_retry_window() {
        let window = Duration::from_millis(20);
        let (mut driver, mut engine, start) = locked_open(window);
        let mut failed_at = None;
        while let Some(at) = engine.deadline() {
            engine.handle(at, Input::Tick);
            for output in refuse_lock(&mut driver, &mut engine, at) {
                if let Output::Ready(Err(e)) = output {
                    assert_eq!(e.kind(), ErrorKind::Locked);
                    failed_at = Some(at);
                }
            }
        }
        let failed_at = failed_at.expect("the open failed");
        assert!(failed_at.duration_since(start) >= window);
        assert!(engine.open_error().is_some());
        assert_eq!(engine.deadline(), None);
    }

    #[test]
    fn test_a_zero_lock_retry_fails_at_the_first_refusal() {
        let (_driver, engine, _start) = locked_open(Duration::ZERO);
        assert_eq!(engine.deadline(), None);
        assert_eq!(
            engine.open_error().map(Error::kind),
            Some(ErrorKind::Locked)
        );
    }

    #[test]
    fn test_a_write_that_cannot_be_logged_fails_everything_queued_behind_it() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        driver.defer = true;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), Request::Flush),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(3), Request::WaitIdle),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(4), put(b"b", b"2")),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(5), put(b"c", b"3")),
        );
        let mut outputs = driver.run(&mut engine);
        let State::Ready(core) = &mut engine.state else {
            panic!("the engine is ready");
        };
        core.versions.raise_last_sequence_to(SequenceNumber::MAX);
        outputs.extend(driver.complete_all_deferred(&mut engine));
        for id in 2..=5 {
            let failed = outputs
                .iter()
                .any(|output| matches!(output, Output::Done(op, Err(_)) if *op == OpId(id)));
            assert!(failed, "op {id} was not failed");
        }
        let after = call(&mut driver, &mut engine, 6, put(b"d", b"4"));
        assert!(after.is_err());
    }

    #[test]
    fn test_the_engine_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Engine>();
    }

    #[test]
    fn test_engine_open_rejects_options_that_cannot_work() {
        let mut opt = opts();
        opt.compressor = std::num::NonZeroU8::new(200);
        let rejected = Engine::open(opt, std::time::Instant::now()).unwrap_err();
        assert_eq!(rejected.kind(), ErrorKind::InvalidArgument);
    }

    #[test]
    fn test_engine_open_clips_options_that_would_break_the_database() {
        let mut opt = opts();
        opt.block_restart_interval = 0;
        opt.max_open_files = 1;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt);
        assert_eq!(engine.opt.block_restart_interval, 1);
        assert!(engine.opt.max_open_files > 1);
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        call(&mut driver, &mut engine, 2, Request::Flush).unwrap();
    }

    #[test]
    fn test_engine_opens_a_fresh_database_and_serves_reads_and_writes() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        assert_eq!(
            call(&mut driver, &mut engine, 1, get(b"a")).unwrap(),
            Response::Value(None)
        );
        assert_eq!(
            call(&mut driver, &mut engine, 2, put(b"a", b"1")).unwrap(),
            Response::Written
        );
        assert_eq!(
            call(&mut driver, &mut engine, 3, get(b"a")).unwrap(),
            Response::Value(Some(b"1".to_vec()))
        );
        let mut batch = WriteBatch::new();
        batch.delete(b"a");
        batch.put(b"b", b"2");
        let delete = Request::Write { batch, sync: false };
        call(&mut driver, &mut engine, 4, delete).unwrap();
        assert_eq!(
            call(&mut driver, &mut engine, 5, get(b"a")).unwrap(),
            Response::Value(None)
        );
        assert_eq!(
            call(&mut driver, &mut engine, 6, get(b"b")).unwrap(),
            Response::Value(Some(b"2".to_vec()))
        );
        assert!(driver.files.contains_key(&ParsedName::Current));
    }

    #[test]
    fn test_engine_recovers_writes_from_the_log_after_a_reopen() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        for (i, key) in [b"k1", b"k2", b"k3"].iter().enumerate() {
            call(&mut driver, &mut engine, i as u64, put(*key, b"v")).unwrap();
        }
        drop(engine);
        driver.locked = false;

        let mut engine = open(&mut driver, opts());
        for key in [b"k1", b"k2", b"k3"] {
            assert_eq!(
                call(&mut driver, &mut engine, 10, get(key)).unwrap(),
                Response::Value(Some(b"v".to_vec()))
            );
        }
        call(&mut driver, &mut engine, 11, put(b"k4", b"w")).unwrap();
        drop(engine);
        driver.locked = false;

        let mut engine = open(&mut driver, opts());
        assert_eq!(
            call(&mut driver, &mut engine, 12, get(b"k4")).unwrap(),
            Response::Value(Some(b"w".to_vec()))
        );
        let manifests = driver
            .files
            .keys()
            .filter(|f| matches!(f, ParsedName::Descriptor(_)))
            .count();
        let logs = driver
            .files
            .keys()
            .filter(|f| matches!(f, ParsedName::Log(_)))
            .count();
        assert_eq!((manifests, logs), (1, 1));
    }

    #[test]
    fn test_recovering_a_large_log_takes_one_bounded_chunk_per_step() {
        let mut big = opts();
        big.write_buffer_size = 64 << 20;
        let value = vec![9u8; 100 * 1024];
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, big.clone());
        for i in 0..40_u64 {
            call(
                &mut driver,
                &mut engine,
                i,
                put(format!("key{i:03}").as_bytes(), &value),
            )
            .unwrap();
        }
        drop(engine);
        driver.locked = false;
        let log_bytes: usize = driver
            .files
            .iter()
            .filter(|(file, _)| matches!(file, ParsedName::Log(_)))
            .map(|(_, data)| data.len())
            .sum();
        assert!(log_bytes > 3 << 20);

        driver.reads.clear();
        driver.read_alls.clear();
        driver.defer = true;
        let mut engine = Engine::open(big, std::time::Instant::now()).unwrap();
        let mut outputs = driver.run(&mut engine);
        let mut steps = 0;
        while !driver.deferred.is_empty() {
            outputs.extend(driver.complete_deferred(&mut engine, 0));
            steps += 1;
        }
        assert!(matches!(outputs.first(), Some(Output::Ready(Ok(())))));
        assert!(
            driver
                .read_alls
                .iter()
                .all(|file| matches!(file, ParsedName::Current))
        );
        let log_reads: Vec<usize> = driver
            .reads
            .iter()
            .filter(|(file, _)| matches!(file, ParsedName::Log(_)))
            .map(|(_, len)| *len)
            .collect();
        assert!(log_reads.len() >= log_bytes / IO_CHUNK);
        assert!(log_reads.iter().all(|len| *len <= IO_CHUNK));
        assert!(steps > log_reads.len());
        driver.defer = false;
        for i in 0..40_u64 {
            assert_eq!(
                call(
                    &mut driver,
                    &mut engine,
                    100 + i,
                    get(format!("key{i:03}").as_bytes())
                )
                .unwrap(),
                Response::Value(Some(value.clone()))
            );
        }
    }

    #[test]
    fn test_recovery_builds_tables_as_flush_jobs_and_continues_when_they_finish() {
        use crate::engine::work::JobKind;
        let mut big = opts();
        big.write_buffer_size = 64 << 20;
        let value = vec![5u8; 10 * 1024];
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, big.clone());
        for i in 0..40_u64 {
            call(
                &mut driver,
                &mut engine,
                i,
                put(format!("key{i:03}").as_bytes(), &value),
            )
            .unwrap();
        }
        drop(engine);
        driver.locked = false;

        let mut small = big;
        small.write_buffer_size = 64 * 1024;
        driver.hold = Some(JobKind::Flush);
        let mut engine = Engine::open(small, std::time::Instant::now()).unwrap();
        assert!(driver.run(&mut engine).is_empty());
        assert_eq!(driver.held.len(), 1);
        let outputs = driver.release_jobs(&mut engine);
        assert!(matches!(outputs.first(), Some(Output::Ready(Ok(())))));
        let tables = driver
            .files
            .keys()
            .filter(|f| matches!(f, ParsedName::Table(_)))
            .count();
        assert!(tables >= 4, "{tables} recovered tables");
        driver.hold = None;
        for i in 0..40_u64 {
            assert_eq!(
                call(
                    &mut driver,
                    &mut engine,
                    100 + i,
                    get(format!("key{i:03}").as_bytes())
                )
                .unwrap(),
                Response::Value(Some(value.clone()))
            );
        }
    }

    fn find_done(outputs: &[Output], id: u64) -> Option<&Result<Response>> {
        outputs.iter().find_map(|output| match output {
            Output::Done(op, result) if *op == OpId(id) => Some(result),
            _ => None,
        })
    }

    fn get_with(key: &[u8], wait: bool) -> Request {
        Request::Get {
            key: key.to_vec(),
            snapshot: None,
            options: ReadOptions {
                wait_for_pending_writes: wait,
                ..ReadOptions::default()
            },
        }
    }

    #[test]
    fn test_a_read_waits_for_pending_writes_only_when_it_asks_to() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"k", b"old")).unwrap();
        driver.defer = true;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), put(b"k", b"new")),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(3), get_with(b"k", false)),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(4), get_with(b"k", true)),
        );
        let mut outputs = driver.run(&mut engine);
        assert_eq!(
            find_done(&outputs, 3).unwrap().as_ref().unwrap(),
            &Response::Value(Some(b"old".to_vec()))
        );
        assert!(find_done(&outputs, 4).is_none());
        outputs.extend(driver.complete_all_deferred(&mut engine));
        assert_eq!(
            find_done(&outputs, 4).unwrap().as_ref().unwrap(),
            &Response::Value(Some(b"new".to_vec()))
        );
    }

    #[test]
    fn test_parked_reads_are_released_in_submission_order_and_not_held_by_later_writes() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        driver.defer = true;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), put(b"k", b"1")),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), get_with(b"k", true)),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(3), put(b"k", b"2")),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(4), get_with(b"k", true)),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(
                OpId(5),
                Request::GetSnapshot {
                    options: ReadOptions {
                        wait_for_pending_writes: true,
                        ..ReadOptions::default()
                    },
                },
            ),
        );
        let outputs = driver.run(&mut engine);
        assert!(find_done(&outputs, 2).is_none());
        let mut outputs = Vec::new();
        while find_done(&outputs, 2).is_none() {
            outputs.extend(driver.complete_deferred(&mut engine, 0));
        }
        assert_eq!(
            find_done(&outputs, 2).unwrap().as_ref().unwrap(),
            &Response::Value(Some(b"1".to_vec()))
        );
        assert!(find_done(&outputs, 4).is_none());
        let outputs = driver.complete_all_deferred(&mut engine);
        assert_eq!(
            find_done(&outputs, 4).unwrap().as_ref().unwrap(),
            &Response::Value(Some(b"2".to_vec()))
        );
        assert!(matches!(
            find_done(&outputs, 5).unwrap(),
            Ok(Response::Snapshot(_))
        ));
    }

    #[test]
    fn test_a_read_that_waits_with_no_pending_writes_is_answered_at_once() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"k", b"v")).unwrap();
        assert_eq!(
            call(&mut driver, &mut engine, 2, get_with(b"k", true)).unwrap(),
            Response::Value(Some(b"v".to_vec()))
        );
    }

    #[test]
    fn test_returned_write_buffers_are_pooled_and_reused() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        for i in 0..20_u64 {
            call(&mut driver, &mut engine, i, put(b"k", b"v")).unwrap();
        }
        let (reused, pooled) = engine.pooled_buffers();
        assert!(reused >= 15, "{reused} reuses");
        assert!((1..=4).contains(&pooled), "{pooled} pooled");
    }

    #[test]
    fn test_engine_batches_queued_writes_into_one_append() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        for i in 0..4_u64 {
            engine.handle(
                std::time::Instant::now(),
                Input::Request(OpId(i), put(b"k", &[b'a' + u8::try_from(i).unwrap()])),
            );
        }
        let mut appends = 0;
        let mut done = 0;
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(id, request) => {
                    if matches!(request, IoRequest::Append(..)) {
                        appends += 1;
                    }
                    let result = driver_execute(&mut driver, request);
                    engine.handle(std::time::Instant::now(), Input::Completed(id, result));
                }
                Output::Done(_, result) => {
                    result.unwrap();
                    done += 1;
                }
                Output::Ready(_) | Output::Work(..) | Output::Abandon(_) => {}
            }
        }
        assert_eq!(done, 4);
        assert_eq!(appends, 2);
        assert_eq!(
            call(&mut driver, &mut engine, 9, get(b"k")).unwrap(),
            Response::Value(Some(b"d".to_vec()))
        );
    }

    fn driver_execute(driver: &mut MemHost, request: IoRequest) -> IoResult {
        driver.execute_for_test(request)
    }

    #[test]
    fn test_engine_latches_a_failed_log_append() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        let wal = *driver
            .files
            .keys()
            .find(|f| matches!(f, ParsedName::Log(_)))
            .unwrap();
        driver.fail_appends_to = Some(wal);
        assert!(call(&mut driver, &mut engine, 1, put(b"a", b"1")).is_err());
        driver.fail_appends_to = None;
        assert!(call(&mut driver, &mut engine, 2, put(b"b", b"2")).is_err());
        assert_eq!(
            call(&mut driver, &mut engine, 3, get(b"a")).unwrap(),
            Response::Value(None)
        );
    }

    #[test]
    fn test_engine_requests_made_while_opening_wait_for_the_open() {
        let mut driver = MemHost::new();
        let mut engine = Engine::open(opts(), std::time::Instant::now()).unwrap();
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), put(b"a", b"1")),
        );
        let outputs = driver.run(&mut engine);
        assert!(matches!(outputs.first(), Some(Output::Ready(Ok(())))));
        assert!(
            outputs
                .iter()
                .any(|o| matches!(o, Output::Done(OpId(1), Ok(Response::Written))))
        );
    }

    #[test]
    fn test_engine_open_honours_create_if_missing_and_error_if_exists() {
        let mut driver = MemHost::new();
        let mut opt = opts();
        opt.create_if_missing = false;
        let mut engine = Engine::open(opt, std::time::Instant::now()).unwrap();
        let outputs = driver.run(&mut engine);
        assert!(matches!(outputs.first(), Some(Output::Ready(Err(_)))));

        let mut driver = MemHost::new();
        let engine = open(&mut driver, opts());
        drop(engine);
        driver.locked = false;
        let mut opt = opts();
        opt.error_if_exists = true;
        let mut engine = Engine::open(opt, std::time::Instant::now()).unwrap();
        let outputs = driver.run(&mut engine);
        assert!(
            matches!(outputs.first(), Some(Output::Ready(Err(e))) if e.kind() == ErrorKind::AlreadyExists)
        );
    }

    #[test]
    fn test_recovered_log_records_are_persisted_before_the_log_is_dropped() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        drop(engine);
        driver.locked = false;

        let engine = open(&mut driver, opts());
        drop(engine);
        driver.locked = false;

        let mut engine = open(&mut driver, opts());
        assert_eq!(
            call(&mut driver, &mut engine, 2, get(b"a")).unwrap(),
            Response::Value(Some(b"1".to_vec()))
        );
        assert!(
            driver
                .files
                .keys()
                .any(|f| matches!(f, ParsedName::Table(_)))
        );
        drop(engine);
        driver.locked = false;

        let mut engine = open(&mut driver, opts());
        assert_eq!(
            call(&mut driver, &mut engine, 3, get(b"a")).unwrap(),
            Response::Value(Some(b"1".to_vec()))
        );
    }

    #[test]
    fn test_a_failed_open_of_a_file_is_not_followed_by_a_close_of_it() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, Request::Close { flush: true }).unwrap();
        driver
            .files
            .retain(|file, _| !matches!(file, ParsedName::Descriptor(_)));
        driver.trace.clear();
        driver.opens = 0;
        driver.closes = 0;
        let mut engine = Engine::open(opts(), std::time::Instant::now()).unwrap();
        driver.run(&mut engine);
        assert!(engine.open_error().is_some());
        assert!(
            !driver.trace.iter().any(|line| line.contains("Close(")),
            "{:?}",
            driver.trace
        );
        assert!(driver.open.is_empty());
    }

    #[test]
    fn test_a_duplicate_completion_is_ignored_without_disturbing_the_engine() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), put(b"a", b"1")),
        );
        let mut outputs = Vec::new();
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(id, request) => {
                    let result = driver.execute_for_test(request);
                    let now = std::time::Instant::now();
                    engine.handle(now, Input::Completed(id, result));
                    engine.handle(now, Input::Completed(id, Ok(IoDone::Done)));
                }
                other => outputs.push(other),
            }
        }
        assert!(is_written_ok(find_done(&outputs, 1)));
        assert_eq!(
            call(&mut driver, &mut engine, 2, get(b"a")).unwrap(),
            Response::Value(Some(b"1".to_vec()))
        );
    }

    fn is_written_ok(result: Option<&Result<Response>>) -> bool {
        matches!(result, Some(Ok(Response::Written)))
    }

    #[test]
    fn test_a_report_for_an_unknown_job_is_ignored_without_disturbing_the_engine() {
        use crate::engine::work::{JobOutput, JobReport, WorkId};
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        engine.handle(
            std::time::Instant::now(),
            Input::Work(
                WorkId(999),
                JobReport::Done(JobOutput::failing(
                    crate::engine::work::JobKind::Flush,
                    closed_status(),
                )),
            ),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Completed(IoId(999_999), Ok(IoDone::Done)),
        );
        assert!(driver.run(&mut engine).is_empty());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
    }

    #[test]
    fn test_writes_backlogged_while_opening_are_refused_past_the_queue_limit() {
        let mut driver = MemHost::new();
        let mut engine =
            Engine::open(opts().max_queued_write_bytes(32), std::time::Instant::now()).unwrap();
        let value = vec![1u8; 100];
        for id in 1..=3 {
            engine.handle(
                std::time::Instant::now(),
                Input::Request(OpId(id), put(b"a", &value)),
            );
        }
        let outputs = driver.run(&mut engine);
        assert!(is_written_ok(find_done(&outputs, 1)));
        for id in 2..=3 {
            assert!(matches!(find_done(&outputs, id), Some(Err(e)) if e.kind() == ErrorKind::Busy));
        }
        assert!(is_written_ok(Some(&call(
            &mut driver,
            &mut engine,
            4,
            put(b"b", &value)
        ))));
    }

    #[test]
    fn test_a_current_file_that_vanishes_after_the_listing_fails_the_open_clearly() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, Request::Close { flush: true }).unwrap();
        driver.vanish_on_read_all = Some(ParsedName::Current);
        let mut engine = Engine::open(opts(), std::time::Instant::now()).unwrap();
        driver.run(&mut engine);
        let error = engine.open_error().cloned().unwrap();
        assert_eq!(error.kind(), ErrorKind::Corruption);
        assert!(error.to_string().contains("CURRENT was listed"), "{error}");
    }

    #[test]
    fn test_wait_idle_is_answered_once_the_write_slowdown_delay_ends() {
        let mut opt = opts();
        opt.write_buffer_size = 1 << 20;
        opt.l0_compaction_trigger = 1;
        opt.l0_slowdown_writes_trigger = 1;
        opt.l0_stop_writes_trigger = 8;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt);
        for (id, value) in [(1, b"1"), (3, b"2")] {
            call(&mut driver, &mut engine, id, put(b"a", value)).unwrap();
            call(&mut driver, &mut engine, id + 1, Request::Flush).unwrap();
        }
        driver.hold = Some(JobKind::Compaction);
        driver.ticks = false;
        call(&mut driver, &mut engine, 7, put(b"a", b"3")).unwrap();
        call(&mut driver, &mut engine, 8, Request::Flush).unwrap();
        assert_eq!(driver.held.len(), 1);
        let now = Instant::now();
        engine.handle(now, Input::Request(OpId(5), Request::WaitIdle));
        engine.handle(now, Input::Request(OpId(6), put(b"b", b"3")));
        let mut outputs = driver.run(&mut engine);
        assert!(engine.deadline().is_some());
        driver.hold = None;
        outputs.extend(driver.release_jobs(&mut engine));
        assert!(find_done(&outputs, 5).is_none());
        driver.ticks = true;
        outputs.extend(driver.run(&mut engine));
        assert!(matches!(find_done(&outputs, 6), Some(Ok(_))));
        assert!(matches!(find_done(&outputs, 5), Some(Ok(Response::Idle))));
    }

    #[test]
    fn test_wait_idle_behind_a_filling_write_waits_for_the_flush_it_starts() {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt);
        driver.defer = true;
        let now = Instant::now();
        engine.handle(now, Input::Request(OpId(1), put(b"big", &[b'x'; 6000])));
        engine.handle(now, Input::Request(OpId(2), Request::WaitIdle));
        let mut outputs = driver.run(&mut engine);
        while find_done(&outputs, 2).is_none() && !driver.deferred.is_empty() {
            let creating_log = matches!(
                driver.deferred.front(),
                Some((_, IoRequest::Create(ParsedName::Log(_))))
            );
            outputs.extend(driver.complete_deferred(&mut engine, 0));
            if creating_log {
                assert!(
                    find_done(&outputs, 2).is_none(),
                    "idle while a flush starts"
                );
            }
        }
        assert!(matches!(find_done(&outputs, 2), Some(Ok(Response::Idle))));
        assert!(
            driver
                .files
                .keys()
                .any(|f| matches!(f, ParsedName::Table(_)))
        );
    }
}
