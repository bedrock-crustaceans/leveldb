use crate::cursor::{Bounds, Entry, Page};
#[cfg(doc)]
use crate::engine::Engine;
use crate::engine::io::{IoClass, IoId, IoRequest, IoResult};
use crate::engine::snapshot::Snapshot;
use crate::engine::work::{Job, JobReport, WorkId};
use crate::engine::write_batch::WriteBatch;
use crate::options::ReadOptions;
use crate::property::Property;
use crate::util::error::Result;

/// Identifies a [`Request`] so its [`Output::Done`] can be matched to it.
///
/// The caller picks ids and should keep them unique until each is answered. A [`Request::Get`],
/// [`Request::ApproximateSizes`] or request waiting for pending writes whose id is still in use
/// is answered at once with [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument), so
/// a [`Request::Cancel`] cannot hit the wrong operation. Other duplicates are echoed back as they
/// are. An id is free again once its operation is answered, cancellation included.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OpId(pub u64);

/// Identifies an iterator opened by [`Request::NewIterator`], assigned by the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IterId(pub u64);

/// The most entries one [`IterStep::Next`] or [`IterStep::Prev`] returns.
pub const MAX_STEP_ENTRIES: usize = 4096;

/// A movement of an iterator, carried by [`Request::Iter`].
///
/// Seeks, [`IterStep::Next1`] and [`IterStep::Prev1`] are answered with a [`Response::Entry`]
/// holding the entry the iterator now points at, or `None` if there is none. [`IterStep::Next`]
/// and [`IterStep::Prev`] are answered with a [`Response::Entries`].
#[derive(Debug)]
#[non_exhaustive]
pub enum IterStep {
    /// Moves to the first entry.
    SeekFirst,
    /// Moves to the last entry.
    SeekLast,
    /// Moves to the first entry whose key is at or after the given key.
    Seek(Vec<u8>),
    /// Moves forward over up to `max_entries` entries (1 to [`MAX_STEP_ENTRIES`]) and returns them,
    /// starting with the entry after the current one.
    ///
    /// It stops after the entry that brings the total of key and value bytes to `max_bytes`, or
    /// when the data runs out. The iterator then points at the last entry returned, or at none if
    /// it ran out.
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
    /// Moves forward one entry. Builds no [`Page`], so it is cheaper than [`IterStep::Next`] for
    /// single steps.
    Next1,
    /// Like [`IterStep::Next1`], moving backward.
    Prev1,
}

/// An operation submitted with [`Input::Request`].
///
/// Requests that arrive before the open finishes wait for [`Output::Ready`]. They all fail with the
/// open error if it failed. While 65,536 requests are waiting, further ones other than writes fail
/// with [`ErrorKind::Busy`](crate::ErrorKind::Busy).
#[derive(Debug)]
#[non_exhaustive]
pub enum Request {
    /// Applies a batch atomically, answered with [`Response::Written`] once it is logged.
    ///
    /// Writes are applied in submission order. Fails at once with
    /// [`ErrorKind::Busy`](crate::ErrorKind::Busy) while more than
    /// [`Options::max_queued_write_bytes`](crate::Options::max_queued_write_bytes) of writes are
    /// waiting.
    Write {
        /// The operations to apply.
        batch: WriteBatch,
        /// Whether to sync the write-ahead log before answering.
        sync: bool,
    },
    /// Reads the value of a key, answered with [`Response::Value`].
    Get {
        /// The key to look up.
        key: Vec<u8>,
        /// The snapshot to read as of, or `None` for the latest data. A snapshot from another
        /// database is rejected.
        snapshot: Option<Snapshot>,
        /// How to read.
        options: ReadOptions,
    },
    /// Takes a snapshot of the current state, answered with [`Response::Snapshot`].
    GetSnapshot {
        /// How to read.
        options: ReadOptions,
    },
    /// Opens an iterator, answered with [`Response::Iterator`].
    ///
    /// The iterator sees the data as of its snapshot, or as of now if there is none. It points at
    /// no entry until moved.
    ///
    /// With bounds, the iterator yields only keys within them, compared with the database's
    /// comparator. Seeks and movements are clamped to the bounds, and tables holding only keys
    /// beyond a bound are not opened. Bounds with a prefix fail with
    /// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument) unless the comparator
    /// defines [`Comparator::prefix_bound`](crate::Comparator::prefix_bound).
    NewIterator {
        /// The snapshot to iterate as of, or `None` for the latest data.
        snapshot: Option<Snapshot>,
        /// The keys the iterator yields.
        bounds: Bounds,
        /// How to read.
        options: ReadOptions,
    },
    /// Moves an iterator, answered with [`Response::Entry`] or [`Response::Entries`].
    ///
    /// Steps sent while one is in flight wait and run in order. More than 64 waiting steps fail with
    /// [`ErrorKind::Busy`](crate::ErrorKind::Busy). Fails if the iterator does not exist.
    ///
    /// A step cannot be cancelled. A host that gives up on one should let it finish and discard the
    /// answer. Once a step fails the iterator is stopped and every later step, seeks included,
    /// fails with the same error. Close it and open a new one.
    Iter {
        /// The iterator to move.
        id: IterId,
        /// The movement to make.
        step: IterStep,
    },
    /// Closes an iterator, answered with [`Response::Closed`]. An unknown id is ignored.
    CloseIterator(IterId),
    /// Gives a snapshot back, answered with [`Response::Released`].
    ///
    /// Call it once per answered [`Request::GetSnapshot`] when nothing reads as of the snapshot any
    /// more. Until then compactions keep the versions it sees. A snapshot of another database, or
    /// one already released, is ignored.
    ReleaseSnapshot(Snapshot),
    /// Cancels a read, answered with [`Response::Cancelled`] whether or not anything was cancelled.
    ///
    /// A request waiting for pending writes, or a [`Request::Get`] or
    /// [`Request::ApproximateSizes`] with storage reads in flight, is answered at once with
    /// [`ErrorKind::Cancelled`](crate::ErrorKind::Cancelled) and not answered again. Operations
    /// already answered and all other requests, iterator steps included, are left alone.
    Cancel(OpId),
    /// Closes the database, answered with [`Response::Closed`] once the database lock is released.
    ///
    /// New requests fail with [`ErrorKind::Closed`](crate::ErrorKind::Closed). Writes already
    /// accepted, in flight or queued, complete normally without the slowdown delay. The exception
    /// is a queued write stalled on a full level 0, or on a full memtable when `flush` is not set.
    /// It fails with [`ErrorKind::Closed`](crate::ErrorKind::Closed) along with the writes behind
    /// it, because a close does not wait for a compaction.
    ///
    /// Waiting [`Request::WaitIdle`], manual compactions and iterator steps fail with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed). So do [`Request::Flush`] requests unless
    /// `flush` is set.
    ///
    /// With `flush`, the memtable is written to a table and committed first. If that fails, its
    /// error is the answer. The engine then waits for the storage requests in flight, ignores the
    /// result of any running job and releases the lock. After that it requests nothing from the
    /// caller.
    ///
    /// Closing while the database is still opening stops the open at its next completion.
    /// Requests queued behind the open fail with [`ErrorKind::Closed`](crate::ErrorKind::Closed)
    /// and [`Output::Ready`] reports the same error. A running recovery job is abandoned and the
    /// lock is released if it was taken. Whatever the open had not yet logged stays in the log files
    /// for the next open. Writes queued during an open are refused with
    /// [`ErrorKind::Busy`](crate::ErrorKind::Busy) past
    /// [`Options::max_queued_write_bytes`](crate::Options::max_queued_write_bytes).
    Close {
        /// Whether to write the memtable to a table before closing. Without it, unflushed writes
        /// stay in the log.
        flush: bool,
    },
    /// Writes the memtable to a table, answered with [`Response::Flushed`] once everything written
    /// before the request is in tables.
    Flush,
    /// Compacts the keys from `from` to `to` through every level, answered with
    /// [`Response::Compacted`]. Requests are served one at a time.
    CompactRange {
        /// The first key of the range, or `None` for the start of the database.
        from: Option<Vec<u8>>,
        /// The last key of the range, or `None` for the end of the database.
        to: Option<Vec<u8>>,
    },
    /// Reads a property, answered with [`Response::Property`]. `None` stands for a name that is
    /// not a property and is answered with `None`.
    Property(Option<Property>),
    /// Waits until no compaction or file removal is pending, answered with [`Response::Idle`]. A
    /// table that a read still uses is removed after the read ends and is not waited for.
    WaitIdle,
    /// Estimates the file space used by each `(start, limit)` key range, answered with
    /// [`Response::Sizes`] in the same order. More than 1024 ranges fail with
    /// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument).
    ApproximateSizes(Vec<(Vec<u8>, Vec<u8>)>),
}

/// The successful answer to a [`Request`], delivered by [`Output::Done`].
#[derive(Debug)]
#[non_exhaustive]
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
    Entry(Option<Entry>),
    /// The answer to [`IterStep::Next`] and [`IterStep::Prev`]: the entries moved over, in order.
    /// A page has at least one entry unless it is `exhausted`, meaning the iterator ran out and
    /// points at none.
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
    /// Reports the result of the [`Output::Io`] with the same I/O id. Report each id once. A repeat
    /// or an unknown id is ignored and logged as a warning.
    Completed(IoId, IoResult),
    /// Reports what the [`Job`](crate::engine::Job) of the same [`WorkId`] produced or needs, see
    /// [`JobReport`]. Send a job's reports in the order it produced them.
    ///
    /// The engine writes each table at once and commits a compaction only after the job is done and
    /// every table is on disk. A report for an abandoned job is ignored silently. One for a job
    /// never handed out or already finished is ignored and logged as a warning.
    Work(WorkId, JobReport),
    /// Tells the engine to check its [`Engine::deadline`]. The engine compares the `now` passed to
    /// [`Engine::handle`] with the deadline, so an early, repeated or stale tick does nothing.
    /// Every other input checks the deadline too, so a tick matters only when nothing else
    /// arrives.
    Tick,
    /// Answers an [`Output::Continue`]. The engine does the next bounded slice of the work it put
    /// aside. Does nothing if no work is put aside or the engine has closed.
    Continue,
}

/// A message from the engine, taken with [`Engine::poll`].
///
/// This enum is exhaustive on purpose: a host has to handle every variant.
#[derive(Debug)]
pub enum Output {
    /// Asks the caller to carry out a file operation and report it with [`Input::Completed`]. The
    /// [`IoClass`] says where to run it.
    Io(IoId, IoRequest, IoClass),
    /// The open finished, with the error that stopped it if it failed. After an error of the open
    /// itself the lock is already released.
    Ready(Result<()>),
    /// The result of the [`Request`] submitted under the given id.
    Done(OpId, Result<Response>),
    /// Hands out a [`Job`](crate::engine::Job) to run anywhere, in slices or until it waits, and to
    /// report with [`Input::Work`].
    ///
    /// A job that reports [`JobReport::Wait`](crate::engine::JobReport::Wait) for data comes back
    /// under the same id. The flush or compaction waiting on the job makes no progress until
    /// then, unless an [`Output::Abandon`] cancels it.
    Work(WorkId, Job),
    /// The engine no longer wants the result of the job handed out under this id. Stop stepping it,
    /// drop it and drop anything queued for it. The id may name a job you no longer hold, which is
    /// ignored. Later reports for it are ignored too.
    Abandon(WorkId),
    /// The engine paused a long piece of work, such as an iterator step over many deleted entries
    /// or the requests queued during the open, so no single call runs long.
    ///
    /// Answer with [`Input::Continue`] when convenient, like an I/O completion. At most one is
    /// outstanding.
    Continue,
}
