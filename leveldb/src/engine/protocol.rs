use crate::cursor::{Bounds, Page};
#[cfg(doc)]
use crate::engine::Engine;
use crate::engine::io::{IoClass, IoId, IoRequest, IoResult};
use crate::engine::snapshot::Snapshot;
use crate::engine::work::{Job, JobReport, WorkId};
use crate::engine::write_batch::WriteBatch;
use crate::options::ReadOptions;
use crate::util::error::Result;

/// Identifies a [`Request`] so its [`Output::Done`] can be matched to it. The caller picks the
/// ids and should keep them unique until each is answered. A [`Request::Get`],
/// [`Request::ApproximateSizes`], or a request that waits for pending writes, whose id is still in
/// use by one of those is answered at once with
/// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument), so a [`Request::Cancel`]
/// never reaches the wrong operation. Other duplicates are echoed back as they are. An id is free
/// again once its operation has been answered, cancellation included.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OpId(pub u64);

/// Identifies an iterator opened by [`Request::NewIterator`], assigned by the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IterId(pub u64);

/// The most entries one [`IterStep::Next`] or [`IterStep::Prev`] returns, so a step stays bounded.
pub const MAX_STEP_ENTRIES: usize = 4096;

/// A movement of an iterator, carried by [`Request::Iter`]. A seek is answered with a
/// [`Response::Entry`] holding the entry the iterator then points at, or `None` if it points at
/// none, and so are [`IterStep::Next1`] and [`IterStep::Prev1`]. [`IterStep::Next`] and
/// [`IterStep::Prev`] are answered with a [`Response::Entries`].
#[derive(Debug)]
#[non_exhaustive]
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
    /// Moves forward one entry, answered like a seek: with the entry the iterator then points
    /// at, or `None` if the data ran out. It builds no [`Page`], so it is the cheaper way to take
    /// one entry at a time.
    Next1,
    /// Like [`IterStep::Next1`], moving backward.
    Prev1,
}

/// An operation submitted with [`Input::Request`]. Requests that arrive before the engine has
/// finished opening wait until [`Output::Ready`], and all fail with the open error if it failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Request {
    /// Applies a batch atomically. Answered with [`Response::Written`] once it is logged, and
    /// synced to disk first if `sync` is set. Writes are applied in the order submitted. Fails at
    /// once with [`ErrorKind::Busy`](crate::ErrorKind::Busy) while more than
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
    /// With bounds the iterator only ever yields keys within them, compared with the database's
    /// comparator: seeks and movements are clamped to them, and it stops at the first key outside
    /// instead of reading on, so tables that hold only keys beyond a bound are not opened. Bounds
    /// with a prefix fail with [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument)
    /// unless the comparator says where the keys of a prefix end, see
    /// [`Cmp::prefix_upper`](crate::Cmp::prefix_upper).
    NewIterator {
        /// The snapshot to iterate as of, or `None` for the latest data.
        snapshot: Option<Snapshot>,
        /// The keys the iterator yields.
        bounds: Bounds,
        /// How to read.
        options: ReadOptions,
    },
    /// Moves an iterator, answered with [`Response::Entry`] or [`Response::Entries`]. Steps sent
    /// while one is in flight wait for it and run in the order they were sent; more than 64
    /// waiting steps fail with [`ErrorKind::Busy`](crate::ErrorKind::Busy). Fails if the iterator
    /// does not exist. A step cannot be cancelled: a host that gives up on one lets it finish and
    /// discards the answer, and the iterator is where that step left it. Once a step fails, the
    /// iterator is stopped: every later step, seeks included, fails with the same error. Close it
    /// and open a new one.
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
    /// cancel. A request that is waiting for pending writes, or a [`Request::Get`] or
    /// [`Request::ApproximateSizes`] whose storage reads are in flight, is answered at once with
    /// [`ErrorKind::Cancelled`](crate::ErrorKind::Cancelled) and never answered again, even when
    /// the storage reads finish. An operation that was already answered, and any other kind of
    /// request, iterator steps included, is left alone.
    Cancel(OpId),
    /// Closes the database, answered with [`Response::Closed`] once the database lock is
    /// released.
    ///
    /// The engine stops accepting requests, which fail with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed). Writes it already accepted, in flight or
    /// queued, complete normally without the slowdown delay; only a queued write stalled on a
    /// full level 0 (or, without `flush`, on a full memtable) fails with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed) together with the writes behind it, since a
    /// close does not wait for a compaction. Waiting [`Request::WaitIdle`], manual compactions and
    /// iterator steps fail with [`ErrorKind::Closed`](crate::ErrorKind::Closed), and so do
    /// [`Request::Flush`] requests unless `flush` is set. With `flush` the memtable is first
    /// written to a table and committed, and the answer is that flush's error if it fails. The
    /// engine then waits for the storage requests in flight, ignores the result of a running job,
    /// and only then releases the lock. Nothing is requested from the caller after the lock is
    /// released. Closing a database that is still opening stops the open at its next completion:
    /// requests queued behind the open fail with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed), [`Output::Ready`] reports the same error,
    /// a running recovery job is abandoned, the lock is released if it was taken, and what the
    /// open had not yet logged stays in the log files for the next open. Writes queued during an
    /// open are refused with [`ErrorKind::Busy`](crate::ErrorKind::Busy) past
    /// [`Options::max_queued_write_bytes`](crate::Options::max_queued_write_bytes).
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
    /// [`Response::Sizes`] in the same order. A request takes at most 1024 ranges; more fail with
    /// `InvalidArgument`.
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
    /// arrives early, twice, or after the deadline was cleared does nothing. Every other input
    /// also checks the deadline against its `now`, so the tick only matters when nothing else
    /// arrives.
    Tick,
    /// Answers an [`Output::Continue`]: the engine does the next bounded slice of the work it
    /// put aside. One that arrives when nothing is put aside, or after the engine closed, does
    /// nothing.
    Continue,
}

/// A message from the engine, taken with [`Engine::poll`].
#[derive(Debug)]
pub enum Output {
    /// Asks the caller to carry out a file operation and report it with [`Input::Completed`]. The
    /// [`IoClass`] says where the host should run it.
    Io(IoId, IoRequest, IoClass),
    /// The open finished: `Ok` if the database is ready, or the error that stopped it.
    Ready(Result<()>),
    /// The result of the [`Request`] submitted under the given id.
    Done(OpId, Result<Response>),
    /// Hands the caller a [`Job`](crate::engine::Job) to run anywhere, in slices or until it
    /// waits, and to report with [`Input::Work`]. A job that reports
    /// [`JobReport::Wait`](crate::engine::JobReport::Wait) because it needs data comes back here
    /// under the same id. The database makes no progress on the flush or compaction that waits
    /// for it until then, unless an [`Output::Abandon`] cancels it.
    Work(WorkId, Job),
    /// The engine no longer wants the result of the job it handed out under this id: the database
    /// closed without flushing, failed, or dropped a compaction. Stop stepping it and drop it,
    /// and drop what you queued of it. It may name a job you no longer hold, which is ignored. A
    /// report that still arrives for it is ignored too.
    Abandon(WorkId),
    /// The engine stopped a long piece of work, such as an iterator step over many deleted
    /// entries or the requests queued during the open, so that no single call runs long. Answer
    /// with [`Input::Continue`] when you like, as you would complete an I/O, ideally after the
    /// other work at hand. At most one is outstanding at a time.
    Continue,
}
