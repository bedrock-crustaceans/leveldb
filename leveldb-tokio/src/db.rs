use crate::files::{Files, MemFiles, StdFiles};
use crate::task::{Command, closed, spawn};
use leveldb::cursor::{Bounds, Entry, IterReply, Page, Scan, ScanInput, Scanned};
use leveldb::engine::{FromResponse, IterId, IterStep, OpId, Request, Response};
use leveldb::{
    Error, ErrorKind, Options, Property, ReadOptions, Result, SequenceNumber, WriteBatch,
    WriteOptions,
};
use leveldb_files::IoPool;

use futures_core::Stream;
use std::future::Future;
use std::ops::RangeBounds;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use tokio::sync::mpsc;
use tokio::sync::oneshot;

struct Inner {
    commands: mpsc::UnboundedSender<Command>,
    ids: Arc<AtomicU64>,
}

impl Inner {
    fn submit(
        &self,
        request: Request,
    ) -> Result<(oneshot::Receiver<Result<Response>>, Option<OpId>)> {
        let (reply, answer) = oneshot::channel();
        let op = self.next_op();
        let cancellable = request.is_cancellable();
        self.commands
            .send(Command::Submit {
                op,
                request,
                reply: Some(reply),
            })
            .map_err(|_| closed())?;
        Ok((answer, cancellable.then_some(op)))
    }

    fn next_op(&self) -> OpId {
        OpId(self.ids.fetch_add(1, Ordering::Relaxed))
    }

    fn fire(&self, request: Request) {
        let _ = self.commands.send(Command::Fire(request));
    }

    fn call<T: FromResponse + 'static>(&self, request: Request) -> Pending<T> {
        match self.answer(request) {
            Ok(answer) => Pending::single(answer, T::from_response),
            Err(e) => Pending::failed(e),
        }
    }

    fn get_many(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        snapshot: Option<leveldb::Snapshot>,
        options: ReadOptions,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        let mut keys = keys.into_iter().enumerate().collect::<Vec<_>>();
        keys.sort_unstable_by(|(_, a), (_, b)| a.as_ref().cmp(b.as_ref()));
        let answers = keys
            .into_iter()
            .map(|(at, key)| Ok((at, self.answer(Request::get(key, snapshot, options))?)))
            .collect::<Result<Vec<_>>>();
        match answers {
            Ok(mut answers) => {
                answers.sort_unstable_by_key(|&(at, _)| at);
                let answers = answers.into_iter().map(|(_, answer)| answer).collect();
                Pending::many(answers, <Vec<Option<Vec<u8>>>>::from_responses)
            }
            Err(e) => Pending::failed(e),
        }
    }

    fn answer(&self, request: Request) -> Result<Answer> {
        self.submit(request).map(|(receiver, cancel)| Answer {
            receiver,
            commands: self.commands.clone(),
            cancel,
            answered: false,
        })
    }
}

struct Answer {
    receiver: oneshot::Receiver<Result<Response>>,
    commands: mpsc::UnboundedSender<Command>,
    cancel: Option<OpId>,
    answered: bool,
}

impl Future for Answer {
    type Output = Result<Response>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let answer = Pin::new(&mut self.receiver).poll(cx);
        if answer.is_ready() {
            self.answered = true;
        }
        answer.map(|answer| answer.map_err(|_| closed())?)
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        if self.answered {
            return;
        }
        self.receiver.close();
        let request = match self.receiver.try_recv() {
            Ok(Ok(response)) => response.release(),
            Ok(Err(_)) => None,
            Err(_) => {
                if let Some(op) = self.cancel {
                    let _ = self.commands.send(Command::Cancel(op));
                }
                None
            }
        };
        let Some(request) = request else {
            return;
        };
        let _ = self.commands.send(Command::Fire(request));
    }
}

struct Lease {
    inner: Arc<Inner>,
    snapshot: leveldb::Snapshot,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.inner.fire(Request::ReleaseSnapshot(self.snapshot));
    }
}

impl std::fmt::Debug for Lease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease")
            .field("sequence", &self.snapshot.sequence())
            .finish_non_exhaustive()
    }
}

type Convert<T> = Box<dyn FnOnce(Vec<Result<Response>>) -> Result<T> + Send>;

struct Slot {
    answer: Answer,
    outcome: Option<Result<Response>>,
}

enum State<T> {
    Failed(Error),
    Waiting {
        slots: Vec<Slot>,
        convert: Convert<T>,
    },
    Done,
}

/// A request that the database task has been given and may not have answered yet. It is a
/// [`Future`] that resolves to the result.
///
/// The request was submitted when the method that returned this was called, so it reaches the
/// database in call order whether or not this is ever polled. Dropping it gives up the result: a
/// write still runs, a read that has not been answered yet is cancelled, and an iterator that it
/// would have opened is closed.
#[must_use = "dropping a request gives up its result and cancels a read that is still waiting"]
pub struct Pending<T> {
    state: State<T>,
}

impl<T> std::fmt::Debug for Pending<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pending").finish_non_exhaustive()
    }
}

impl<T> Pending<T> {
    fn single(
        answer: Answer,
        convert: impl FnOnce(Response) -> Result<T> + Send + 'static,
    ) -> Pending<T> {
        Pending::many(vec![answer], move |mut results| {
            convert(results.pop().ok_or_else(closed)??)
        })
    }

    fn many(
        answers: Vec<Answer>,
        convert: impl FnOnce(Vec<Result<Response>>) -> Result<T> + Send + 'static,
    ) -> Pending<T> {
        let slots = answers
            .into_iter()
            .map(|answer| Slot {
                answer,
                outcome: None,
            })
            .collect();
        Pending {
            state: State::Waiting {
                slots,
                convert: Box::new(convert),
            },
        }
    }

    fn failed(error: Error) -> Pending<T> {
        Pending {
            state: State::Failed(error),
        }
    }
}

impl<T> Future for Pending<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<T>> {
        let State::Waiting { slots, .. } = &mut self.state else {
            return match std::mem::replace(&mut self.state, State::Done) {
                State::Failed(e) => Poll::Ready(Err(e)),
                _ => Poll::Ready(Err(closed())),
            };
        };
        let mut waiting = false;
        for slot in slots {
            if slot.outcome.is_none() {
                match Pin::new(&mut slot.answer).poll(cx) {
                    Poll::Ready(outcome) => slot.outcome = Some(outcome),
                    Poll::Pending => waiting = true,
                }
            }
        }
        if waiting {
            return Poll::Pending;
        }
        let State::Waiting { slots, convert } = std::mem::replace(&mut self.state, State::Done)
        else {
            return Poll::Ready(Err(closed()));
        };
        let outcomes = slots
            .into_iter()
            .map(|slot| slot.outcome.unwrap_or_else(|| Err(closed())))
            .collect();
        Poll::Ready(convert(outcomes))
    }
}

/// A handle to a database, which a tokio task runs.
///
/// Every request method hands its request to the database task when it is called, not when the
/// future it returns is first polled, and returns a future that completes when the task has
/// answered. Requests copy their arguments, so the futures borrow nothing and are `'static`:
/// calling several methods before awaiting any of them submits the requests together, in call
/// order. Dropping a future gives up its result; a write still runs, a read that has not been
/// answered is cancelled and an iterator it would have opened is closed.
///
/// Clones share the database. The task stops when the last handle (the database, its clones or
/// its iterators) is dropped.
///
/// # Closing and dropping
///
/// [`close`](Db::close) and [`shutdown`](Db::shutdown) flush the memtable to a table, release the
/// database lock and complete only once it is released, so the database can be opened again
/// right away.
///
/// Dropping the last handle closes the database without flushing: the unflushed writes stay in
/// the write-ahead log and are recovered at the next open. A drop cannot await, so the task does
/// this in the background; an open in the same process retries the lock for
/// [`Options::lock_retry`](leveldb::Options::lock_retry) instead of failing at once with
/// [`ErrorKind::Locked`](leveldb::ErrorKind::Locked).
#[derive(Clone)]
pub struct Db {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Db {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db").finish_non_exhaustive()
    }
}

impl Db {
    /// Opens the database in the directory `path`, creating it if `options` allow it.
    ///
    /// Must be called within a tokio runtime. File operations run inline or on io threads the
    /// database owns, and flush and compaction jobs on the runtime's blocking pool.
    ///
    /// # Errors
    ///
    /// Fails if the directory is locked by another handle, does not hold a database and
    /// `create_if_missing` is not set, already holds one and `error_if_exists` is set, or is
    /// corrupt.
    pub async fn open(path: impl AsRef<Path>, options: Options) -> Result<Db> {
        let options = options.default_label(path.as_ref().display().to_string());
        Db::open_with(StdFiles::new(path.as_ref()), options).await
    }

    /// Opens a database that lives in memory only and is gone when the last handle is dropped.
    ///
    /// # Errors
    ///
    /// Fails if `options` are rejected, for instance for naming an unregistered compressor.
    pub async fn open_in_memory(options: Options) -> Result<Db> {
        Db::open_with(MemFiles::new(), options.create_if_missing(true)).await
    }

    /// Opens the database on `files`, such as [`MemFiles`].
    ///
    /// # Errors
    ///
    /// Fails as [`open`](Db::open) does.
    pub async fn open_with(files: impl Files, options: Options) -> Result<Db> {
        Db::open_with_io_threads(files, options, IoPool::default_threads()).await
    }

    /// Opens the database on `files` like [`open_with`](Db::open_with), with `io_threads` threads
    /// of its own for the file operations that may block.
    ///
    /// # Errors
    ///
    /// Fails as [`open`](Db::open) does, and if a thread cannot be started or the call is not
    /// within a tokio runtime.
    pub async fn open_with_io_threads(
        files: impl Files,
        options: Options,
        io_threads: usize,
    ) -> Result<Db> {
        Db::open_with_pool(files, options, Arc::new(IoPool::new(io_threads)?)).await
    }

    /// Opens the database on `files` like [`open_with`](Db::open_with), running its file
    /// operations on `pool`. Several databases can share one pool, so the number of threads does
    /// not grow with the number of databases. The database keeps the pool alive, and the last
    /// holder to drop it joins its threads.
    ///
    /// # Errors
    ///
    /// Fails as [`open`](Db::open) does, and if the call is not within a tokio runtime.
    pub async fn open_with_pool(
        files: impl Files,
        options: Options,
        pool: Arc<IoPool>,
    ) -> Result<Db> {
        let (commands, received) = mpsc::unbounded_channel();
        let (opened, open_result) = oneshot::channel();
        let ids = Arc::new(AtomicU64::new(0));
        spawn(files, options, received, opened, pool, ids.clone())?;
        let inner = Arc::new(Inner { commands, ids });
        open_result.await.map_err(|_| closed())??;
        Ok(Db { inner })
    }

    /// Applies `batch` atomically.
    ///
    /// # Errors
    ///
    /// Fails with the I/O error that stopped the write. The database then refuses further writes.
    pub fn write(&self, batch: WriteBatch) -> Pending<()> {
        self.write_with(batch, WriteOptions::default())
    }

    /// Like [`write`](Db::write), with `options`: with `sync` the write is on stable storage when
    /// the request completes.
    ///
    /// # Errors
    ///
    /// Fails as [`write`](Db::write) does.
    pub fn write_with(&self, batch: WriteBatch, options: WriteOptions) -> Pending<()> {
        self.inner.call(Request::write(batch, options))
    }

    /// Sets `key` to `value`.
    ///
    /// # Errors
    ///
    /// Fails as [`write`](Db::write) does.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Pending<()> {
        self.put_with(key, value, WriteOptions::default())
    }

    /// Like [`put`](Db::put), with `options`.
    ///
    /// # Errors
    ///
    /// Fails as [`write`](Db::write) does.
    pub fn put_with(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        options: WriteOptions,
    ) -> Pending<()> {
        self.inner.call(Request::put(key, value, options))
    }

    /// Removes `key`.
    ///
    /// # Errors
    ///
    /// Fails as [`write`](Db::write) does.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Pending<()> {
        self.delete_with(key, WriteOptions::default())
    }

    /// Like [`delete`](Db::delete), with `options`.
    ///
    /// # Errors
    ///
    /// Fails as [`write`](Db::write) does.
    pub fn delete_with(&self, key: impl AsRef<[u8]>, options: WriteOptions) -> Pending<()> {
        self.inner.call(Request::delete(key, options))
    }

    /// Flushes the memtable to a table and releases the database lock, so the database can be
    /// opened again even while handles to this one are still alive. Later requests on any handle
    /// fail with [`ErrorKind::Closed`](leveldb::ErrorKind::Closed). The future completes once the
    /// lock is released.
    ///
    /// Dropping the last handle releases the lock too, but without flushing and in the
    /// background; see [`Db`].
    ///
    /// # Errors
    ///
    /// Fails with the error that stopped the flush; the lock is released regardless.
    pub fn close(&self) -> Pending<()> {
        self.inner.call(Request::Close { flush: true })
    }

    /// Closes the database as [`close`](Db::close) does, consuming this handle. The future
    /// completes once the lock is released, so the database can be opened again at once.
    ///
    /// # Errors
    ///
    /// Fails as [`close`](Db::close) does.
    pub async fn shutdown(self) -> Result<()> {
        self.close().await
    }

    /// Reads the value of `key`, which is `None` if it has none.
    ///
    /// # Errors
    ///
    /// Fails if a table the lookup needs cannot be read or is corrupt.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Pending<Option<Vec<u8>>> {
        self.get_with(key, ReadOptions::default())
    }

    /// Like [`get`](Db::get), with `options`.
    ///
    /// # Errors
    ///
    /// Fails as [`get`](Db::get) does.
    pub fn get_with(
        &self,
        key: impl AsRef<[u8]>,
        options: ReadOptions,
    ) -> Pending<Option<Vec<u8>>> {
        self.inner.call(Request::get(key, None, options))
    }

    /// Reads the values of `keys`, resolving to them in the order of `keys`, with one lookup each.
    /// The lookups are submitted together, when this is called.
    ///
    /// # Errors
    ///
    /// Fails with the first error of any lookup.
    pub fn get_many(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        self.get_many_with(keys, ReadOptions::default())
    }

    /// Like [`get_many`](Db::get_many), with `options`.
    ///
    /// # Errors
    ///
    /// Fails as [`get_many`](Db::get_many) does.
    pub fn get_many_with(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        options: ReadOptions,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        self.inner.get_many(keys, None, options)
    }

    /// Writes the memtable to a table; completes when that is done.
    ///
    /// # Errors
    ///
    /// Fails with the error that stopped the flush. The database then refuses further writes.
    pub fn flush(&self) -> Pending<()> {
        self.inner.call(Request::Flush)
    }

    /// Compacts the entries between `from` and `to` (the whole database for `None` bounds) down
    /// to the deepest level they reach; completes when that is done.
    ///
    /// # Errors
    ///
    /// Fails with the error that stopped a flush or compaction.
    pub fn compact_range(&self, from: Option<&[u8]>, to: Option<&[u8]>) -> Pending<()> {
        self.inner.call(Request::compact_range(from, to))
    }

    /// Reads the approximate number of bytes of file space the entries of each `(start, limit)`
    /// range use. Memtable contents are not counted.
    ///
    /// # Errors
    ///
    /// Fails if a table the estimate needs cannot be read, and with `InvalidArgument` for more
    /// than 1024 ranges.
    pub fn approximate_sizes(&self, ranges: &[(&[u8], &[u8])]) -> Pending<Vec<u64>> {
        self.inner.call(Request::approximate_sizes(ranges))
    }

    /// Completes when no flush or compaction is running or due.
    ///
    /// # Errors
    ///
    /// Fails with the error that stopped background work.
    pub fn wait_idle(&self) -> Pending<()> {
        self.inner.call(Request::WaitIdle)
    }

    /// Reads `property`, which is `None` if the database has no such property, such as a level
    /// it does not have.
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn property(&self, property: Property) -> Pending<Option<String>> {
        self.inner.call(Request::property(property))
    }

    /// Reads the property called `name` (`leveldb.stats`, for instance), which is `None` if there
    /// is no such property. [`property`](Db::property) names the ones that exist.
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn property_raw(&self, name: &str) -> Pending<Option<String>> {
        self.inner.call(Request::property_raw(name))
    }

    /// Takes a snapshot of the current state: a view that reads as of this moment however the
    /// database changes after, and releases the state when it and its clones are dropped.
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn snapshot(&self) -> Pending<Snapshot> {
        self.snapshot_with(ReadOptions::default())
    }

    /// Like [`snapshot`](Db::snapshot), with `options`: with `wait_for_pending_writes` the
    /// snapshot includes the writes still being logged.
    ///
    /// # Errors
    ///
    /// Fails as [`snapshot`](Db::snapshot) does.
    pub fn snapshot_with(&self, options: ReadOptions) -> Pending<Snapshot> {
        let inner = self.inner.clone();
        match self.inner.answer(Request::snapshot(options)) {
            Ok(answer) => Pending::single(answer, move |response| {
                leveldb::Snapshot::from_response(response).map(|snapshot| Snapshot {
                    lease: Arc::new(Lease { inner, snapshot }),
                })
            }),
            Err(e) => Pending::failed(e),
        }
    }

    /// Streams every entry in key order, as of now. See [`range`](Db::range).
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> Entries {
        self.entries(Bounds::all())
    }

    /// Streams the entries whose keys are in `range`, in key order, as of now. Chain
    /// [`rev`](Entries::rev) to go backwards.
    ///
    /// The stream opens when it is first polled, fetches a page of entries at a time, and a read
    /// error is its last item. It does not borrow the database, and it sees the data as of the
    /// moment it opened.
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Entries {
        self.entries(Bounds::range(range))
    }

    /// Streams the entries whose keys start with `prefix`, in key order, as of now. See
    /// [`range`](Db::range).
    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> Entries {
        self.entries(Bounds::prefix(prefix))
    }

    fn entries(&self, bounds: Bounds) -> Entries {
        Entries::new(self.inner.clone(), Scan::new(bounds), None)
    }

    /// Creates a seekable cursor over the current state, for callers that seek and step both ways
    /// instead of streaming.
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn cursor(&self) -> Pending<Cursor> {
        open_cursor(
            &self.inner,
            Request::new_bounded_iterator(None, &Bounds::all(), ReadOptions::default()),
        )
    }
}

fn open_cursor(inner: &Arc<Inner>, request: Request) -> Pending<Cursor> {
    let owner = inner.clone();
    match inner.answer(request) {
        Ok(answer) => Pending::single(answer, move |response| {
            IterId::from_response(response).map(|id| Cursor { inner: owner, id })
        }),
        Err(e) => Pending::failed(e),
    }
}

/// A view of a database as of the moment [`Db::snapshot`] took it. Its reads return what the
/// database held then, whatever is written since.
///
/// The snapshot is released when the view and its clones are dropped. It keeps the database
/// alive, like a stream does.
#[derive(Clone)]
pub struct Snapshot {
    lease: Arc<Lease>,
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("sequence", &self.lease.snapshot.sequence())
            .finish_non_exhaustive()
    }
}

impl Snapshot {
    /// The sequence number of the last write the snapshot sees.
    #[must_use]
    pub fn sequence(&self) -> SequenceNumber {
        self.lease.snapshot.sequence()
    }

    /// Reads the value of `key` as of the snapshot, which is `None` if it had none.
    ///
    /// # Errors
    ///
    /// Fails if a table the lookup needs cannot be read or is corrupt.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Pending<Option<Vec<u8>>> {
        self.get_with(key, ReadOptions::default())
    }

    /// Like [`get`](Snapshot::get), with `options`.
    ///
    /// # Errors
    ///
    /// Fails as [`get`](Snapshot::get) does.
    pub fn get_with(
        &self,
        key: impl AsRef<[u8]>,
        options: ReadOptions,
    ) -> Pending<Option<Vec<u8>>> {
        self.lease
            .inner
            .call(Request::get(key, Some(self.lease.snapshot), options))
    }

    /// Reads the values of `keys` as of the snapshot, as [`Db::get_many`] does.
    ///
    /// # Errors
    ///
    /// Fails with the first error of any lookup.
    pub fn get_many(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        self.get_many_with(keys, ReadOptions::default())
    }

    /// Like [`get_many`](Snapshot::get_many), with `options`.
    ///
    /// # Errors
    ///
    /// Fails as [`get_many`](Snapshot::get_many) does.
    pub fn get_many_with(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        options: ReadOptions,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        self.lease
            .inner
            .get_many(keys, Some(self.lease.snapshot), options)
    }

    /// Streams every entry of the snapshot in key order.
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> Entries {
        self.entries(Bounds::all())
    }

    /// Streams the entries of the snapshot whose keys are in `range`; see [`Db::range`].
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Entries {
        self.entries(Bounds::range(range))
    }

    /// Streams the entries of the snapshot whose keys start with `prefix`.
    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> Entries {
        self.entries(Bounds::prefix(prefix))
    }

    fn entries(&self, bounds: Bounds) -> Entries {
        Entries::new(
            self.lease.inner.clone(),
            Scan::new(bounds).at(self.lease.snapshot),
            Some(self.lease.clone()),
        )
    }

    /// Creates a seekable cursor over the snapshot; see [`Db::cursor`].
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn cursor(&self) -> Pending<Cursor> {
        open_cursor(
            &self.lease.inner,
            Request::new_bounded_iterator(
                Some(self.lease.snapshot),
                &Bounds::all(),
                ReadOptions::default(),
            ),
        )
    }
}

/// A seekable cursor over the entries of a database, in key order. Each movement completes with
/// the entry it lands on, or `None` if there is none. It sees the data as of the moment it was
/// created, or of its snapshot.
///
/// The movements act on the engine iterator one entry at a time, which costs a round trip each.
/// [`advance_page`](Cursor::advance_page) and [`prev_page`](Cursor::prev_page) move over
/// many entries in one. To stream, use [`Db::range`], [`Db::prefix`] or [`Db::iter`].
///
/// Once a movement fails, every later movement fails with the same error. Open a new cursor to
/// read on.
///
/// Movements started together run in the order they were started. Dropping a movement before it
/// completes does not undo it: it still runs, and the cursor is where it left it.
pub struct Cursor {
    inner: Arc<Inner>,
    id: IterId,
}

impl std::fmt::Debug for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cursor")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

enum Phase {
    Idle,
    Opening(Pending<Cursor>),
    Open(Cursor),
    Stepping(Cursor, Pending<IterReply>),
}

/// A stream of entries of a [`Db`], from [`Db::iter`], [`Db::range`] or [`Db::prefix`]. It
/// yields `Result<Entry>`, a key and a value as slices of the page they came from, and a read error
/// is its last item. Keeping an entry keeps its page alive.
///
/// It implements [`Stream`]; [`next`](Entries::next) awaits the next item without a stream
/// extension trait. It opens when first polled and fetches a page of entries at a time. Dropping
/// it releases its engine iterator.
#[must_use = "streams do nothing until they are polled"]
pub struct Entries {
    inner: Arc<Inner>,
    scan: Scan,
    _lease: Option<Arc<Lease>>,
    phase: Phase,
}

impl std::fmt::Debug for Entries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Entries")
            .field("scan", &self.scan)
            .finish_non_exhaustive()
    }
}

impl Entries {
    fn new(inner: Arc<Inner>, scan: Scan, lease: Option<Arc<Lease>>) -> Entries {
        Entries {
            inner,
            scan,
            _lease: lease,
            phase: Phase::Idle,
        }
    }

    /// Goes from the last key to the first. Call it before the first poll.
    pub fn rev(mut self) -> Entries {
        self.scan = self.scan.rev();
        self
    }

    /// Reads with `options`. Call it before the first poll.
    pub fn read_options(mut self, options: ReadOptions) -> Entries {
        self.scan = self.scan.read_options(options);
        self
    }

    /// Returns the next entry in key order, or `None` once past the last. A read error is the
    /// last item.
    #[allow(clippy::should_implement_trait)]
    pub async fn next(&mut self) -> Option<Result<Entry>> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }
}

impl Stream for Entries {
    type Item = Result<Entry>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Entry>>> {
        let this = self.get_mut();
        loop {
            let (cursor, input) = match std::mem::replace(&mut this.phase, Phase::Idle) {
                Phase::Idle => (None, ScanInput::Next),
                Phase::Opening(mut pending) => match Pin::new(&mut pending).poll(cx) {
                    Poll::Pending => {
                        this.phase = Phase::Opening(pending);
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(cursor)) => (Some(cursor), ScanInput::Opened),
                    Poll::Ready(Err(e)) => (None, ScanInput::Reply(Err(e))),
                },
                Phase::Open(cursor) => (Some(cursor), ScanInput::Next),
                Phase::Stepping(cursor, mut pending) => match Pin::new(&mut pending).poll(cx) {
                    Poll::Pending => {
                        this.phase = Phase::Stepping(cursor, pending);
                        return Poll::Pending;
                    }
                    Poll::Ready(reply) => (Some(cursor), ScanInput::Reply(reply)),
                },
            };
            match (this.scan.poll(input), cursor) {
                (Scanned::Open(request), _) => {
                    this.phase = Phase::Opening(open_cursor(&this.inner, request));
                }
                (Scanned::Send(step), Some(cursor)) => {
                    let pending = cursor.step(step);
                    this.phase = Phase::Stepping(cursor, pending);
                }
                (Scanned::Send(_), None) => {
                    let e = Error::new(
                        ErrorKind::InvalidArgument,
                        "a scan stepped an iterator that is not open",
                    );
                    return Poll::Ready(Some(Err(e)));
                }
                (Scanned::Item(entry), cursor) => {
                    if let Some(cursor) = cursor {
                        this.phase = Phase::Open(cursor);
                    }
                    return Poll::Ready(Some(Ok(entry)));
                }
                (Scanned::Failed(e), _) => return Poll::Ready(Some(Err(e))),
                (Scanned::End, _) => return Poll::Ready(None),
            }
        }
    }
}

impl Cursor {
    fn step<T: FromResponse + 'static>(&self, step: IterStep) -> Pending<T> {
        self.inner.call(Request::step(self.id, step))
    }

    /// Moves to the first entry and returns it.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn seek_to_first(&self) -> Pending<Option<Entry>> {
        self.step(IterStep::SeekFirst)
    }

    /// Moves to the last entry and returns it.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn seek_to_last(&self) -> Pending<Option<Entry>> {
        self.step(IterStep::SeekLast)
    }

    /// Moves to the first entry at or after `key` and returns it.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn seek(&self, key: impl AsRef<[u8]>) -> Pending<Option<Entry>> {
        self.inner.call(Request::seek(self.id, key))
    }

    /// Moves to the next entry and returns it; `None` once past the last.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn advance(&self) -> Pending<Option<Entry>> {
        self.step(IterStep::Next1)
    }

    /// Moves forward over up to `max_entries` entries, or until their keys and values total
    /// `max_bytes`, and returns them. The cursor then points at the last one.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn advance_page(&self, max_entries: usize, max_bytes: usize) -> Pending<Page> {
        self.step(IterStep::Next {
            max_entries,
            max_bytes,
        })
    }

    /// Moves to the previous entry and returns it; `None` once before the first.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn prev(&self) -> Pending<Option<Entry>> {
        self.step(IterStep::Prev1)
    }

    /// Moves backward over up to `max_entries` entries, or until their keys and values total
    /// `max_bytes`, and returns them. The cursor then points at the last one.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn prev_page(&self, max_entries: usize, max_bytes: usize) -> Pending<Page> {
        self.step(IterStep::Prev {
            max_entries,
            max_bytes,
        })
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        let _ = self.inner.submit(Request::CloseIterator(self.id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::Reply;

    fn unanswered(cancel: Option<OpId>) -> (Answer, Reply, mpsc::UnboundedReceiver<Command>) {
        let (reply, receiver) = oneshot::channel();
        let (commands, submitted) = mpsc::unbounded_channel();
        let answer = Answer {
            receiver,
            commands,
            cancel,
            answered: false,
        };
        (answer, reply, submitted)
    }

    #[test]
    fn test_a_reply_sent_after_the_answer_is_dropped_comes_back_to_the_task() {
        let (answer, reply, mut submitted) = unanswered(Some(OpId(1)));
        drop(answer);
        assert!(matches!(submitted.try_recv(), Ok(Command::Cancel(OpId(1)))));
        let late = reply.send(Ok(Response::Value(None)));
        assert!(late.is_err(), "the task would think the caller took it");
    }

    #[test]
    fn test_an_iterator_answered_before_the_drop_is_closed_by_the_answer() {
        let (answer, reply, mut submitted) = unanswered(Some(OpId(2)));
        let iterator = leveldb::engine::IterId(7);
        reply.send(Ok(Response::Iterator(iterator))).unwrap();
        drop(answer);
        assert!(matches!(
            submitted.try_recv(),
            Ok(Command::Fire(Request::CloseIterator(id))) if id == iterator
        ));
        assert!(submitted.try_recv().is_err());
    }
}
