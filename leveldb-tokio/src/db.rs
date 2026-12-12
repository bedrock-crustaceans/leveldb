use crate::cursor::Cursor;
use crate::entries::Entries;
use crate::files::{Files, MemFiles, StdFiles};
use crate::inner::Inner;
use crate::pending::Pending;
use crate::pool::IoPool;
use crate::reads::Reads;
use crate::snapshot::Snapshot;
use crate::task::{closed, spawn};
use leveldb::cursor::Bounds;
use leveldb::engine::{FromResponse, Request};
use leveldb::{Options, Property, ReadOptions, Result, WriteBatch, WriteOptions};
use leveldb_files::db_label;

use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::sync::{mpsc, oneshot};

/// A handle to a database run by a tokio task.
///
/// Each request method sends its request when called and returns a [`Pending`] future. The futures
/// are `'static` and borrow nothing, so several requests can be made before awaiting any of them.
///
/// Clones share the database. The task stops when the last handle, clone or iterator is dropped.
///
/// # Closing and dropping
///
/// [`close`](Db::close) and [`shutdown`](Db::shutdown) flush the memtable, release the database
/// lock and complete once it is released.
///
/// Dropping the last handle closes the database in the background without flushing. Unflushed
/// writes stay in the write-ahead log and are recovered at the next open. An open in the same
/// process retries the lock for [`Options::lock_retry`](leveldb::Options::lock_retry) before
/// failing with [`ErrorKind::Locked`](leveldb::ErrorKind::Locked).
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
    /// Must be called within a tokio runtime.
    ///
    /// # Errors
    ///
    /// Fails if the directory is locked by another handle, does not hold a database and
    /// `create_if_missing` is not set, already holds one and `error_if_exists` is set, or is
    /// corrupt.
    pub async fn open(path: impl AsRef<Path>, options: Options) -> Result<Db> {
        let options = options.default_label(db_label(path.as_ref()));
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

    /// Like [`open_with`](Db::open_with), with `io_threads` threads of its own for blocking file
    /// operations.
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

    /// Like [`open_with`](Db::open_with), running file operations on `pool`. Several databases can
    /// share one pool.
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
        let inner = Arc::new(Inner::new(commands, ids));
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

    /// Flushes the memtable and releases the database lock, even if other handles are alive.
    /// Later requests on any handle fail with [`ErrorKind::Closed`](leveldb::ErrorKind::Closed).
    /// Completes once the lock is released.
    ///
    /// # Errors
    ///
    /// Fails with the error that stopped the flush; the lock is released regardless.
    pub fn close(&self) -> Pending<()> {
        self.inner.call(Request::Close { flush: true })
    }

    /// Closes the database like [`close`](Db::close), consuming this handle.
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
        self.reads().get(key, options)
    }

    /// Reads the values of `keys`, returned in the same order.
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
        self.reads().get_many(keys, options)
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

    /// Takes a snapshot of the current state.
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
                leveldb::engine::Snapshot::from_response(response)
                    .map(|snapshot| Snapshot::new(inner, snapshot))
            }),
            Err(e) => Pending::failed(e),
        }
    }

    /// Streams every entry in key order, as of now. See [`range`](Db::range).
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> Entries {
        self.entries(Bounds::all())
    }

    /// Streams the entries whose keys are in `range`, in key order. Use [`rev`](Entries::rev) to
    /// go backwards.
    ///
    /// The stream sees the data as of its first poll. A read error is its last item.
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Entries {
        self.entries(Bounds::range(range))
    }

    /// Streams the entries whose keys start with `prefix`, in key order, as of now. See
    /// [`range`](Db::range).
    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> Entries {
        self.entries(Bounds::prefix(prefix))
    }

    fn entries(&self, bounds: Bounds) -> Entries {
        self.reads().entries(bounds)
    }

    fn reads(&self) -> Reads<'_> {
        Reads {
            inner: &self.inner,
            lease: None,
        }
    }

    /// Creates a seekable cursor over the current state.
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn cursor(&self) -> Pending<Cursor> {
        self.cursor_with(&Bounds::all(), ReadOptions::default())
    }

    /// Like [`cursor`](Db::cursor), for a cursor that only yields the keys in `bounds`, read with
    /// `options`.
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn cursor_with(&self, bounds: &Bounds, options: ReadOptions) -> Pending<Cursor> {
        self.reads().cursor(bounds, options)
    }
}
