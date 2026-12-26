//! Shared, runtime-independent core of the asynchronous database API.
//!
//! `AsyncDB` is not an actor: there is no database thread, no request/response enum, and no server
//! loop. The underlying [`DB`] is fully `Send + Sync` and its `&self` methods already support
//! concurrent readers AND writers, with compaction on its own background thread. `AsyncDB` is
//! therefore just a thin `Clone` wrapper that runs each blocking DB operation on the active
//! runtime's blocking-offload primitive.
//!
//! Because `DB: Send + Sync`, offloaded operations run IN PARALLEL across the blocking pool: two
//! concurrent async `get`s can execute on two different pool threads at the same time. Only the WAL
//! append phase of writes is internally serialized by the DB's own writer queue (group commit).
//!
//! This module holds everything that does not depend on any particular runtime: the `AsyncDB`
//! handle, its methods and the `AsyncIter` cursor. Each per-backend file (`tokio`, `async_std`,
//! `agnostic`) provides only a `Backend` type with the blocking-offload primitive.

#[cfg(feature = "asyncdb-tokio")]
pub(crate) mod tokio;
#[cfg(feature = "asyncdb-tokio")]
use self::tokio::Backend;

#[cfg(feature = "asyncdb-async-std")]
pub(crate) mod async_std;
#[cfg(feature = "asyncdb-async-std")]
use self::async_std::Backend;

#[cfg(feature = "asyncdb-agnostic")]
pub(crate) mod agnostic;
#[cfg(feature = "asyncdb-agnostic")]
use self::agnostic::Backend;

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::db::db_iter::DBIterator;
use crate::db::snapshot::Snapshot;
use crate::{DB, Options, Result, Status, StatusCode, WriteBatch};

/// Build an `AsyncError` status with the given message.
pub(crate) fn async_err(msg: impl Into<String>) -> Status {
    Status {
        code: StatusCode::AsyncError,
        err: msg.into(),
    }
}

// --- Compile-time proof that the types moved across the blocking pool are `Send`. ---
//
// Offloaded closures move an `Arc<DB>` (and, for `get_at`, a `Snapshot`) onto a pool thread, and
// `AsyncIter::next` moves a whole `DBIterator` in and out of the pool on every step. All of these
// must be `Send`. `DBIterator` became `Send` once the boxed iterators inside its `MergingIter` were
// declared `Box<dyn LdbIterator + Send>` (the concrete memtable/table/block iterators were already
// `Send` after the earlier phases). These assertions fail to compile if that ever regresses.
#[allow(dead_code)]
fn assert_send<T: Send>() {}
#[allow(dead_code)]
fn _static_assertions() {
    assert_send::<DBIterator>();
    assert_send::<Snapshot>();
    assert_send::<DB>();
}

/// `AsyncDB` makes it easy to use LevelDB from async code.
///
/// It is a thin, cheaply-`Clone`able wrapper around a fully thread-safe [`DB`] shared via `Arc`.
#[cfg_attr(
    feature = "asyncdb-tokio",
    doc = "Each method offloads its (blocking) database operation to \
           `tokio::task::spawn_blocking`, so operations run on tokio's blocking-thread pool."
)]
#[cfg_attr(
    feature = "asyncdb-async-std",
    doc = "Each method offloads its (blocking) database operation to \
           `async_std::task::spawn_blocking`, so operations run on async-std's blocking-thread \
           pool."
)]
#[cfg_attr(
    feature = "asyncdb-agnostic",
    doc = "It works under ANY async runtime (tokio, async-std, or the smol/async-executor/\
           futures-lite family that bevy uses): each method offloads its (blocking) database \
           operation to a small internal pool of plain threads, and every future it returns can \
           be awaited from any executor."
)]
/// Because `DB: Send + Sync`, independent operations — reads especially — execute IN PARALLEL
/// across that pool; there is no single database thread serializing them (only the DB's internal
/// writer queue serializes the WAL append phase of writes). The methods follow the [`DB`] API
/// closely; iteration is available via [`new_iter`](AsyncDB::new_iter), which returns an
/// [`AsyncIter`] cursor.
///
/// # Errors
///
/// Each method returns the error of the [`DB`] method it runs, and an
/// [`AsyncError`](StatusCode::AsyncError) error if the blocking pool could not run that method to
/// completion (e.g. because it panicked, or the pool has shut down).
#[derive(Clone)]
pub struct AsyncDB {
    // `Option` only so `Drop` can move the `Arc` out; always `Some` during normal use.
    db: Option<Arc<DB>>,
    backend: Backend,
}

impl Drop for AsyncDB {
    // Dropping a non-last clone is just a cheap `Arc` decrement (handled below). Dropping the
    // LAST handle across all clones hands the blocking teardown (WAL buffer flush, lock release,
    // background compaction thread join) off to a detached `std::thread` so `Drop` itself never
    // blocks the async executor. This is best-effort: the lock is released only once that thread
    // runs, and if the process exits immediately afterwards the teardown may not run to completion.
    // Await `close()` beforehand to have the data durable and the lock released before the drop.
    fn drop(&mut self) {
        if let Some(db) = self.db.take() {
            // `Arc::try_unwrap` (rather than a `strong_count() == 1` check followed by a separate
            // drop) is required for correctness: if two clones are dropped concurrently, a
            // check-then-drop race could let both threads observe `strong_count() == 2` and both
            // take the "not last" path, in which case whichever of the two ordinary `Arc` drops
            // actually performs the final decrement would run the blocking `DB::Drop` inline on its
            // own thread (possibly the async executor). `try_unwrap` atomically combines the
            // "am I last" check with the extraction, so exactly one of the racing drops succeeds.
            match Arc::try_unwrap(db) {
                Ok(db) => {
                    std::thread::spawn(move || drop(db));
                }
                Err(_still_shared) => {
                    // Other handles remain; dropping the `Arc` here is just a cheap decrement.
                }
            }
        }
    }
}

impl fmt::Debug for AsyncDB {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncDB")
            .field("db", &self.db)
            .finish_non_exhaustive()
    }
}

impl AsyncDB {
    /// Opens or creates a database, like [`DB::open`], blocking the calling thread while it
    /// recovers. In async code prefer [`open`](AsyncDB::open), which does that on the blocking
    /// pool.
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::open`].
    pub fn new<P: AsRef<Path>>(name: P, opts: Options) -> Result<AsyncDB> {
        let db = DB::open(name, opts)?;
        Ok(AsyncDB {
            db: Some(Arc::new(db)),
            backend: Backend::new(),
        })
    }

    /// Opens or creates a database, like [`DB::open`], running the open (which recovers the
    /// write-ahead log and may compact) on the blocking pool.
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::open`], or an `AsyncError` error if the blocking pool could not
    /// run it to completion.
    pub async fn open<P: AsRef<Path>>(name: P, opts: Options) -> Result<AsyncDB> {
        let backend = Backend::new();
        let name = name.as_ref().to_path_buf();
        let db = backend.offload(move || DB::open(name, opts)).await??;
        Ok(AsyncDB {
            db: Some(Arc::new(db)),
            backend,
        })
    }

    /// Clone the shared DB handle for use inside an offloaded closure.
    fn db_handle(&self) -> Arc<DB> {
        self.db.as_ref().expect("AsyncDB used after drop").clone()
    }

    /// Runs a blocking database operation on the backend's blocking pool. Returns `Err` only if
    /// the offload machinery itself fails; the operation's own `Result` is the `T` returned on
    /// success.
    pub(crate) async fn offload<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.backend.offload(f).await
    }

    /// Close the database: run [`DB::close`] on the blocking pool and wait for it. Once the returned
    /// future resolves, every write acknowledged before the call is durable and the database lock
    /// is released, so the same path can be opened again right away, even while `AsyncDB` clones
    /// or `AsyncIter`s of this handle are still alive. What those handles can still do, and what a
    /// second `close()` does, is described on [`DB::close`].
    ///
    /// Dropping the last handle without calling `close()` also closes the database, but on a
    /// detached thread: the lock may still be held for a moment after the drop, and the teardown
    /// may not finish at all if the process exits first.
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::close`], or an `AsyncError` error if the blocking pool could not
    /// run it to completion.
    pub async fn close(&self) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.close()).await?
    }

    /// See [`DB::put`].
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::put`], or an `AsyncError` error if the blocking pool could not
    /// run it to completion.
    pub async fn put(&self, key: Vec<u8>, val: Vec<u8>) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.put(&key, &val)).await?
    }

    /// See [`DB::delete`].
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::delete`], or an `AsyncError` error if the blocking pool could not
    /// run it to completion.
    pub async fn delete(&self, key: Vec<u8>) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.delete(&key)).await?
    }

    /// See [`DB::write`].
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::write`], or an `AsyncError` error if the blocking pool could not
    /// run it to completion.
    pub async fn write(&self, batch: WriteBatch, sync: bool) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.write(batch, sync)).await?
    }

    /// See [`DB::flush`].
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::flush`], or an `AsyncError` error if the blocking pool could not
    /// run it to completion.
    pub async fn flush(&self) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.flush()).await?
    }

    /// Reads the latest value for `key`; see [`DB::try_get`]. A read error is returned, not
    /// reported as `None`.
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::try_get`], such as a read error, or an `AsyncError` error if the
    /// blocking pool could not run it to completion.
    pub async fn get(&self, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let db = self.db_handle();
        self.offload(move || db.try_get(&key)).await?
    }

    /// See [`DB::get_at`].
    ///
    /// # Errors
    ///
    /// Returns an `InvalidArgument` error for a snapshot taken from another database handle, any
    /// other error of [`DB::get_at`], or an `AsyncError` error if the blocking pool could not run
    /// it to completion.
    pub async fn get_at(&self, snapshot: &Snapshot, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let db = self.db_handle();
        // The clone keeps the snapshot pinned while the read runs on the pool, even if the
        // caller's future is dropped.
        let snapshot = snapshot.clone();
        self.offload(move || db.get_at(&snapshot, &key)).await?
    }

    /// See [`DB::get_snapshot`].
    ///
    /// # Errors
    ///
    /// Returns an `AsyncError` error if the blocking pool could not run it to completion; taking a
    /// snapshot cannot fail otherwise.
    pub async fn get_snapshot(&self) -> Result<Snapshot> {
        let db = self.db_handle();
        self.offload(move || db.get_snapshot()).await
    }

    /// See [`DB::get_property`].
    ///
    /// # Errors
    ///
    /// Returns an `AsyncError` error if the blocking pool could not run it to completion; an
    /// unknown property is `Ok(None)`, not an error.
    pub async fn get_property(&self, name: &str) -> Result<Option<String>> {
        let db = self.db_handle();
        let name = name.to_owned();
        self.offload(move || db.get_property(&name)).await
    }

    /// Returns the approximate number of bytes of file system space used by keys in each of the
    /// given ranges. Each range is a `(start_key, limit_key)` pair. See
    /// [`DB::get_approximate_sizes`].
    ///
    /// # Errors
    ///
    /// Returns an `AsyncError` error if the blocking pool could not run it to completion; the
    /// estimate cannot fail otherwise.
    pub async fn get_approximate_sizes(&self, ranges: Vec<(Vec<u8>, Vec<u8>)>) -> Result<Vec<u64>> {
        let db = self.db_handle();
        self.offload(move || {
            let range_refs: Vec<(&[u8], &[u8])> = ranges
                .iter()
                .map(|(s, l)| (s.as_slice(), l.as_slice()))
                .collect();
            db.get_approximate_sizes(&range_refs)
        })
        .await
    }

    /// See [`DB::compact_range`]: a `None` bound leaves that end of the range unbounded.
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::compact_range`], or an `AsyncError` error if the blocking pool
    /// could not run it to completion.
    pub async fn compact_range(&self, from: Option<Vec<u8>>, to: Option<Vec<u8>>) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.compact_range(from.as_deref(), to.as_deref()))
            .await?
    }

    /// See [`DB::maybe_compact`].
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::maybe_compact`], or an `AsyncError` error if the blocking pool
    /// could not run it to completion.
    pub async fn maybe_compact(&self) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.maybe_compact()).await?
    }

    /// See [`DB::compact_step`]. The work runs on the blocking pool, so the budget bounds how long
    /// a pool thread is busy, not how long the returned future takes to resolve.
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::compact_step`], or an `AsyncError` error if the blocking pool
    /// could not run it to completion.
    pub async fn compact_step(&self, budget: Duration) -> Result<bool> {
        let db = self.db_handle();
        self.offload(move || db.compact_step(budget)).await?
    }

    /// Create a new async iterator over the current state of the database. The returned `AsyncIter`
    /// yields key/value pairs in order via its `next()` method. The iterator is backed by a snapshot
    /// taken at creation time, so it is not affected by writes happening after creation.
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::new_iter`], or an `AsyncError` error if the blocking pool could
    /// not run it to completion.
    pub async fn new_iter(&self) -> Result<AsyncIter> {
        let db = self.db_handle();
        let iter = self.offload(move || db.new_iter()).await??;
        Ok(self.async_iter(iter))
    }

    /// Create a new async iterator over the database as of `snapshot`; see [`DB::new_iter_at`].
    ///
    /// # Errors
    ///
    /// Returns the error of [`DB::new_iter_at`], such as an `InvalidArgument` error for a snapshot
    /// taken from another database handle, or an `AsyncError` error if the blocking pool could not
    /// run it to completion.
    pub async fn new_iter_at(&self, snapshot: &Snapshot) -> Result<AsyncIter> {
        let db = self.db_handle();
        let snapshot = snapshot.clone();
        let iter = self.offload(move || db.new_iter_at(&snapshot)).await??;
        Ok(self.async_iter(iter))
    }

    fn async_iter(&self, iter: DBIterator) -> AsyncIter {
        AsyncIter {
            db: self.clone(),
            iter: Some(iter),
            buf: std::collections::VecDeque::new(),
            exhausted: false,
            end: Ok(()),
        }
    }
}

/// Number of entries fetched per offload round-trip by `AsyncIter::next()`. Advancing an iterator
/// one entry at a time would pay a full blocking-pool round-trip (queue submission + context
/// switch to a pool thread + result channel round-trip) per entry, which dominates cost for cheap
/// in-memory steps. Instead each offload advances the underlying iterator up to this many entries
/// in one pool-thread visit and hands the whole batch back; `next()` then serves entries out of
/// that local buffer until it runs dry.
const ITER_BATCH_SIZE: usize = 32;

/// An asynchronous cursor over the database. Obtain one via `AsyncDB::new_iter()`.
///
/// The cursor owns a real [`DBIterator`] (which is `Send`). Each time its local buffer runs dry,
/// `next()` moves the iterator onto a blocking-pool thread, advances it by up to
/// `ITER_BATCH_SIZE` elements there in one round-trip, and moves it back along with the batch —
/// so iteration never blocks the async executor, while the public `next()` signature stays
/// `async fn next() -> Result<Option<(k, v)>>` and yields entries one at a time, in order,
/// identical to calling the underlying `DBIterator` directly.
///
/// Holding an `AsyncIter` keeps the database open (it holds an `AsyncDB` clone). Dropping it is
/// non-blocking: the `DBIterator` merely releases its snapshot and shared version/table handles.
///
/// **Cancellation contract**: while a `next()` call has offloaded the cursor onto the blocking
/// pool, dropping that call's future (e.g. via `tokio::time::timeout`, `select!`, or an explicit
/// abort) before it resolves leaves the `AsyncIter` permanently unusable. The in-flight
/// pool-thread work still runs to completion, but nothing is left to receive it, so the iterator
/// state can't be restored. Every subsequent `next()` call on that same `AsyncIter` returns
/// `Err`. This is a property of a value that must move to another thread and back to make
/// progress: there is no partial/resumable state to fall back to. Callers who need to bound a
/// `next()` call's latency must be prepared to discard the whole `AsyncIter` (not just retry
/// `next()`) if the call is cancelled.
pub struct AsyncIter {
    db: AsyncDB,
    // `Some` except transiently while a `next()` call has moved the iterator onto the pool. It is
    // always restored before `next()` returns, so it is only `None` if a previous `next()` was
    // dropped mid-flight (in which case the AsyncIter is being torn down anyway).
    iter: Option<DBIterator>,
    // Entries fetched by the last offloaded batch that haven't been handed out yet, oldest first.
    buf: std::collections::VecDeque<(Vec<u8>, Vec<u8>)>,
    // Set once a batch comes back shorter than `ITER_BATCH_SIZE`, which can only happen when the
    // underlying iterator ran out of entries or stopped at a read error mid-batch. Once set,
    // `next()` never offloads again (there is nothing more to fetch and doing so would be a wasted
    // round-trip); it just drains `buf` and then returns `end` forever, matching a terminal
    // iterator's contract.
    exhausted: bool,
    // How the iteration ended: `Ok(())`, or the read error that stopped the iterator.
    end: Result<()>,
}

impl fmt::Debug for AsyncIter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncIter")
            .field("iter", &self.iter)
            .field("buffered", &self.buf.len())
            .field("exhausted", &self.exhausted)
            .finish_non_exhaustive()
    }
}

impl AsyncIter {
    /// Returns the next key/value pair in order, or `Ok(None)` when the iterator is exhausted.
    ///
    /// If this call's future is dropped before it resolves (cancellation), the `AsyncIter`
    /// becomes permanently unusable -- see the cancellation contract on [`AsyncIter`] itself.
    ///
    /// # Errors
    ///
    /// Returns the read error, such as a corrupt block, that stopped the iterator, once every entry
    /// read before it has been returned; see [`DBIterator::try_next`]. Returns an `AsyncError`
    /// error if the blocking-offload machinery fails (e.g. the pool has shut down), and on every
    /// call after a cancelled one.
    pub async fn next(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if let Some(kv) = self.buf.pop_front() {
            return Ok(Some(kv));
        }
        if self.exhausted {
            return self.end.clone().map(|()| None);
        }
        let Some(mut iter) = self.iter.take() else {
            return Err(async_err("iterator is no longer usable"));
        };
        // Move the iterator onto a pool thread, advance up to ITER_BATCH_SIZE steps, and move it
        // back together with the batch of yielded pairs and how it ended. `DBIterator: Send` makes
        // this sound.
        let (iter, batch, end) = self
            .db
            .offload(move || {
                let mut batch = Vec::with_capacity(ITER_BATCH_SIZE);
                let mut end = Ok(());
                while batch.len() < ITER_BATCH_SIZE {
                    match iter.try_next() {
                        Ok(Some(kv)) => batch.push(kv),
                        Ok(None) => break,
                        Err(e) => {
                            end = Err(e);
                            break;
                        }
                    }
                }
                (iter, batch, end)
            })
            .await?;
        self.iter = Some(iter);
        if batch.len() < ITER_BATCH_SIZE {
            // Short batch: the underlying iterator ran out or failed partway through. Remember
            // this so we never issue another (pointless) offload once `buf` is drained again.
            self.exhausted = true;
            self.end = end;
        }
        self.buf = batch.into();
        match self.buf.pop_front() {
            Some(kv) => Ok(Some(kv)),
            None => self.end.clone().map(|()| None),
        }
    }
}
