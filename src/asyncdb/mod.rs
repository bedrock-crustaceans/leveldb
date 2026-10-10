//! Shared, runtime-independent core of the asynchronous database API.
//!
//! Since the thread-safety rewrite, `AsyncDB` is no longer an actor: there is no database thread,
//! no request/response enum, and no server loop. The underlying [`DB`] is fully `Send + Sync` and
//! exposes `&self` methods (`get`/`put`/`write`/`flush`/`compact_range`/`get_snapshot`/`new_iter`,
//! ...) that already support concurrent readers AND writers, with compaction on its own background
//! thread. `AsyncDB` is therefore just a thin `Clone` wrapper that runs each blocking DB operation
//! on the active runtime's blocking-offload primitive (see the per-backend files).
//!
//! Because `DB: Send + Sync`, offloaded operations run IN PARALLEL across the blocking pool: two
//! concurrent async `get`s can execute on two different pool threads at the same time, so the
//! single-thread serialization of the old actor is gone. Only the WAL append phase of writes is
//! internally serialized by the DB's own writer queue (group commit).
//!
//! This module holds the parts that do not depend on any particular runtime: the `AsyncDB` method
//! bodies (expressed in terms of the per-backend `offload`/`db_handle` primitives), the `AsyncIter`
//! cursor, and the `SnapshotRef` handle. Each per-backend file (`asyncdb_tokio`, `asyncdb_async_std`,
//! `asyncdb_agnostic`) provides only the `AsyncDB` struct definition, its constructor, its
//! blocking-offload primitive, and its `Drop`.

#[cfg(feature = "asyncdb-tokio")]
pub(crate) mod tokio;

#[cfg(feature = "asyncdb-async-std")]
pub(crate) mod async_std;

#[cfg(feature = "asyncdb-agnostic")]
pub(crate) mod agnostic;

use crate::db::db_iter::DBIterator;
use crate::db::snapshot::Snapshot;
use crate::{AsyncDB, Result, Status, StatusCode, WriteBatch};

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
    assert_send::<crate::DB>();
    assert_send::<SnapshotRef>();
}

/// A snapshot handle usable with `AsyncDB::get_at`. It owns a real database [`Snapshot`] (an RAII
/// handle registered in the DB's snapshot list); the snapshot stays pinned until every clone of
/// this `SnapshotRef` is dropped. Cloning is cheap (it shares the underlying snapshot).
#[derive(Clone)]
pub struct SnapshotRef(pub(crate) Snapshot);

impl AsyncDB {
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
    /// [`DB::close`]: crate::DB::close
    pub async fn close(&self) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.close()).await?
    }

    pub async fn put(&self, key: Vec<u8>, val: Vec<u8>) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.put(&key, &val)).await?
    }

    pub async fn delete(&self, key: Vec<u8>) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.delete(&key)).await?
    }

    pub async fn write(&self, batch: WriteBatch, sync: bool) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.write(batch, sync)).await?
    }

    pub async fn flush(&self) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.flush()).await?
    }

    pub async fn get(&self, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let db = self.db_handle();
        // Read against a current-state snapshot with get_at() so that read errors are surfaced to
        // the caller instead of being collapsed into `None` (as the infallible `DB::get()` would).
        self.offload(move || {
            let ss = db.get_snapshot();
            db.get_at(&ss, &key)
        })
        .await?
    }

    pub async fn get_at(&self, snapshot: SnapshotRef, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let db = self.db_handle();
        // Move the snapshot into the closure so its lifetime is pinned for the read; it is dropped
        // back on the pool thread afterwards (or returned to the caller via the SnapshotRef clone).
        self.offload(move || db.get_at(&snapshot.0, &key)).await?
    }

    pub async fn get_snapshot(&self) -> Result<SnapshotRef> {
        let db = self.db_handle();
        let ss = self.offload(move || db.get_snapshot()).await?;
        Ok(SnapshotRef(ss))
    }

    /// Release a snapshot. Snapshots are RAII handles that unregister themselves when the last
    /// clone is dropped, so this is equivalent to `drop(snapshot)`; it is kept for API
    /// compatibility. After the last clone is gone the snapshot is no longer usable.
    pub async fn drop_snapshot(&self, snapshot: SnapshotRef) -> Result<()> {
        drop(snapshot);
        Ok(())
    }

    /// See [`DB::compact_range`]: a `None` bound leaves that end of the range unbounded.
    pub async fn compact_range(&self, from: Option<Vec<u8>>, to: Option<Vec<u8>>) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.compact_range(from.as_deref(), to.as_deref()))
            .await?
    }

    /// Returns the approximate number of bytes of file system space used by keys in each of the
    /// given ranges. Each range is a `(start_key, limit_key)` pair.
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

    /// Create a new async iterator over the current state of the database. The returned `AsyncIter`
    /// yields key/value pairs in order via its `next()` method. The iterator is backed by a snapshot
    /// taken at creation time, so it is not affected by writes happening after creation.
    pub async fn new_iter(&self) -> Result<AsyncIter> {
        let db = self.db_handle();
        let iter = self.offload(move || db.new_iter()).await??;
        Ok(AsyncIter {
            db: self.clone(),
            iter: Some(iter),
            buf: std::collections::VecDeque::new(),
            exhausted: false,
            end: Ok(()),
        })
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

impl AsyncIter {
    /// Returns the next key/value pair in order, or `Ok(None)` when the iterator is exhausted.
    /// Returns `Err(_)` if the blocking-offload machinery fails (e.g. the pool has shut down), or
    /// if the iterator stopped at a read error such as a corrupt block, once every entry read
    /// before it has been returned; see [`DBIterator::try_next`].
    ///
    /// If this call's future is dropped before it resolves (cancellation), the `AsyncIter`
    /// becomes permanently unusable -- see the cancellation contract on [`AsyncIter`] itself.
    pub async fn next(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if let Some(kv) = self.buf.pop_front() {
            return Ok(Some(kv));
        }
        if self.exhausted {
            return self.end.clone().map(|()| None);
        }
        let mut iter = match self.iter.take() {
            Some(it) => it,
            None => return Err(async_err("iterator is no longer usable")),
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
