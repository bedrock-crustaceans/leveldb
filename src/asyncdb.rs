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

use crate::db_iter::DBIterator;
use crate::snapshot::Snapshot;
use crate::types::LdbIterator;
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
    /// Flush pending changes and wait for in-flight operations submitted through this handle-family
    /// to finish.
    ///
    /// Unlike the old actor, there is no queue to "drain": every op already runs to completion on a
    /// pool thread and its future resolves independently. `close()` therefore simply flushes the DB
    /// (making all acknowledged writes durable in an L0 table) on a blocking thread. The database
    /// itself is closed — its background compaction thread joined — when the last `AsyncDB`/`AsyncIter`
    /// handle is dropped; that join is a BLOCKING operation and is deliberately handed off to a
    /// std::thread by `Drop` (never run on the async executor). See the per-backend `Drop` impls.
    pub async fn close(&self) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.flush()).await?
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

    pub async fn compact_range(&self, from: Vec<u8>, to: Vec<u8>) -> Result<()> {
        let db = self.db_handle();
        self.offload(move || db.compact_range(&from, &to)).await?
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
        })
    }
}

/// An asynchronous cursor over the database. Obtain one via `AsyncDB::new_iter()`.
///
/// The cursor owns a real [`DBIterator`] (which is `Send`). Each call to `next()` moves the iterator
/// onto a blocking-pool thread, advances it by one element there, and moves it back — so iteration
/// never blocks the async executor, while the public `next()` signature stays
/// `async fn next() -> Result<Option<(k, v)>>`.
///
/// Holding an `AsyncIter` keeps the database open (it holds an `AsyncDB` clone). Dropping it is
/// non-blocking: the `DBIterator` merely releases its snapshot and shared version/table handles.
pub struct AsyncIter {
    db: AsyncDB,
    // `Some` except transiently while a `next()` call has moved the iterator onto the pool. It is
    // always restored before `next()` returns, so it is only `None` if a previous `next()` was
    // dropped mid-flight (in which case the AsyncIter is being torn down anyway).
    iter: Option<DBIterator>,
}

impl AsyncIter {
    /// Returns the next key/value pair in order, or `Ok(None)` when the iterator is exhausted.
    /// Returns `Err(_)` if the blocking-offload machinery fails (e.g. the pool has shut down).
    pub async fn next(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let mut iter = match self.iter.take() {
            Some(it) => it,
            None => return Err(async_err("iterator is no longer usable")),
        };
        // Move the iterator onto a pool thread, advance one step, and move it back together with the
        // yielded pair. `DBIterator: Send` makes this sound.
        let (iter, kv) = self
            .db
            .offload(move || {
                let kv = LdbIterator::next(&mut iter);
                (iter, kv)
            })
            .await?;
        self.iter = Some(iter);
        Ok(kv)
    }
}
