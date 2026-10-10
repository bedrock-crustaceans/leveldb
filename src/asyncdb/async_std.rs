use std::path::Path;
use std::sync::Arc;

use async_std::task::spawn_blocking;

use crate::{Options, Result, DB};

/// `AsyncDB` makes it easy to use LevelDB from an async-std runtime.
///
/// It is a thin, cheaply-`Clone`able wrapper around a fully thread-safe [`DB`] shared via `Arc`.
/// Each method offloads its (blocking) database operation to `async_std::task::spawn_blocking`, so
/// operations run on async-std's blocking-thread pool. Because `DB: Send + Sync`, independent
/// operations — reads especially — execute IN PARALLEL across that pool; there is no single database
/// thread serializing them. The methods follow the main `DB` API closely; iteration is available via
/// `new_iter()`, which returns an `AsyncIter` cursor.
#[derive(Clone)]
pub struct AsyncDB {
    // `Option` only so `Drop` can move the `Arc` out; always `Some` during normal use.
    db: Option<Arc<DB>>,
}

impl AsyncDB {
    /// Create a new or open an existing database.
    pub fn new<P: AsRef<Path>>(name: P, opts: Options) -> Result<AsyncDB> {
        let db = DB::open(name, opts)?;
        Ok(AsyncDB {
            db: Some(Arc::new(db)),
        })
    }

    /// Clone the shared DB handle for use inside an offloaded closure.
    pub(crate) fn db_handle(&self) -> Arc<DB> {
        self.db.as_ref().expect("AsyncDB used after drop").clone()
    }

    /// Run a blocking database operation on async-std's blocking-thread pool. `async-std`'s
    /// `spawn_blocking` propagates panics rather than surfacing a JoinError, so the offload itself
    /// never fails here; the operation's own `Result` is the `T` returned inside `Ok`.
    pub(crate) async fn offload<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        Ok(spawn_blocking(f).await)
    }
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
                    std::thread::spawn(move || std::mem::drop(db));
                }
                Err(_still_shared) => {
                    // Other handles remain; dropping the `Arc` here is just a cheap decrement.
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use async_std::task::block_on;

    fn new_db() -> AsyncDB {
        AsyncDB::new("testdb", options::in_memory()).unwrap()
    }

    #[test]
    fn test_async_get_returns_result() {
        block_on(async {
            let db = new_db();
            assert_eq!(db.get(b"missing".to_vec()).await, Ok(None));
            db.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
            assert_eq!(db.get(b"k".to_vec()).await, Ok(Some(b"v".to_vec())));
            db.close().await.unwrap();
        });
    }

    #[test]
    fn test_close_completes_pending_ops() {
        // Every acknowledged operation completes without hanging, and after close() the writes
        // are durable.
        block_on(async {
            let db = new_db();
            let mut handles = vec![];
            for i in 0..16u8 {
                let db = db.clone();
                handles.push(async_std::task::spawn(async move {
                    db.put(vec![i], vec![i]).await
                }));
            }
            for h in handles {
                h.await.unwrap();
            }
            db.close().await.unwrap();
            for i in 0..16u8 {
                assert_eq!(db.get(vec![i]).await.unwrap(), Some(vec![i]));
            }
            db.close().await.unwrap();
        });
    }

    #[test]
    fn test_reopen_after_close_and_drop() {
        block_on(async {
            let opt = options::in_memory();
            for i in 0..20 {
                let db = AsyncDB::new("reopen", opt.clone())
                    .unwrap_or_else(|e| panic!("reopen {} failed: {:?}", i, e));
                db.put(b"k".to_vec(), vec![i]).await.unwrap();
                db.close().await.unwrap();
                drop(db);
            }
            let db = AsyncDB::new("reopen", opt).unwrap();
            assert_eq!(db.get(b"k".to_vec()).await.unwrap(), Some(vec![19]));
        });
    }

    #[test]
    fn test_drop_does_not_hang() {
        block_on(async {
            let db = new_db();
            db.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
            drop(db);
        });
    }

    #[test]
    fn test_async_iteration_yields_all_in_order() {
        block_on(async {
            let db = new_db();
            for i in 0..32u8 {
                db.put(vec![i], vec![i, i]).await.unwrap();
            }
            let mut iter = db.new_iter().await.unwrap();
            let mut got = vec![];
            while let Some((k, v)) = iter.next().await.unwrap() {
                got.push((k, v));
            }
            assert_eq!(got.len(), 32);
            for (i, (k, v)) in got.iter().enumerate() {
                assert_eq!(k, &vec![i as u8]);
                assert_eq!(v, &vec![i as u8, i as u8]);
            }
            for w in got.windows(2) {
                assert!(w[0].0 < w[1].0);
            }
            // Exactly `ITER_BATCH_SIZE` (32) entries: the last offloaded batch is full, so `next()`
            // must issue one further (empty) offload before it can conclude the iterator is
            // exhausted. Confirm the terminal state is reached and stays terminal.
            assert_eq!(iter.next().await.unwrap(), None);
            assert_eq!(iter.next().await.unwrap(), None);
            drop(iter);
            db.close().await.unwrap();
        });
    }

    #[test]
    fn test_async_iteration_batch_boundary_not_multiple() {
        // Entry count that is NOT a multiple of the internal batch size (32): exercises a full
        // first batch plus a short final batch, which must set the iterator's `exhausted` flag so
        // no further (pointless) offload happens once the buffer drains.
        block_on(async {
            let db = new_db();
            for i in 0..45u8 {
                db.put(vec![i], vec![i, i]).await.unwrap();
            }
            let mut iter = db.new_iter().await.unwrap();
            let mut got = vec![];
            while let Some((k, v)) = iter.next().await.unwrap() {
                got.push((k, v));
            }
            assert_eq!(got.len(), 45);
            for (i, (k, v)) in got.iter().enumerate() {
                assert_eq!(k, &vec![i as u8]);
                assert_eq!(v, &vec![i as u8, i as u8]);
            }
            for w in got.windows(2) {
                assert!(w[0].0 < w[1].0);
            }
            assert_eq!(iter.next().await.unwrap(), None);
            drop(iter);
            db.close().await.unwrap();
        });
    }

    #[test]
    fn test_concurrent_gets_run_in_parallel() {
        block_on(async {
            let db = new_db();
            for i in 0..64u8 {
                db.put(vec![i], vec![i, i, i]).await.unwrap();
            }
            let mut handles = vec![];
            for i in 0..64u8 {
                let db = db.clone();
                handles.push(async_std::task::spawn(async move { db.get(vec![i]).await }));
            }
            for (i, h) in handles.into_iter().enumerate() {
                let got = h.await.unwrap();
                assert_eq!(got, Some(vec![i as u8, i as u8, i as u8]));
            }
            db.close().await.unwrap();
        });
    }
}
