use async_std::task::spawn_blocking;

use crate::Result;

/// Offloads blocking database operations to async-std's blocking-thread pool.
#[derive(Clone)]
pub(crate) struct Backend;

impl Backend {
    pub(crate) fn new() -> Backend {
        Backend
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

#[cfg(test)]
mod tests {
    use crate::{options, AsyncDB};
    use async_std::task::block_on;

    fn new_db() -> AsyncDB {
        AsyncDB::new("testdb", options::in_memory()).unwrap()
    }

    #[test]
    fn test_iter_at_snapshot_and_maybe_compact() {
        block_on(async {
            let opt = crate::Options {
                compaction_mode: crate::CompactionMode::Manual,
                ..options::in_memory()
            };
            let db = AsyncDB::open("iter_at", opt).await.unwrap();
            db.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
            let snapshot = db.get_snapshot().await.unwrap();
            db.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
            db.flush().await.unwrap();
            db.maybe_compact().await.unwrap();

            let mut iter = db.new_iter_at(&snapshot).await.unwrap();
            assert_eq!(
                iter.next().await.unwrap(),
                Some((b"a".to_vec(), b"1".to_vec()))
            );
            assert_eq!(iter.next().await.unwrap(), None);
            drop(iter);
            db.close().await.unwrap();
        });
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
