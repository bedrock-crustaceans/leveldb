use std::path::Path;
use std::sync::Arc;

use tokio::task::spawn_blocking;

use crate::asyncdb::async_err;
use crate::{Options, Result, DB};

/// `AsyncDB` makes it easy to use LevelDB from a tokio runtime.
///
/// It is a thin, cheaply-`Clone`able wrapper around a fully thread-safe [`DB`] shared via `Arc`.
/// Each method offloads its (blocking) database operation to `tokio::task::spawn_blocking`, so
/// operations run on tokio's blocking-thread pool. Because `DB: Send + Sync`, independent
/// operations — reads especially — execute IN PARALLEL across that pool; there is no single
/// database thread serializing them (only the DB's internal writer queue serializes the WAL append
/// phase of writes). The methods follow the main `DB` API closely; iteration is available via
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

    /// Run a blocking database operation on tokio's blocking-thread pool. Returns `Err` only if the
    /// offload machinery itself fails (the blocking task panicked or was cancelled); the operation's
    /// own `Result` is the `T` returned on success.
    pub(crate) async fn offload<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        spawn_blocking(f)
            .await
            .map_err(|e| async_err(e.to_string()))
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
    use std::future::Future;

    fn new_db() -> AsyncDB {
        AsyncDB::new("testdb", options::in_memory()).unwrap()
    }

    fn block_on<F: Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn test_async_get_returns_result() {
        block_on(async {
            let db = new_db();
            // Missing key returns Ok(None), present key returns Ok(Some(..)).
            assert_eq!(db.get(b"missing".to_vec()).await, Ok(None));
            db.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
            assert_eq!(db.get(b"k".to_vec()).await, Ok(Some(b"v".to_vec())));
            db.close().await.unwrap();
        });
    }

    #[test]
    fn test_get_at_rejects_foreign_snapshot() {
        block_on(async {
            let a = AsyncDB::new("a", options::in_memory()).unwrap();
            let b = AsyncDB::new("b", options::in_memory()).unwrap();
            a.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
            let foreign = b.get_snapshot().await.unwrap();
            let e = a.get_at(foreign.clone(), b"k".to_vec()).await.unwrap_err();
            assert_eq!(e.code, crate::StatusCode::InvalidArgument, "{e}");
            assert_eq!(b.get_at(foreign, b"k".to_vec()).await, Ok(None));
            a.close().await.unwrap();
            b.close().await.unwrap();
        });
    }

    #[test]
    fn test_close_completes_pending_ops() {
        // Every acknowledged operation completes without hanging, and after close() the writes are
        // durable: concurrent ops all resolve, close() flushes, and readback sees every write.
        block_on(async {
            let db = new_db();
            let mut handles = vec![];
            for i in 0..16u8 {
                let db = db.clone();
                handles.push(tokio::spawn(async move { db.put(vec![i], vec![i]).await }));
            }
            for h in handles {
                h.await.unwrap().unwrap();
            }
            db.close().await.unwrap();
            // All acknowledged writes are visible after close().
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
            // Dropping the only handle must hand off the (blocking) DB close without blocking or
            // panicking on the executor thread.
            drop(db);
            tokio::task::yield_now().await;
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
    fn test_cancelled_next_poisons_iterator() {
        // Exercises the cancellation contract documented on `AsyncIter`/`AsyncIter::next()`:
        // the `iter` field is only restored once its offloaded future resolves, so if that future
        // is dropped mid-flight (e.g. via `JoinHandle::abort()`, or any executor-level
        // cancellation such as `select!`/`timeout`), the in-flight spawn_blocking task still runs
        // to completion on its own thread, but its result (the restored iterator) is discarded
        // because nothing is polling for it anymore. The AsyncIter is left with `iter: None`
        // permanently, so every subsequent `next()` call returns an error instead of hanging or
        // panicking. This test confirms that documented behavior explicitly.
        block_on(async {
            let db = new_db();
            for i in 0..64u8 {
                db.put(vec![i], vec![i]).await.unwrap();
            }
            let mut iter = db.new_iter().await.unwrap();

            // Prime the pump: consume the first batch so the *second* call to next() is the one we
            // cancel (it will need to offload again since ITER_BATCH_SIZE == 32 < 64 keys).
            for _ in 0..ITER_BATCH_SIZE_FOR_TEST {
                iter.next().await.unwrap();
            }

            // Cancel a fresh next() call while its offload is (probably) still in flight. This is
            // inherently timing-dependent for actually landing mid-flight, but the poisoning
            // outcome below holds regardless of exactly when the abort happens, since `next()`
            // never partially restores `iter`.
            let mut fut = Box::pin(iter.next());
            use std::future::Future;
            use std::task::{Context, Poll};
            let waker = futures_noop_waker();
            let mut cx = Context::from_waker(&waker);
            let _ = fut.as_mut().poll(&mut cx); // poll once to kick off the offload, then abandon it
            drop(fut);

            // The iterator is now poisoned: every further call fails cleanly rather than hanging.
            let res = iter.next().await;
            assert!(
                res.is_err(),
                "expected poisoned iterator to error, got {:?}",
                res
            );
            let res2 = iter.next().await;
            assert!(res2.is_err(), "poisoning must be permanent, not one-shot");

            drop(iter);
            db.close().await.unwrap();
        });
    }

    // Small constant mirroring the crate-private ITER_BATCH_SIZE, kept local to this test so it
    // doesn't need to reach into `asyncdb::mod`'s private constant.
    const ITER_BATCH_SIZE_FOR_TEST: usize = 32;

    fn futures_noop_waker() -> std::task::Waker {
        use std::task::{RawWaker, RawWakerVTable, Waker};
        fn no_op(_: *const ()) {}
        fn clone(_: *const ()) -> RawWaker {
            raw_waker()
        }
        fn raw_waker() -> RawWaker {
            static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, no_op, no_op, no_op);
            RawWaker::new(std::ptr::null(), &VTABLE)
        }
        unsafe { Waker::from_raw(raw_waker()) }
    }

    #[test]
    fn test_concurrent_gets_run_in_parallel() {
        // Many concurrent async gets over a populated DB all complete correctly, executing across
        // tokio's blocking pool rather than being serialized by a single database thread. Only
        // correctness of N concurrent ops is asserted (no timing assertions, which would be flaky).
        block_on(async {
            let db = new_db();
            for i in 0..64u8 {
                db.put(vec![i], vec![i, i, i]).await.unwrap();
            }
            let mut handles = vec![];
            for i in 0..64u8 {
                let db = db.clone();
                handles.push(tokio::spawn(async move { db.get(vec![i]).await }));
            }
            for (i, h) in handles.into_iter().enumerate() {
                let got = h.await.unwrap().unwrap();
                assert_eq!(got, Some(vec![i as u8, i as u8, i as u8]));
            }
            db.close().await.unwrap();
        });
    }

    // An iterator that stops at a read error returns every entry it read before it, then the
    // error, and keeps returning the error.
    #[test]
    fn test_async_iteration_reports_read_error() {
        use crate::StatusCode;
        use std::io::{Read, Write};

        let opt = options::in_memory();
        let name = Path::new("corruptdb");
        {
            let db = DB::open(name, opt.clone()).unwrap();
            for i in 0..200 {
                db.put(format!("k{:04}", i).as_bytes(), &[b'v'; 100])
                    .unwrap();
            }
            db.flush().unwrap();
        }
        let table = opt
            .env
            .children(name)
            .unwrap()
            .into_iter()
            .find(|f| f.extension().is_some_and(|e| e == "ldb"))
            .unwrap();
        let path = name.join(table);
        let mut contents = vec![];
        opt.env
            .open_sequential_file(&path)
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        let mid = contents.len() / 2;
        contents[mid] ^= 0x80;
        let mut f = opt.env.open_writable_file(&path).unwrap();
        f.write_all(&contents).unwrap();
        f.flush().unwrap();
        drop(f);

        block_on(async {
            let db = AsyncDB::new(name, opt).unwrap();
            let mut iter = db.new_iter().await.unwrap();
            let mut n = 0;
            let err = loop {
                match iter.next().await {
                    Ok(Some(_)) => n += 1,
                    Ok(None) => panic!("the read error must be reported"),
                    Err(e) => break e,
                }
            };
            // More than one batch is returned before the error.
            assert!(40 < n && n < 200, "{n} entries before the error");
            assert_eq!(err.code, StatusCode::Corruption, "{err}");
            assert_eq!(iter.next().await.unwrap_err(), err);
            db.close().await.unwrap();
        });
    }
}
