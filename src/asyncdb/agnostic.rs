use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::asyncdb::async_err;
use crate::{Options, Result, DB};

/// A unit of work for the blocking pool: a boxed closure run on a pool thread. The closure itself
/// captures the response channel, so the pool needs no knowledge of result types.
type Job = Box<dyn FnOnce() + Send + 'static>;

/// Bound on the pool's work queue. Small: it only exists to hand jobs to workers, not to buffer a
/// backlog (submitters await when it is momentarily full).
const POOL_QUEUE_SIZE: usize = 32;

/// A tiny, runtime-agnostic blocking-thread pool.
///
/// It depends on NO async runtime: workers are plain `std::thread`s pulling jobs off an
/// `async-channel` work queue (whose `send` future is executor-agnostic on the submitting side,
/// while the worker side uses plain blocking `recv_blocking`).
///
/// * Threads are spawned lazily, up to `min(4, available_parallelism)`: each submission spawns one
///   more detached worker until the cap is reached.
/// * Shutdown is automatic: the handle-family's `AsyncDB` clones (and `AsyncIter`s, which hold an
///   `AsyncDB` clone) collectively own the pool via `Arc`. When the last one is dropped, the job
///   channel's sender side closes, `recv_blocking` returns `Err`, and every worker exits on its
///   own. Nothing joins or blocks in `Drop`.
struct BlockingPool {
    send: async_channel::Sender<Job>,
    recv: async_channel::Receiver<Job>,
    spawned: AtomicUsize,
    // Sticky: set exactly once a `thread::Builder::spawn` call has actually succeeded, and never
    // cleared afterwards. Unlike `spawned` (which is incremented as a *reservation* before the
    // spawn attempt and decremented again if it fails), this is the only source of truth for "a
    // worker really exists". Needed because, under concurrent first-time submitters, one caller's
    // in-flight-but-not-yet-failed reservation could otherwise make `spawned` look nonzero to
    // another caller that then wrongly concludes a worker exists.
    any_spawned: std::sync::atomic::AtomicBool,
    max_threads: usize,
}

impl BlockingPool {
    fn new() -> BlockingPool {
        let (send, recv) = async_channel::bounded(POOL_QUEUE_SIZE);
        let max_threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(4);
        BlockingPool {
            send,
            recv,
            spawned: AtomicUsize::new(0),
            any_spawned: std::sync::atomic::AtomicBool::new(false),
            max_threads,
        }
    }

    /// Spawn one more detached worker thread if the cap allows. Workers exit when the job channel
    /// is closed and drained (i.e. when the last `AsyncDB` handle is gone).
    ///
    /// Returns `true` if it is safe to assume a submitted job will eventually be picked up: either
    /// a worker has already been successfully spawned (by this call or an earlier one), or the cap
    /// is reached and at least one prior spawn is confirmed to have succeeded. Returns `false`
    /// otherwise -- including while the cap is reached but every reservation up to it is still
    /// in-flight or has failed -- which is the signal for the submitter to not enqueue and wait,
    /// since nothing may ever come along to drain the queue. This errs toward spurious rejection
    /// over a silent hang.
    fn maybe_spawn_worker(&self) -> bool {
        let mut cur = self.spawned.load(Ordering::Relaxed);
        loop {
            if cur >= self.max_threads {
                return self.any_spawned.load(Ordering::Relaxed);
            }
            match self.spawned.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        let recv = self.recv.clone();
        let spawn_result = std::thread::Builder::new()
            .name("rusty-leveldb-asyncdb".to_string())
            .spawn(move || {
                while let Ok(job) = recv.recv_blocking() {
                    // Contain a panicking job to itself. A job that panics has, by construction,
                    // already dropped its per-op response sender mid-execution (the sender lives
                    // inside the closure), so the caller's `offload()` sees `rx.recv()` fail and
                    // surfaces an `AsyncError` instead of hanging. Without `catch_unwind` here, the
                    // panic would unwind and kill THIS worker thread instead, and nothing ever
                    // respawns it (`spawned` only counts threads ever created, not live ones) — so
                    // repeated job panics would degrade the pool one worker at a time down to zero,
                    // at which point every subsequently submitted job would sit in the queue
                    // forever and the caller's future would hang. Catching the unwind here makes
                    // that degradation impossible by construction: every worker that is spawned
                    // stays alive for the lifetime of the pool, so `spawned` doubles as an accurate
                    // live-worker count and needs no separate repair/respawn bookkeeping.
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                }
            });
        if spawn_result.is_err() {
            // Undo the reservation; a later submission may retry.
            self.spawned.fetch_sub(1, Ordering::Relaxed);
            self.any_spawned.load(Ordering::Relaxed)
        } else {
            self.any_spawned.store(true, Ordering::Relaxed);
            true
        }
    }

    /// Submit a job, spawning a worker if needed. The send future is executor-agnostic.
    ///
    /// If no worker has ever been successfully spawned and this call's own spawn attempt also
    /// fails (e.g. the OS is out of threads), the job is rejected immediately instead of being
    /// enqueued: with zero workers and no guarantee another submitter will ever come along to
    /// retry the spawn, enqueueing it could wait on the channel forever.
    async fn submit(&self, job: Job) -> Result<()> {
        if !self.maybe_spawn_worker() {
            return Err(async_err(
                "blocking pool has no workers and failed to spawn one",
            ));
        }
        self.send
            .send(job)
            .await
            .map_err(|_| async_err("blocking pool is shut down"))
    }
}

/// `AsyncDB` makes it easy to use LevelDB under ANY async runtime (tokio, async-std, or the
/// smol/async-executor/futures-lite family that bevy uses).
///
/// This backend depends on no specific runtime: it is a thin, cheaply-`Clone`able wrapper around a
/// fully thread-safe [`DB`] shared via `Arc`, plus a tiny internal blocking pool of plain
/// `std::thread`s fed through an `async-channel` work queue. Every future it produces (submission
/// and completion alike) is executor-agnostic, so it can be awaited from any executor. Because
/// `DB: Send + Sync`, independent operations — reads especially — execute IN PARALLEL across the
/// pool; there is no single database thread serializing them (only the DB's internal writer queue
/// serializes the WAL append phase of writes). The methods follow the main `DB` API closely;
/// iteration is available via `new_iter()`, which returns an `AsyncIter` cursor.
#[derive(Clone)]
pub struct AsyncDB {
    // `Option` only so `Drop` can move the `Arc` out; always `Some` during normal use.
    db: Option<Arc<DB>>,
    pool: Arc<BlockingPool>,
}

impl AsyncDB {
    /// Create a new or open an existing database.
    pub fn new<P: AsRef<Path>>(name: P, opts: Options) -> Result<AsyncDB> {
        let db = DB::open(name, opts)?;
        Ok(AsyncDB {
            db: Some(Arc::new(db)),
            pool: Arc::new(BlockingPool::new()),
        })
    }

    /// Clone the shared DB handle for use inside an offloaded closure.
    pub(crate) fn db_handle(&self) -> Arc<DB> {
        self.db.as_ref().expect("AsyncDB used after drop").clone()
    }

    /// Run a blocking database operation on the internal blocking pool. The result is delivered
    /// back over a bounded(1) `async-channel`, whose recv future is executor-agnostic. Returns
    /// `Err` only if the offload machinery itself fails (pool shut down, or the job panicked and
    /// dropped the response sender); the operation's own `Result` is the `T` returned on success.
    pub(crate) async fn offload<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = async_channel::bounded(1);
        let job: Job = Box::new(move || {
            // The receiver may have been dropped (caller cancelled); ignore the send error.
            let _ = tx.send_blocking(f());
        });
        self.pool.submit(job).await?;
        rx.recv()
            .await
            .map_err(|_| async_err("blocking pool worker dropped the response"))
    }
}

impl Drop for AsyncDB {
    // Dropping a non-last clone is just a cheap `Arc` decrement (handled below). Dropping the
    // LAST handle across all clones hands the blocking teardown (WAL buffer flush, lock release,
    // background compaction thread join) off to a detached `std::thread` so `Drop` itself never
    // blocks the async executor. This is best-effort: the lock is released only once that thread
    // runs, and if the process exits immediately afterwards the teardown may not run to completion.
    // Await `close()` beforehand to have the data durable and the lock released before the drop.
    // The pool itself shuts down automatically once the last handle drops its
    // `Arc<BlockingPool>`: the job channel closes and workers exit on their own (see
    // `BlockingPool`'s doc comment).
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    // A minimal, runtime-agnostic executor from the smol/futures-lite family (the same stack that
    // bevy is built on). Using it here proves the agnostic backend's futures run without tokio or
    // async-std, which is the bevy-compatibility guarantee.
    use futures_lite::future::block_on;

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
        // are durable and readable.
        block_on(async {
            let db = new_db();
            for i in 0..16u8 {
                db.put(vec![i], vec![i]).await.unwrap();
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
            // Dropping the only handle must hand off the (blocking) DB close without blocking or
            // panicking; the pool threads exit on their own once the job channel closes.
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

    /// A minimal join_all built from `futures_lite::future::zip` (futures-lite has no join_all):
    /// folds the futures into one that polls them all concurrently and collects the outputs.
    async fn join_all<T: Send + 'static>(futs: Vec<futures_lite::future::Boxed<T>>) -> Vec<T> {
        use futures_lite::future::{zip, Boxed, FutureExt};
        let mut all: Boxed<Vec<T>> = async { Vec::new() }.boxed();
        for f in futs {
            all = async {
                let (mut v, x) = zip(all, f).await;
                v.push(x);
                v
            }
            .boxed();
        }
        all.await
    }

    #[test]
    fn test_worker_survives_panicking_job() {
        // Regression test for pool attrition: a job that panics must not kill its worker thread.
        // `offload` is `pub(crate)`, so this test can submit an arbitrary closure directly — no
        // separate injection API is needed. Submitting more panicking + normal jobs than
        // `max_threads` (capped at 4) proves the pool doesn't degrade towards zero live workers.
        block_on(async {
            let db = new_db();

            // Inject several panicking jobs. Each must surface as an `Err` to its caller (the
            // panic drops the per-op response sender mid-job) rather than hanging.
            for _ in 0..8 {
                let res: Result<()> = db.offload(|| panic!("injected panic for test")).await;
                assert!(res.is_err());
            }

            // Now drive many more ops than the worker cap through the same pool. If panics killed
            // workers with no replacement ever spawned, remaining jobs would eventually queue up
            // forever with no worker left to dequeue them. Success here proves every worker
            // survived.
            for i in 0..50u8 {
                db.put(vec![i], vec![i, i]).await.unwrap();
            }
            for i in 0..50u8 {
                assert_eq!(db.get(vec![i]).await.unwrap(), Some(vec![i, i]));
            }
            db.close().await.unwrap();
        });
    }

    #[test]
    fn test_concurrent_drop_of_last_clones_is_sound() {
        // Stress the `Arc::try_unwrap` race explicitly documented in `Drop for AsyncDB`: spawn many
        // clones of the same AsyncDB and drop them all at (as close to) the same instant from
        // separate OS threads. Exactly one dropper must observe `try_unwrap` succeed and hand the DB
        // off to a detached teardown thread; every other dropper must take the cheap "still shared"
        // path. If the reasoning in the Drop impl were wrong (e.g. a naive strong_count()==1 check
        // instead of try_unwrap), two threads could race to decrement from count==2 and both think
        // they're last, or — the more dangerous failure mode — DB::drop could run twice or run
        // inline on a thread that expected it never would. This test doesn't assert on internal
        // counters (they're private), but it does assert the *outcome*: this must never panic, hang,
        // or double-free, across many repetitions, which is the only externally observable proxy for
        // soundness available from outside the module.
        for _ in 0..20 {
            let db = new_db();
            const N: usize = 8;
            // N-1 extra clones plus the original `db` itself: N owners total, all dropped
            // concurrently below so the *last* decrement (whichever thread wins it) is genuinely
            // racing against the others, rather than the original outstanding in the main thread.
            let clones: Vec<_> = (0..N - 1).map(|_| db.clone()).collect();
            let barrier = Arc::new(std::sync::Barrier::new(N));
            let mut handles = vec![];
            for c in clones {
                let barrier = barrier.clone();
                handles.push(std::thread::spawn(move || {
                    barrier.wait();
                    drop(c);
                }));
            }
            {
                let barrier = barrier.clone();
                handles.push(std::thread::spawn(move || {
                    barrier.wait();
                    drop(db);
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        }
    }

    #[test]
    fn test_concurrent_gets_run_in_parallel() {
        // N concurrent async gets over a populated DB, all completing correctly, driven by a plain
        // futures-lite executor (no tokio/async-std). The gets are polled concurrently (zip) and
        // execute across the pool's threads; correctness (not timing) is asserted.
        use futures_lite::future::FutureExt;
        block_on(async {
            let db = new_db();
            for i in 0..64u8 {
                db.put(vec![i], vec![i, i, i]).await.unwrap();
            }
            let futs: Vec<futures_lite::future::Boxed<_>> = (0..64u8)
                .map(|i| {
                    let db = db.clone();
                    async move { (i, db.get(vec![i]).await) }.boxed()
                })
                .collect();
            for (i, r) in join_all(futs).await {
                assert_eq!(r.unwrap(), Some(vec![i, i, i]));
            }
            db.close().await.unwrap();
        });
    }
}
