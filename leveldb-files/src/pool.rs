use crate::files::Files;
use crate::handles::{Gained, Work};
use leveldb::engine::IoResult;
use leveldb::{Error, ErrorKind, Result};

use crossbeam_channel::{Receiver, Sender, unbounded};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::thread::{Builder, JoinHandle, available_parallelism};

type Task = Box<dyn FnOnce() + Send>;

const MIN_THREADS: usize = 4;
const MAX_THREADS: usize = 16;

/// What a finished [`Work`] produced: its result and the handle to keep with
/// [`Handles::absorb`](crate::Handles::absorb).
#[derive(Debug)]
pub struct Completed<H> {
    /// The result to hand back to the engine.
    pub result: IoResult,
    /// The handle the operation gained.
    pub gained: Gained<H>,
}

/// Long-lived threads that run file operations.
///
/// [`run`](IoPool::run) queues a [`Work`] and the sink it is given receives the [`Completed`] on a
/// pool thread, so a host decides how completions get back to its loop, for instance by sending
/// them on a channel. Dropping the pool lets the threads finish everything queued and joins them,
/// so no file operation outlives it.
#[derive(Debug)]
pub struct IoPool {
    sender: Option<Sender<Task>>,
    threads: Vec<JoinHandle<()>>,
}

impl IoPool {
    /// The thread count to use unless a host knows better: the available parallelism, within 4
    /// and 16.
    #[must_use]
    pub fn default_threads() -> usize {
        available_parallelism()
            .map_or(MIN_THREADS, usize::from)
            .clamp(MIN_THREADS, MAX_THREADS)
    }

    /// Starts `threads` threads, at least one.
    ///
    /// # Errors
    ///
    /// Fails if a thread cannot be started.
    pub fn new(threads: usize) -> Result<IoPool> {
        let (sender, receiver) = unbounded::<Task>();
        let mut pool = IoPool {
            sender: Some(sender),
            threads: Vec::new(),
        };
        for n in 0..threads.max(1) {
            let receiver = receiver.clone();
            let thread = Builder::new()
                .name(format!("leveldb-io-{n}"))
                .spawn(move || work_loop(&receiver))
                .map_err(|e| {
                    Error::new(
                        ErrorKind::Internal,
                        &format!("cannot start an io thread: {e}"),
                    )
                })?;
            pool.threads.push(thread);
        }
        Ok(pool)
    }

    /// The number of threads.
    #[must_use]
    pub fn threads(&self) -> usize {
        self.threads.len()
    }

    /// Queues `work` to run on `files`, then calls `done` with what it produced. A panic in the
    /// file operation becomes an [`ErrorKind::Internal`] result. `done` runs on a pool thread and
    /// must not panic: the pool survives it, but the completion is lost and the engine waits for
    /// it forever.
    pub fn run<F: Files>(
        &self,
        files: Arc<F>,
        work: Work<F::Handle>,
        done: impl FnOnce(Completed<F::Handle>) + Send + 'static,
    ) {
        let task: Task = Box::new(move || {
            let (result, gained) = work.run_caught(&*files);
            done(Completed { result, gained });
        });
        if let Some(Err(returned)) = self.sender.as_ref().map(|sender| sender.send(task)) {
            (returned.0)();
        }
    }
}

fn work_loop(receiver: &Receiver<Task>) {
    while let Ok(task) = receiver.recv() {
        let _ = catch_unwind(AssertUnwindSafe(task));
    }
}

impl Drop for IoPool {
    fn drop(&mut self) {
        self.sender = None;
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handles::{Handles, Prepared};
    use crate::mem::MemFiles;
    use leveldb::engine::IoRequest;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    fn work(request: IoRequest) -> Work<<MemFiles as Files>::Handle> {
        match Handles::new().prepare(request) {
            Prepared::Run(work) => work,
            Prepared::Answered(_) => unreachable!("the request needs a file operation"),
        }
    }

    #[test]
    fn test_work_completes_through_the_sink() {
        let pool = IoPool::new(2).unwrap();
        let (sender, receiver) = mpsc::channel();
        pool.run(Arc::new(MemFiles::new()), work(IoRequest::List), move |c| {
            sender.send(c.result).unwrap();
        });
        assert!(receiver.recv().unwrap().is_ok());
    }

    #[test]
    fn test_dropping_the_pool_finishes_everything_queued() {
        let finished = Arc::new(AtomicUsize::new(0));
        let pool = IoPool::new(1).unwrap();
        for _ in 0..50 {
            let finished = finished.clone();
            pool.run(
                Arc::new(MemFiles::new()),
                work(IoRequest::List),
                move |_| {
                    finished.fetch_add(1, Ordering::SeqCst);
                },
            );
        }
        drop(pool);
        assert_eq!(finished.load(Ordering::SeqCst), 50);
    }

    #[test]
    fn test_a_panicking_sink_does_not_kill_the_thread() {
        let pool = IoPool::new(1).unwrap();
        pool.run(Arc::new(MemFiles::new()), work(IoRequest::List), |_| {
            std::panic::resume_unwind(Box::new("sink"));
        });
        let (sender, receiver) = mpsc::channel();
        pool.run(
            Arc::new(MemFiles::new()),
            work(IoRequest::List),
            move |_| {
                sender.send(()).unwrap();
            },
        );
        receiver.recv().unwrap();
    }
}
