use leveldb::engine::IoResult;
use leveldb::{Error, ErrorKind, Result};
use leveldb_files::{Files, Gained, Work};

use crossbeam_channel::{Receiver, Sender, unbounded};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::thread::{Builder, JoinHandle, available_parallelism};

type Task = Box<dyn FnOnce() + Send>;

const MIN_THREADS: usize = 4;
const MAX_THREADS: usize = 16;

/// What a finished [`Work`] produced: its result and the handle to keep with
/// [`Handles::absorb`](leveldb_files::Handles::absorb).
#[derive(Debug)]
pub struct Completed<H, L> {
    /// The result to hand back to the engine.
    pub result: IoResult,
    /// The handle the operation gained.
    pub gained: Gained<H, L>,
}

/// Long-lived threads that run file operations.
///
/// [`run`](IoPool::run) queues a [`Work`] and passes the [`Completed`] to a callback on a pool
/// thread, for example to send it on a channel. Dropping the pool finishes everything queued and
/// joins the threads.
///
/// A database drops its own pool on a runtime thread. It has no operation in flight when it closes
/// or its last handle is dropped, so that does not block. Shutting the runtime down under an open
/// database waits for the operations in flight, after which its lock is free.
#[derive(Debug)]
pub struct IoPool {
    sender: Option<Sender<Task>>,
    threads: Vec<JoinHandle<()>>,
}

impl IoPool {
    /// A default thread count: the available parallelism, clamped to 4 to 16.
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
                        format!("cannot start an io thread: {e}"),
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

    /// Queues `work` to run on `files`, then calls `done` with the result. A panic in the file
    /// operation becomes an [`ErrorKind::Internal`] result. `done` runs on a pool thread and must
    /// not panic, or the completion is lost and the engine waits for it forever.
    pub fn run<F: Files>(
        &self,
        files: Arc<F>,
        work: Work<F::Handle>,
        done: impl FnOnce(Completed<F::Handle, F::Lock>) + Send + 'static,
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
mod tests;
