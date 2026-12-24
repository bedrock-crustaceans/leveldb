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

/// Long-lived threads that run the file operations of one or more databases, given to them with
/// [`HostOptions::io_pool`](crate::HostOptions::io_pool). Dropping the pool finishes everything
/// queued and joins the threads.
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

    pub(crate) fn run<F: Files>(
        &self,
        files: Arc<F>,
        work: Work<F::Handle>,
        done: impl FnOnce(IoResult, Gained<F::Handle, F::Lock>) + Send + 'static,
    ) {
        let task: Task = Box::new(move || {
            let (result, gained) = work.run(&*files);
            done(result, gained);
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
        let current = std::thread::current().id();
        for thread in self.threads.drain(..) {
            if thread.thread().id() != current {
                let _ = thread.join();
            }
        }
    }
}

#[cfg(test)]
mod tests;
