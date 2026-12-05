use crate::files::Files;
use leveldb::Result;
use leveldb::engine::{IoClass, IoId, IoRequest, IoResult};
use leveldb_files::{Completed, Handles, IoPool, Prepared};

use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::mpsc;

type Finished<H> = (IoId, Completed<H>);

pub(crate) struct Executor<F: Files> {
    pool: IoPool,
    files: Arc<F>,
    handles: Handles<F::Handle>,
    completions: mpsc::UnboundedSender<Finished<F::Handle>>,
    finished: mpsc::UnboundedReceiver<Finished<F::Handle>>,
    in_flight: usize,
    unlock: Option<IoId>,
    ready: VecDeque<(IoId, IoResult)>,
}

impl<F: Files> Executor<F> {
    pub(crate) fn new(files: F, io_threads: usize) -> Result<Executor<F>> {
        let (completions, finished) = mpsc::unbounded_channel();
        Ok(Executor {
            pool: IoPool::new(io_threads)?,
            files: Arc::new(files),
            handles: Handles::new(),
            completions,
            finished,
            in_flight: 0,
            unlock: None,
            ready: VecDeque::new(),
        })
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.ready.is_empty() && self.in_flight == 0
    }

    pub(crate) fn submit(&mut self, id: IoId, request: IoRequest, class: IoClass) {
        if matches!(request, IoRequest::Unlock) && self.in_flight > 0 {
            self.unlock = Some(id);
            return;
        }
        match self.handles.prepare(request) {
            Prepared::Answered(result) => self.ready.push_back((id, result)),
            Prepared::Run(work) if class == IoClass::Inline => {
                let (result, gained) = work.run_caught(&*self.files);
                self.handles.absorb(gained);
                self.ready.push_back((id, result));
            }
            Prepared::Run(work) => {
                self.in_flight = self.in_flight.saturating_add(1);
                let sink = self.completions.clone();
                self.pool.run(self.files.clone(), work, move |completed| {
                    let _ = sink.send((id, completed));
                });
            }
        }
    }

    pub(crate) async fn next(&mut self) -> Option<(IoId, IoResult)> {
        if let Some(done) = self.ready.pop_front() {
            return Some(done);
        }
        let (id, completed) = self.finished.recv().await?;
        self.in_flight = self.in_flight.saturating_sub(1);
        self.handles.absorb(completed.gained);
        if self.in_flight == 0
            && let Some(unlock) = self.unlock.take()
            && let Prepared::Answered(result) = self.handles.prepare(IoRequest::Unlock)
        {
            self.ready.push_back((unlock, result));
        }
        Some((id, completed.result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::MemFiles;
    use leveldb::engine::FileId;
    use leveldb::{ErrorKind, FileNum};

    fn table() -> FileId {
        FileId::Table(FileNum::new(5).unwrap())
    }

    #[tokio::test]
    async fn test_an_inline_request_is_answered_without_the_pool() {
        let mut exec = Executor::new(MemFiles::new(), 1).unwrap();
        exec.submit(IoId(1), IoRequest::Create(table()), IoClass::Inline);
        let (id, result) = exec.next().await.unwrap();
        assert_eq!(id, IoId(1));
        assert!(result.is_ok());
        assert_eq!(exec.in_flight, 0);
    }

    #[tokio::test]
    async fn test_a_pooled_request_completes_through_the_channel() {
        let mut exec = Executor::new(MemFiles::new(), 2).unwrap();
        exec.submit(IoId(2), IoRequest::List, IoClass::Pooled);
        assert!(!exec.is_idle());
        let (id, result) = exec.next().await.unwrap();
        assert_eq!(id, IoId(2));
        assert!(result.is_ok());
        assert!(exec.is_idle());
    }

    #[tokio::test]
    async fn test_unlock_waits_for_the_pool_to_drain() {
        let mut exec = Executor::new(MemFiles::new(), 1).unwrap();
        exec.submit(IoId(1), IoRequest::Lock, IoClass::Pooled);
        let (_, locked) = exec.next().await.unwrap();
        assert!(locked.is_ok());
        exec.submit(IoId(2), IoRequest::List, IoClass::Pooled);
        exec.submit(IoId(3), IoRequest::Unlock, IoClass::Inline);
        let (first, _) = exec.next().await.unwrap();
        assert_eq!(first, IoId(2));
        let (second, result) = exec.next().await.unwrap();
        assert_eq!(second, IoId(3));
        assert!(result.is_ok());
        assert!(exec.is_idle());
    }

    #[tokio::test]
    async fn test_a_request_for_a_file_without_a_handle_fails() {
        let mut exec = Executor::new(MemFiles::new(), 1).unwrap();
        exec.submit(IoId(4), IoRequest::Sync(table()), IoClass::Pooled);
        let (_, result) = exec.next().await.unwrap();
        assert_eq!(result.unwrap_err().kind(), ErrorKind::Internal);
    }
}
