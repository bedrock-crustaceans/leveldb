use crate::files::Files;
use crate::pool::IoPool;
use leveldb::engine::{IoClass, IoId, IoRequest, IoResult};
use leveldb_files::{Gained, Handles, Prepared};

use std::collections::VecDeque;
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

type Finished<F> = (
    IoId,
    IoResult,
    Gained<<F as Files>::Handle, <F as Files>::Lock>,
);

pub(crate) struct Executor<F: Files> {
    pool: Arc<IoPool>,
    files: Arc<F>,
    handles: Handles<F::Handle, F::Lock>,
    retained: Arc<OnceLock<Handles<F::Handle, F::Lock>>>,
    completions: mpsc::UnboundedSender<Finished<F>>,
    finished: mpsc::UnboundedReceiver<Finished<F>>,
    in_flight: usize,
    ready: VecDeque<(IoId, IoResult)>,
}

impl<F: Files> Executor<F> {
    pub(crate) fn new(files: F, pool: Arc<IoPool>) -> Executor<F> {
        let (completions, finished) = mpsc::unbounded_channel();
        Executor {
            pool,
            files: Arc::new(files),
            handles: Handles::new(),
            retained: Arc::new(OnceLock::new()),
            completions,
            finished,
            in_flight: 0,
            ready: VecDeque::new(),
        }
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.ready.is_empty() && self.in_flight == 0
    }

    pub(crate) fn submit(&mut self, id: IoId, request: IoRequest, class: IoClass) {
        let prepared = if class == IoClass::Inline {
            Prepared::Answered(self.handles.execute(&*self.files, request))
        } else {
            self.handles.prepare(request)
        };
        match prepared {
            Prepared::Answered(result) => self.ready.push_back((id, result)),
            Prepared::Run(work) => {
                self.in_flight = self.in_flight.saturating_add(1);
                let sink = self.completions.clone();
                let retained = self.retained.clone();
                self.pool
                    .run(self.files.clone(), work, move |result, gained| {
                        let _ = sink.send((id, result, gained));
                        drop(retained);
                    });
            }
        }
    }

    pub(crate) async fn next(&mut self) -> Option<(IoId, IoResult)> {
        if let Some(done) = self.ready.pop_front() {
            return Some(done);
        }
        let (id, result, gained) = self.finished.recv().await?;
        self.in_flight = self.in_flight.saturating_sub(1);
        self.handles.absorb(gained);
        Some((id, result))
    }
}

impl<F: Files> Drop for Executor<F> {
    fn drop(&mut self) {
        let _ = self.retained.set(std::mem::take(&mut self.handles));
    }
}

#[cfg(test)]
mod tests;
