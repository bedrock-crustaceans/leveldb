use crate::files::Files;
use crate::pool::{Completed, IoPool};
use leveldb::engine::{IoClass, IoId, IoRequest, IoResult};
use leveldb_files::{Dispatched, Handles};

use std::collections::VecDeque;
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

type Finished<F> = (IoId, Completed<<F as Files>::Handle, <F as Files>::Lock>);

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
        let inline = class == IoClass::Inline;
        match self.handles.dispatch(&*self.files, request, inline) {
            Dispatched::Done(result) => self.ready.push_back((id, result)),
            Dispatched::Deferred(work) => {
                self.in_flight = self.in_flight.saturating_add(1);
                let sink = self.completions.clone();
                let retained = self.retained.clone();
                self.pool.run(self.files.clone(), work, move |completed| {
                    let _ = sink.send((id, completed));
                    drop(retained);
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
        Some((id, completed.result))
    }
}

impl<F: Files> Drop for Executor<F> {
    fn drop(&mut self) {
        let _ = self.retained.set(std::mem::take(&mut self.handles));
    }
}

#[cfg(test)]
mod tests;
