use crate::files::Files;
use leveldb::engine::{IoClass, IoId, IoRequest, IoResult};
use leveldb_files::{Gained, Handles, Prepared};

use crossbeam_channel::{Receiver, Select, Sender, bounded, unbounded};
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::task::Waker;

type Task = Box<dyn FnOnce() + Send>;
type Finished<H> = (IoId, IoResult, Gained<H>);

fn run_slot(slot: &Receiver<Task>) -> bool {
    match slot.try_recv() {
        Ok(run) => {
            run();
            true
        }
        Err(_) => false,
    }
}

/// A file operation lent out by [`LevelDb::lend_io`](crate::LevelDb::lend_io): a sync, an open,
/// a listing, a disk read or a table write, to be run on any thread or task.
///
/// [`run`](IoRunner::run) carries the operation out, blocking the calling thread for as long as
/// the file system takes, and passes the result back to the database, which picks it up the next
/// time it is driven. As with a [`JobRunner`](crate::JobRunner), the database can take the
/// operation back and run it itself until `run` starts: [`wait`](crate::LevelDb::wait) and
/// dropping the database do. Dropping the runner gives the operation back.
pub struct IoRunner {
    id: IoId,
    slot: Receiver<Task>,
    returns: Sender<IoId>,
    waker: Option<Waker>,
}

impl IoRunner {
    /// Runs the operation, unless the database took it back first.
    pub fn run(self) {
        run_slot(&self.slot);
    }
}

impl Drop for IoRunner {
    fn drop(&mut self) {
        if !self.slot.is_empty() {
            let _ = self.returns.send(self.id);
            if let Some(waker) = &self.waker {
                waker.wake_by_ref();
            }
        }
    }
}

impl fmt::Debug for IoRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoRunner")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

pub(crate) trait Execute: Send + Sync {
    fn submit(&mut self, id: IoId, request: IoRequest, class: IoClass, lend: bool);
    fn set_waker(&mut self, waker: Waker);
    fn poll(&mut self) -> Option<(IoId, IoResult)>;
    fn lend(&mut self) -> Option<IoRunner>;
    fn run_one(&mut self) -> bool;
    fn reclaim(&mut self) -> bool;
    fn has_completed(&self) -> bool;
    fn has_lendable(&self) -> bool;
    fn in_flight(&self) -> usize;
    fn lent(&self) -> usize;
    fn register<'a>(&'a self, select: &mut Select<'a>);
}

pub(crate) struct Executor<F: Files> {
    files: Arc<F>,
    handles: Handles<F::Handle>,
    sink: Sender<Finished<F::Handle>>,
    finished: Receiver<Finished<F::Handle>>,
    returns: Sender<IoId>,
    returned: Receiver<IoId>,
    slots: FxHashMap<IoId, Receiver<Task>>,
    lendable: VecDeque<IoId>,
    waker: Option<Waker>,
    ready: VecDeque<(IoId, IoResult)>,
}

impl<F: Files> Executor<F> {
    pub(crate) fn new(files: F) -> Executor<F> {
        let (sink, finished) = unbounded();
        let (returns, returned) = unbounded();
        Executor {
            files: Arc::new(files),
            handles: Handles::new(),
            sink,
            finished,
            returns,
            returned,
            slots: FxHashMap::default(),
            lendable: VecDeque::new(),
            waker: None,
            ready: VecDeque::new(),
        }
    }

    fn take_returns(&mut self) {
        while let Ok(id) = self.returned.try_recv() {
            if self.slots.contains_key(&id) {
                self.lendable.push_back(id);
            }
        }
    }
}

impl<F: Files> Execute for Executor<F> {
    fn submit(&mut self, id: IoId, request: IoRequest, class: IoClass, lend: bool) {
        match self.handles.prepare(request) {
            Prepared::Answered(result) => self.ready.push_back((id, result)),
            Prepared::Run(work) if lend && class == IoClass::Pooled => {
                let files = self.files.clone();
                let sink = self.sink.clone();
                let waker = self.waker.clone();
                let task: Task = Box::new(move || {
                    let (result, gained) = work.run_caught(&*files);
                    let _ = sink.send((id, result, gained));
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                });
                let (put, slot) = bounded(1);
                let _ = put.send(task);
                self.slots.insert(id, slot);
                self.lendable.push_back(id);
            }
            Prepared::Run(work) => {
                let (result, gained) = work.run_caught(&*self.files);
                self.handles.absorb(gained);
                self.ready.push_back((id, result));
            }
        }
    }

    fn set_waker(&mut self, waker: Waker) {
        self.waker = Some(waker);
    }

    fn poll(&mut self) -> Option<(IoId, IoResult)> {
        if let Some(done) = self.ready.pop_front() {
            return Some(done);
        }
        let (id, result, gained) = self.finished.try_recv().ok()?;
        self.slots.remove(&id);
        self.handles.absorb(gained);
        Some((id, result))
    }

    fn lend(&mut self) -> Option<IoRunner> {
        self.take_returns();
        while let Some(id) = self.lendable.pop_front() {
            if let Some(slot) = self.slots.get(&id)
                && !slot.is_empty()
            {
                return Some(IoRunner {
                    id,
                    slot: slot.clone(),
                    returns: self.returns.clone(),
                    waker: self.waker.clone(),
                });
            }
        }
        None
    }

    fn run_one(&mut self) -> bool {
        self.take_returns();
        while let Some(id) = self.lendable.pop_front() {
            if let Some(slot) = self.slots.get(&id)
                && run_slot(slot)
            {
                return true;
            }
        }
        false
    }

    fn reclaim(&mut self) -> bool {
        self.lendable.clear();
        let mut ran = false;
        for slot in self.slots.values() {
            ran |= run_slot(slot);
        }
        ran
    }

    fn has_completed(&self) -> bool {
        !self.ready.is_empty() || !self.finished.is_empty()
    }

    fn has_lendable(&self) -> bool {
        !self.lendable.is_empty() || !self.returned.is_empty()
    }

    fn in_flight(&self) -> usize {
        self.slots.len()
    }

    fn lent(&self) -> usize {
        self.slots.len().saturating_sub(self.lendable.len())
    }

    fn register<'a>(&'a self, select: &mut Select<'a>) {
        select.recv(&self.finished);
    }
}
