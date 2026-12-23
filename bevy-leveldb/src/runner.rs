use leveldb::engine::{Job, JobKind, JobReport, JobStep, WorkId};

use crate::waker::SharedWaker;
use crossbeam_channel::{Receiver, Sender, bounded, unbounded};
use rustc_hash::FxHashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub(crate) enum Report {
    Job(WorkId, JobReport),
    Returned(WorkId),
}

/// A block decode, flush or compaction lent out by [`LevelDb::lend_job`](crate::LevelDb::lend_job).
/// It can be stepped on any thread or task.
///
/// Each [`step`](JobRunner::step) does one slice of the job, at most 64 entries or 64 KiB of keys and
/// values, and hands the result to the database, which picks it up the next time it is driven. Keep
/// stepping while `step` returns `true`, and yield between steps to share the thread.
///
/// Between steps the database can take the job back: when the engine abandons it, when the database
/// is dropped, and when [`wait`](crate::LevelDb::wait) has nothing else to do. A runner that is not
/// stepped delays background work but never deadlocks. Dropping the runner also gives the job back.
pub struct JobRunner {
    id: WorkId,
    kind: JobKind,
    put: Sender<Job>,
    take: Receiver<Job>,
    stop: Arc<AtomicBool>,
    sink: Sender<Report>,
    waker: SharedWaker,
}

impl JobRunner {
    /// What the job is: a block decode, a flush or a compaction.
    #[must_use]
    pub fn kind(&self) -> JobKind {
        self.kind
    }

    /// Does one slice of the job. Returns `false` once the runner no longer holds the job: it
    /// finished, it waits for data the database reads, or the database took it back.
    pub fn step(&mut self) -> bool {
        let Ok(mut job) = self.take.try_recv() else {
            return false;
        };
        if self.stop.load(Ordering::Acquire) {
            return false;
        }
        match job.step() {
            JobStep::More => {}
            JobStep::Wait => {
                self.report(JobReport::Wait(job));
                return false;
            }
            JobStep::Report(report) => {
                let done = report.is_done();
                self.report(report);
                if done {
                    return false;
                }
            }
        }
        self.put.send(job).is_ok()
    }

    fn report(&self, report: JobReport) {
        let _ = self.sink.send(Report::Job(self.id, report));
        self.notify();
    }

    fn notify(&self) {
        self.waker.wake();
    }

    /// Steps the job until the runner no longer holds it.
    pub fn run(mut self) {
        while self.step() {}
    }
}

impl Drop for JobRunner {
    fn drop(&mut self) {
        if !self.take.is_empty() {
            let _ = self.sink.send(Report::Returned(self.id));
            self.notify();
        }
    }
}

impl fmt::Debug for JobRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JobRunner")
            .field("id", &self.id)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

struct Slot {
    job: Receiver<Job>,
    stop: Arc<AtomicBool>,
}

pub(crate) struct Lent {
    slots: FxHashMap<WorkId, Slot>,
    sink: Sender<Report>,
    reports: Receiver<Report>,
    waker: SharedWaker,
}

impl Lent {
    pub(crate) fn new(waker: SharedWaker) -> Lent {
        let (sink, reports) = unbounded();
        Lent {
            slots: FxHashMap::default(),
            sink,
            reports,
            waker,
        }
    }

    pub(crate) fn lend(&mut self, id: WorkId, job: Job) -> JobRunner {
        let kind = job.kind();
        let (put, take) = bounded(1);
        let _ = put.send(job);
        let stop = Arc::new(AtomicBool::new(false));
        let slot = Slot {
            job: take.clone(),
            stop: stop.clone(),
        };
        self.slots.insert(id, slot);
        JobRunner {
            id,
            kind,
            put,
            take,
            stop,
            sink: self.sink.clone(),
            waker: self.waker.clone(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.slots.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub(crate) fn has_reports(&self) -> bool {
        !self.reports.is_empty()
    }

    pub(crate) fn reports(&self) -> &Receiver<Report> {
        &self.reports
    }

    pub(crate) fn abandon(&mut self, id: WorkId) -> bool {
        match self.slots.remove(&id) {
            Some(slot) => {
                slot.stop.store(true, Ordering::Release);
                let _ = slot.job.try_recv();
                true
            }
            None => false,
        }
    }

    pub(crate) fn poll(&mut self) -> Option<(WorkId, Result<JobReport, Job>)> {
        loop {
            match self.reports.try_recv().ok()? {
                Report::Job(id, report) => {
                    if !self.slots.contains_key(&id) {
                        continue;
                    }
                    if matches!(report, JobReport::Wait(_) | JobReport::Done(_)) {
                        self.slots.remove(&id);
                    }
                    return Some((id, Ok(report)));
                }
                Report::Returned(id) => {
                    let Some(slot) = self.slots.get(&id) else {
                        continue;
                    };
                    if let Ok(job) = slot.job.try_recv() {
                        self.slots.remove(&id);
                        return Some((id, Err(job)));
                    }
                }
            }
        }
    }

    pub(crate) fn reclaim(&mut self) -> Vec<(WorkId, Job)> {
        self.slots
            .iter()
            .filter_map(|(id, slot)| slot.job.try_recv().ok().map(|job| (*id, job)))
            .collect()
    }

    pub(crate) fn forget(&mut self, id: WorkId) -> bool {
        self.slots.remove(&id).is_some()
    }
}
