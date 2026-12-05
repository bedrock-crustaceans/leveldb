use leveldb::engine::{Job, JobKind, JobReport, JobStep, WorkId};

use crossbeam_channel::{Receiver, Sender, bounded, unbounded};
use rustc_hash::FxHashMap;
use std::fmt;
use std::task::Waker;

pub(crate) enum Report {
    Job(WorkId, JobReport),
    Returned(WorkId),
}

/// A block decode, flush or compaction lent out by
/// [`LevelDb::lend_job`](crate::LevelDb::lend_job), to be stepped on any thread or task.
///
/// Each [`step`](JobRunner::step) does one bounded slice of the job, at most 64 entries or
/// 64 KiB of keys and values, and passes what the job produced back to the database, which picks
/// it up the next time it is driven. Keep stepping while `step` returns `true`; yield between
/// steps to share the thread.
///
/// Between steps the job waits in a slot the database can also take it from: when the engine
/// abandons it, when the database is dropped, and when [`wait`](crate::LevelDb::wait) finds
/// nothing else to do, so a runner that is not stepped delays background work but never
/// deadlocks. Dropping the runner gives the job back as well.
pub struct JobRunner {
    id: WorkId,
    kind: JobKind,
    put: Sender<Job>,
    take: Receiver<Job>,
    sink: Sender<Report>,
    waker: Option<Waker>,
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
        let report = match job.step() {
            JobStep::More => None,
            JobStep::Output(table) => Some(JobReport::Output(table)),
            JobStep::ReadAhead(ahead) => Some(JobReport::ReadAhead(ahead)),
            JobStep::Wait => {
                self.report(JobReport::Wait(job));
                return false;
            }
            JobStep::Done(output) => {
                self.report(JobReport::Done(output));
                return false;
            }
        };
        if let Some(report) = report {
            self.report(report);
        }
        self.put.send(job).is_ok()
    }

    fn report(&self, report: JobReport) {
        let _ = self.sink.send(Report::Job(self.id, report));
        self.notify();
    }

    fn notify(&self) {
        if let Some(waker) = &self.waker {
            waker.wake_by_ref();
        }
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

pub(crate) struct Lent {
    slots: FxHashMap<WorkId, Receiver<Job>>,
    sink: Sender<Report>,
    reports: Receiver<Report>,
    waker: Option<Waker>,
}

impl Lent {
    pub(crate) fn new() -> Lent {
        let (sink, reports) = unbounded();
        Lent {
            slots: FxHashMap::default(),
            sink,
            reports,
            waker: None,
        }
    }

    pub(crate) fn lend(&mut self, id: WorkId, job: Job) -> JobRunner {
        let kind = job.kind();
        let (put, take) = bounded(1);
        let _ = put.send(job);
        self.slots.insert(id, take.clone());
        JobRunner {
            id,
            kind,
            put,
            take,
            sink: self.sink.clone(),
            waker: self.waker.clone(),
        }
    }

    pub(crate) fn set_waker(&mut self, waker: Waker) {
        self.waker = Some(waker);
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
                let _ = slot.try_recv();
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
                    if let Ok(job) = slot.try_recv() {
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
            .filter_map(|(id, slot)| slot.try_recv().ok().map(|job| (*id, job)))
            .collect()
    }

    pub(crate) fn forget(&mut self, id: WorkId) -> bool {
        self.slots.remove(&id).is_some()
    }
}
