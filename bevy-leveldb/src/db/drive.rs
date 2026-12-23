use super::LevelDb;
use crate::exec::IoRunner;
use crate::runner::JobRunner;
use leveldb::engine::{Input, Job, JobLane, JobReport, JobStep, WorkId};

use crossbeam_channel::Select;
use std::task::Waker;
use std::time::{Duration, Instant};

pub(super) const WAIT_SLICE: Duration = Duration::from_millis(5);
pub(super) const OUTSTANDING_HINT: Duration = Duration::from_millis(1);

/// What a [`LevelDb`] lends out instead of doing it inside the drive calls. See
/// [`LevelDb::set_lending`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Lending {
    /// Nothing is lent. The drive calls run every file operation and job step themselves.
    #[default]
    Off,
    /// Flushes and compactions are left for [`LevelDb::lend_job`], including a flush that writers
    /// wait for. File operations and block decodes still run inside the drive calls.
    Jobs,
    /// [`Jobs`](Lending::Jobs), plus the file operations the engine marks pooled (a sync, open,
    /// listing, disk read or table write), which are held for [`LevelDb::lend_io`]. Block decodes
    /// still run inside the drive calls. The host must call [`lend_io`](LevelDb::lend_io), or every
    /// read stalls.
    JobsAndIo,
    /// [`JobsAndIo`](Lending::JobsAndIo), plus block decodes, which are lent ahead of flushes and
    /// compactions. The drive calls then step no job at all. For hosts whose pool threads answer
    /// sooner than their next drive.
    Everything,
}

impl Lending {
    pub(super) fn lends_jobs(self) -> bool {
        self != Lending::Off
    }

    pub(super) fn lends_io(self) -> bool {
        matches!(self, Lending::JobsAndIo | Lending::Everything)
    }

    pub(super) fn lends_decodes(self) -> bool {
        self == Lending::Everything
    }
}

/// What [`LevelDb::drive`] found left to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Drive {
    /// Nothing is ready and no deadline is pending. Drive again after making a request, or when the
    /// waker given to [`set_waker`](LevelDb::set_waker) fires for lent work that came back.
    Idle,
    /// Work is ready: a file operation to run, a job step to take or a request to release. Drive
    /// again as soon as there is time.
    Busy,
    /// Nothing is ready. Drive again at this instant: the engine's deadline, a writer delay or a
    /// database lock retry. Without a waker, also soon if lent work is out.
    At(Instant),
}

impl LevelDb {
    /// Whether [`drive`](LevelDb::drive) has anything to do, for a cheap `run_if` condition.
    #[must_use]
    pub fn wants_drive(&self) -> bool {
        !self.io.is_empty()
            || self.continuing
            || !self.jobs.is_empty()
            || self.has_outstanding()
            || self.exec.has_completed()
            || self.lent.has_reports()
            || self.engine.deadline().is_some()
            || !self.releases.is_empty()
            || self.gate.can_release()
    }

    pub(super) fn has_outstanding(&self) -> bool {
        !self.lent.is_empty() || self.exec.in_flight() > 0
    }

    pub(super) fn block(&self, timeout: Duration) {
        if self.has_outstanding() {
            let mut select = Select::new();
            select.recv(self.lent.reports());
            self.exec.register(&mut select);
            let _ = select.ready_timeout(timeout);
        } else {
            std::thread::sleep(timeout);
        }
    }

    pub(super) fn pick(&self, mode: JobLane, lending: Lending) -> Option<(JobLane, bool)> {
        if lending.lends_decodes() {
            return None;
        }
        if lending.lends_jobs() {
            return (mode != JobLane::Background).then_some((JobLane::Requests, false));
        }
        Some((mode, self.engine.flush_urgent()))
    }

    pub(super) fn has_job(&self, mode: JobLane, lending: Lending) -> bool {
        self.pick(mode, lending)
            .is_some_and(|(lane, urgent)| self.jobs.has_next(lane, urgent))
    }

    pub(super) fn step_job(&mut self, mode: JobLane, lending: Lending, now: Instant) -> bool {
        let Some((lane, urgent)) = self.pick(mode, lending) else {
            return false;
        };
        let Some((id, job)) = self.jobs.next(lane, urgent) else {
            return false;
        };
        self.step_taken(id, job, now);
        true
    }

    pub(super) fn take_report(
        &mut self,
        id: WorkId,
        report: std::result::Result<JobReport, Job>,
        now: Instant,
    ) {
        match report {
            Ok(report) => self.handle(now, Input::Work(id, report)),
            Err(job) => self.jobs.resume(id, job),
        }
    }

    pub(super) fn reclaim(&mut self, now: Instant) -> bool {
        let ran = self.exec.reclaim();
        if self.lent.is_empty() {
            return ran;
        }
        let taken = self.lent.reclaim();
        let took = !taken.is_empty();
        while let Some((id, report)) = self.lent.poll() {
            self.take_report(id, report, now);
        }
        for (id, job) in taken {
            if self.lent.forget(id) {
                self.jobs.resume(id, job);
            }
        }
        ran || took
    }

    /// Lends the next file operation the engine marks pooled (a sync, open, listing, disk read or
    /// table write) as an [`IoRunner`], or `None` if none is waiting. Operations are held for lending
    /// only under [`JobsAndIo`](Lending::JobsAndIo) or [`Everything`](Lending::Everything). Log and
    /// MANIFEST appends, closes and the unlock always run on the driving thread.
    pub fn lend_io(&mut self) -> Option<IoRunner> {
        self.exec.lend()
    }

    /// How many lent file operations are out, run or not, whose results the database has not picked
    /// up.
    #[must_use]
    pub fn lent_io(&self) -> usize {
        self.exec.lent()
    }

    /// How many lent jobs are out: lent and not yet finished, waiting for data or given back.
    #[must_use]
    pub fn lent_jobs(&self) -> usize {
        self.lent.len()
    }

    /// Chooses what the drive calls leave for [`lend_job`](LevelDb::lend_job) and
    /// [`lend_io`](LevelDb::lend_io). See [`Lending`]. Defaults to [`Lending::Off`].
    ///
    /// Work waiting to be lent does not make [`drive`](LevelDb::drive) answer [`Drive::Busy`], so
    /// lend whenever [`wants_drive`](LevelDb::wants_drive) says there is work. Lent work that is
    /// never run stalls, except under [`wait`](LevelDb::wait) and when the database is dropped, which
    /// still run it.
    pub fn set_lending(&mut self, lending: Lending) {
        self.lending = lending;
    }

    /// The current [`Lending`] policy.
    #[must_use]
    pub fn lending(&self) -> Lending {
        self.lending
    }

    /// Gives the database a waker, replacing any earlier one. Every [`JobRunner`] and [`IoRunner`],
    /// including those lent before this call, wakes it once it has passed a result to the database or
    /// given its work back. A host that sleeps between drives can then sleep until the waker fires.
    ///
    /// While a waker is set, [`drive`](LevelDb::drive) answers [`Drive::At`] only for the engine's
    /// own deadlines, and [`Drive::Idle`] when nothing else is pending. Lend after every drive and
    /// before sleeping.
    pub fn set_waker(&mut self, waker: Waker) {
        self.waker.set(waker);
    }

    /// Lends the next flush or compaction, flushes first, as a [`JobRunner`], or `None` if none is
    /// waiting. Block decodes are lent only under [`Lending::Everything`], and then first.
    ///
    /// The runner's output reaches the engine the next time the database is driven, so keep driving
    /// while jobs are out. [`wants_drive`](LevelDb::wants_drive) stays `true` and
    /// [`drive`](LevelDb::drive) answers [`Drive::At`] until they are back, unless a waker is set
    /// with [`set_waker`](LevelDb::set_waker). See [`set_lending`](LevelDb::set_lending) to stop
    /// `drive` from stepping the jobs itself.
    pub fn lend_job(&mut self) -> Option<JobRunner> {
        let lane = if self.lending.lends_decodes() {
            JobLane::Everything
        } else {
            JobLane::Background
        };
        let (id, job) = self.jobs.next(lane, false)?;
        Some(self.lent.lend(id, job))
    }

    pub(super) fn step_taken(&mut self, id: WorkId, mut job: Job, now: Instant) {
        match job.step() {
            JobStep::Wait => self.handle(now, Input::Work(id, JobReport::Wait(job))),
            JobStep::More => self.jobs.resume(id, job),
            JobStep::Report(report) => {
                if !report.is_done() {
                    self.jobs.resume(id, job);
                }
                self.handle(now, Input::Work(id, report));
            }
        }
    }

    pub(super) fn deadline_due(&self, now: Instant) -> bool {
        self.engine
            .deadline()
            .is_some_and(|at| self.clock.time_of(now) >= at)
    }

    pub(super) fn step(&mut self, mode: JobLane, lending: Lending, now: Instant) -> bool {
        if self.release_dropped() || self.admit_held(now) {
            return true;
        }
        if self.deadline_due(now) {
            self.handle(now, Input::Tick);
            return true;
        }
        if let Some((id, report)) = self.lent.poll() {
            self.take_report(id, report, now);
            return true;
        }
        if let Some((id, result)) = self.exec.poll() {
            self.handle(now, Input::Completed(id, result));
            return true;
        }
        if let Some((id, request, class)) = self.io.pop_front() {
            self.exec.submit(id, request, class, lending.lends_io());
            return true;
        }
        if !lending.lends_io() && self.exec.run_one() {
            return true;
        }
        if std::mem::take(&mut self.continuing) {
            self.handle(now, Input::Continue);
            return true;
        }
        self.step_job(mode, lending, now)
    }

    pub(super) fn status(&self, mode: JobLane, lending: Lending) -> Drive {
        if !self.releases.is_empty()
            || self.gate.can_release()
            || !self.io.is_empty()
            || self.continuing
            || self.lent.has_reports()
            || self.exec.has_completed()
            || (!lending.lends_io() && self.exec.has_lendable())
            || self.has_job(mode, lending)
            || self.deadline_due(Instant::now())
        {
            return Drive::Busy;
        }
        let deadline = self
            .engine
            .deadline()
            .and_then(|at| self.clock.instant_of(at));
        if self.has_outstanding() && !self.waker.is_set() {
            let now = Instant::now();
            let poll = now.checked_add(OUTSTANDING_HINT).unwrap_or(now);
            return Drive::At(deadline.map_or(poll, |at| at.min(poll)));
        }
        deadline.map_or(Drive::Idle, Drive::At)
    }

    pub(super) fn run(&mut self, deadline: Instant, mode: JobLane, lending: Lending) -> Drive {
        loop {
            let now = Instant::now();
            if now >= deadline || !self.step(mode, lending, now) {
                break;
            }
        }
        self.status(mode, lending)
    }

    /// Makes progress on everything until `deadline`, on the calling thread. It releases dropped
    /// tickets, snapshots and iterators, ends due writer delays, runs the file operations the engine
    /// asked for and steps block decodes, then flushes and compactions.
    ///
    /// Work is taken one item at a time, a release, a held request, a file operation or a job
    /// step of at most 64 KiB or about 64 entries, and the clock is read before each. A call overruns
    /// the deadline by at most one item.
    /// See [`Drive`] for the return value. [`drive_requests`](LevelDb::drive_requests) and
    /// [`drive_jobs`](LevelDb::drive_jobs) split the work for hosts with two priorities. Use both, or
    /// this.
    pub fn drive(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, JobLane::Everything, self.lending)
    }

    /// Like [`drive`](LevelDb::drive), for the latency-sensitive side. It releases, runs file
    /// operations, ends delays and steps block decodes, which requests wait for. It steps the flush
    /// job only while [`Engine::flush_urgent`](leveldb::engine::Engine::flush_urgent) says writers are stalled on it. Other jobs wait for
    /// [`drive_jobs`](LevelDb::drive_jobs).
    pub fn drive_requests(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, JobLane::Requests, self.lending)
    }

    /// Like [`drive`](LevelDb::drive), for the background side. It steps flush and compaction jobs,
    /// flushes first, and never block decodes, which are left to
    /// [`drive_requests`](LevelDb::drive_requests). A host that calls only this never answers a read
    /// that needs a decode. Under a [`Lending`] policy other than [`Lending::Off`] the jobs are lent,
    /// so it steps none.
    pub fn drive_jobs(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, JobLane::Background, self.lending)
    }
}
