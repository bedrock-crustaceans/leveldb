use crate::exec::{Execute, Executor, IoRunner};
use crate::files::{Files, MemFiles, StdFiles};
use crate::runner::{JobRunner, Lent};
use crate::ticket::{DbIterId, Kind, Release, Releases, Snapshot, Ticket, TicketValue};
use bevy_ecs::resource::Resource;
use leveldb::cursor::{Bounds, Entry, IterReply, Page};
use leveldb::engine::{
    Engine, Input, IoClass, IoId, IoRequest, IterStep, Job, JobLane, JobQueue, JobReport, JobStep,
    OpId, Ops, Output, Request, Response, Routed, Time, Urgency, WorkId,
};
use leveldb::{Error, ErrorKind, Options, Property, ReadOptions, Result, WriteBatch, WriteOptions};

use crossbeam_channel::Select;
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::task::Waker;
use std::time::{Duration, Instant};

static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);

const WAIT_SLICE: Duration = Duration::from_millis(5);
const OUTSTANDING_HINT: Duration = Duration::from_millis(1);

/// What a [`LevelDb`] lends out instead of doing it inside the drive calls; see
/// [`LevelDb::set_lending`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Lending {
    /// Nothing is lent: the drive calls run every file operation and job step themselves.
    #[default]
    Off,
    /// Flushes and compactions are left for [`LevelDb::lend_job`], even a flush writers wait for.
    /// File operations and block decodes still run inside the drive calls, so reads never depend
    /// on the host lending.
    Jobs,
    /// [`Jobs`](Lending::Jobs), and the file operations the engine marks pooled, a sync, an open,
    /// a listing, a disk read or a table write, are held for [`LevelDb::lend_io`]. Block decodes
    /// still run inside the drive calls. A host that picks this must call
    /// [`lend_io`](LevelDb::lend_io), or every read stalls.
    JobsAndIo,
    /// [`JobsAndIo`](Lending::JobsAndIo), and block decodes are lent too, ahead of flushes and
    /// compactions, so the drive calls step no job at all. For a host whose pool threads answer
    /// sooner than its next drive would.
    Everything,
}

impl Lending {
    fn lends_jobs(self) -> bool {
        self != Lending::Off
    }

    fn lends_io(self) -> bool {
        matches!(self, Lending::JobsAndIo | Lending::Everything)
    }

    fn lends_decodes(self) -> bool {
        self == Lending::Everything
    }
}

/// What [`LevelDb::drive`] found left to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Drive {
    /// Nothing is ready and no deadline is pending. Drive again after making a request, and, if a
    /// waker was given to [`set_waker`](LevelDb::set_waker), when it fires for lent work that
    /// came back.
    Idle,
    /// Work is ready: a file operation to run, a job step to take or a request to release. Drive
    /// again as soon as there is time.
    Busy,
    /// Nothing is ready to run. Drive again at this instant: the engine's deadline, a delay that
    /// slows writers down or a database lock retry. Without a waker, soon if lent work is out.
    At(Instant),
}

/// A database that the caller drives. It owns the sans-io engine, the file executor and every
/// open handle and never blocks except in [`wait`](LevelDb::wait). It starts no thread.
///
/// Make requests with the methods below, each of which returns a [`Ticket`], and call
/// [`drive`](LevelDb::drive) regularly so file operations run, answers arrive and background
/// flushes and compactions advance; the [`LevelDbPlugin`](crate::LevelDbPlugin) does it every
/// frame. Fetch results with [`take`](LevelDb::take). File operations, block decodes, flushes and
/// compactions run inline on the calling thread, so the thread that drives is the thread that
/// does the work: drive it from a system, from a scheduler task, or move the database into a
/// thread or task of your own and drive it there. Flushes and compactions can also be lent out
/// with [`lend_job`](LevelDb::lend_job) and stepped wherever you like.
///
/// A request observes the writes that were applied when it was made. A write is applied when its
/// ticket resolves, so take the ticket of a write before reading what it wrote, or set
/// [`ReadOptions::wait_for_pending_writes`].
///
/// Requests made before the database has finished opening wait inside the engine and run once it
/// is ready; if the open failed they all resolve to the open error. See
/// [`is_ready`](LevelDb::is_ready) and [`open_error`](LevelDb::open_error).
///
/// Dropping a database closes it without flushing, so the write-ahead log keeps the unflushed
/// writes recoverable, and returns once the database lock is released. Use
/// [`close`](LevelDb::close) to flush first.
#[derive(Resource)]
pub struct LevelDb {
    engine: Engine,
    epoch: Instant,
    exec: Box<dyn Execute>,
    io: VecDeque<(IoId, IoRequest, IoClass)>,
    continuing: bool,
    jobs: JobQueue,
    lent: Lent,
    lending: Lending,
    waker: Option<Waker>,
    ops: Ops<()>,
    results: FxHashMap<OpId, Result<Response>>,
    releases: Releases,
}

impl fmt::Debug for LevelDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LevelDb")
            .field("ready", &self.is_ready())
            .field("pending_results", &self.results.len())
            .field("io", &self.io.len())
            .field("jobs", &self.jobs.len())
            .field("lent", &self.lent.len())
            .finish_non_exhaustive()
    }
}

impl Drop for LevelDb {
    fn drop(&mut self) {
        if self.engine.needs_close() {
            self.submit(Request::Close { flush: false }, false);
        }
        loop {
            let now = Instant::now();
            if self.step(JobLane::Everything, Lending::Off, now) || self.reclaim(now) {
                continue;
            }
            if !self.has_outstanding() {
                break;
            }
            self.block(WAIT_SLICE);
        }
    }
}

impl LevelDb {
    /// Opens the database in the directory `path`, creating it if `options` allow it.
    ///
    /// The open is driven like every request: see [`is_ready`](LevelDb::is_ready).
    ///
    /// # Errors
    ///
    /// Fails if `options` are rejected, for instance for naming an unregistered compressor. Errors
    /// of the directory itself surface through [`open_error`](LevelDb::open_error).
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<LevelDb> {
        let options = options.default_label(path.as_ref().display().to_string());
        LevelDb::open_with(StdFiles::new(path.as_ref()), options)
    }

    /// Opens a database that lives in memory only.
    ///
    /// # Errors
    ///
    /// Fails if `options` are rejected.
    pub fn open_in_memory(options: Options) -> Result<LevelDb> {
        LevelDb::open_with(MemFiles::new(), options.create_if_missing(true))
    }

    /// Opens a database on `files`.
    ///
    /// # Errors
    ///
    /// Fails if `options` are rejected.
    pub fn open_with(files: impl Files, options: Options) -> Result<LevelDb> {
        let tag = NEXT_INSTANCE.fetch_add(1, AtomicOrdering::Relaxed);
        let engine = Engine::open(options.default_instance_tag(tag), Time::ZERO)?;
        let mut db = LevelDb {
            engine,
            epoch: Instant::now(),
            exec: Box::new(Executor::new(files)),
            io: VecDeque::new(),
            continuing: false,
            jobs: JobQueue::new(),
            lent: Lent::new(),
            lending: Lending::Off,
            waker: None,
            ops: Ops::new(),
            results: FxHashMap::default(),
            releases: Releases::default(),
        };
        db.accept_outputs();
        Ok(db)
    }

    /// Whether the database has finished opening and serves requests.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.engine.is_ready()
    }

    /// The error that stopped the open, if it failed.
    #[must_use]
    pub fn open_error(&self) -> Option<&Error> {
        self.engine.open_error()
    }

    /// Whether a write submitted now would be accepted rather than fail with
    /// [`ErrorKind::Busy`]; see [`Engine::can_write`].
    #[must_use]
    pub fn can_write(&self) -> bool {
        self.engine.can_write()
    }

    /// Why the engine wants its background work to run soon, or `None` if nothing is pressing; see
    /// [`Engine::needs_progress`].
    #[must_use]
    pub fn needs_progress(&self) -> Option<Urgency> {
        self.engine.needs_progress()
    }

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
    }

    fn has_outstanding(&self) -> bool {
        !self.lent.is_empty() || self.exec.in_flight() > 0
    }

    fn block(&self, timeout: Duration) {
        if self.has_outstanding() {
            let mut select = Select::new();
            select.recv(self.lent.reports());
            self.exec.register(&mut select);
            let _ = select.ready_timeout(timeout);
        } else {
            std::thread::sleep(timeout);
        }
    }

    fn time_of(&self, instant: Instant) -> Time {
        Time::from_duration(instant.saturating_duration_since(self.epoch))
    }

    fn instant_of(&self, time: Time) -> Option<Instant> {
        self.epoch
            .checked_add(Duration::from_nanos(time.as_nanos()))
    }

    fn handle(&mut self, now: Instant, input: Input) {
        self.engine.handle(self.time_of(now), input);
        self.accept_outputs();
    }

    fn accept_outputs(&mut self) {
        while let Some(output) = self.engine.poll() {
            self.accept(output);
        }
    }

    fn accept(&mut self, output: Output) {
        match output {
            Output::Io(id, request, class) => self.io.push_back((id, request, class)),
            Output::Work(id, job) => self.accept_job(id, job),
            Output::Abandon(id) => self.abandon_job(id),
            Output::Ready(_) => {}
            Output::Done(op, result) => self.route(op, result),
            Output::Continue => self.continuing = true,
        }
    }

    fn abandon_job(&mut self, id: WorkId) {
        if !self.jobs.abandon(id) {
            self.lent.abandon(id);
        }
    }

    fn accept_job(&mut self, id: WorkId, job: Job) {
        self.jobs.push(id, job);
    }

    fn route(&mut self, op: OpId, result: Result<Response>) {
        match self.ops.route(op, result) {
            Routed::Deliver((), result) => {
                self.results.insert(op, result);
            }
            Routed::Release(request) => self.releases.push(Release::Request(request)),
            Routed::Dropped => {}
        }
    }

    fn submit(&mut self, request: Request, tracked: bool) -> OpId {
        let op = if tracked {
            self.ops.track(&request, ())
        } else {
            self.ops.untracked()
        };
        self.handle(Instant::now(), Input::Request(op, request));
        op
    }

    fn track(&mut self, request: Request) -> OpId {
        self.submit(request, true)
    }

    fn fire(&mut self, request: Request) {
        self.submit(request, false);
    }

    pub(crate) fn request<T>(&mut self, request: Request) -> Ticket<T> {
        let op = self.track(request);
        Ticket::new(Kind::One(op), &self.releases)
    }

    fn release_dropped(&mut self) -> bool {
        let mut progressed = false;
        while let Some(item) = self.releases.pop() {
            progressed = true;
            match item {
                Release::Op(op) => self.abandon(op),
                Release::Request(request) => self.fire(request),
            }
        }
        progressed
    }

    fn abandon(&mut self, op: OpId) {
        let release = match self.results.remove(&op) {
            Some(result) => result.ok().as_ref().and_then(Response::release),
            None => self.ops.abandon(op).1,
        };
        if let Some(request) = release {
            self.fire(request);
        }
    }

    fn pick(&self, mode: JobLane, lending: Lending) -> Option<(JobLane, bool)> {
        if lending.lends_decodes() {
            return None;
        }
        if lending.lends_jobs() {
            return (mode != JobLane::Background).then_some((JobLane::Requests, false));
        }
        Some((mode, self.engine.flush_urgent()))
    }

    fn has_job(&self, mode: JobLane, lending: Lending) -> bool {
        self.pick(mode, lending)
            .is_some_and(|(lane, urgent)| self.jobs.has_next(lane, urgent))
    }

    fn step_job(&mut self, mode: JobLane, lending: Lending, now: Instant) -> bool {
        let Some((lane, urgent)) = self.pick(mode, lending) else {
            return false;
        };
        let Some((id, job)) = self.jobs.next(lane, urgent) else {
            return false;
        };
        self.step_taken(id, job, now);
        true
    }

    fn take_report(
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

    fn reclaim(&mut self, now: Instant) -> bool {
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

    /// Lends the next file operation the engine marks pooled, a sync, an open, a listing, a disk
    /// read or a table write, to be run on any thread or task with the returned [`IoRunner`], or
    /// `None` if none is waiting. Operations are only held for lending while
    /// the [`Lending`] policy lends them ([`JobsAndIo`](Lending::JobsAndIo) or
    /// [`Everything`](Lending::Everything)); log and MANIFEST appends, closes and the unlock always
    /// run on the driving thread.
    pub fn lend_io(&mut self) -> Option<IoRunner> {
        self.exec.lend()
    }

    /// How many lent file operations are out, run or not, whose results the database has not
    /// picked up yet.
    #[must_use]
    pub fn lent_io(&self) -> usize {
        self.exec.lent()
    }

    /// How many lent jobs are out: lent with [`lend_job`](LevelDb::lend_job) and not yet finished,
    /// waiting for data or given back.
    #[must_use]
    pub fn lent_jobs(&self) -> usize {
        self.lent.len()
    }

    /// Chooses what the drive calls leave for [`lend_job`](LevelDb::lend_job) and
    /// [`lend_io`](LevelDb::lend_io) instead of doing themselves; see [`Lending`]. Work waiting to
    /// be lent does not make [`drive`](LevelDb::drive) answer [`Drive::Busy`], so lend it whenever
    /// [`wants_drive`](LevelDb::wants_drive) says there is work. A host that picks a policy lending
    /// something must lend it, or that work never runs while it only drives:
    /// [`wait`](LevelDb::wait) and dropping the database still run it. [`Lending::Off`] by
    /// default.
    pub fn set_lending(&mut self, lending: Lending) {
        self.lending = lending;
    }

    /// The current [`Lending`] policy.
    #[must_use]
    pub fn lending(&self) -> Lending {
        self.lending
    }

    /// Gives the database a waker to wake when lent work comes back: every
    /// [`JobRunner`] and [`IoRunner`] lent after this call wakes it once it has passed a result
    /// to the database or given its work back. A host that sleeps between drives can then sleep
    /// until the waker fires instead of polling: while a waker is set, [`drive`](LevelDb::drive)
    /// no longer answers [`Drive::At`] just because lent work is out, only for the engine's own
    /// deadlines, and answers [`Drive::Idle`] when nothing else is pending. Lend after every drive
    /// call and before sleeping, since work waiting to be lent never makes `drive` answer
    /// [`Drive::Busy`]. The waker is also woken when the driving thread itself runs a lent
    /// operation, which is harmless.
    pub fn set_waker(&mut self, waker: Waker) {
        self.exec.set_waker(waker.clone());
        self.lent.set_waker(waker.clone());
        self.waker = Some(waker);
    }

    /// Lends the next flush or compaction, flushes first, to be stepped on any thread or task with
    /// the returned [`JobRunner`], or `None` if none is waiting. Block decodes are lent only under
    /// [`Lending::Everything`], and then first; otherwise [`drive`](LevelDb::drive) runs them.
    ///
    /// What the runner produces reaches the engine the next time the database is driven, so keep
    /// driving while jobs are out: [`wants_drive`](LevelDb::wants_drive) stays `true` and
    /// [`drive`](LevelDb::drive) answers [`Drive::At`] until they are back, unless a waker is set
    /// with [`set_waker`](LevelDb::set_waker). See [`set_lending`](LevelDb::set_lending) to keep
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

    fn step_taken(&mut self, id: WorkId, mut job: Job, now: Instant) {
        let step = job.step();
        match step {
            JobStep::Wait => {
                self.handle(now, Input::Work(id, JobReport::Wait(job)));
                return;
            }
            JobStep::Done(_) => {}
            JobStep::More | JobStep::Output(_) | JobStep::ReadAhead(_) => self.jobs.resume(id, job),
        }
        if let Some(report) = step.into_report() {
            self.handle(now, Input::Work(id, report));
        }
    }

    fn deadline_due(&self, now: Instant) -> bool {
        self.engine
            .deadline()
            .is_some_and(|at| self.time_of(now) >= at)
    }

    fn step(&mut self, mode: JobLane, lending: Lending, now: Instant) -> bool {
        if self.release_dropped() {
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

    fn status(&self, mode: JobLane, lending: Lending) -> Drive {
        if !self.releases.is_empty()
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
        let deadline = self.engine.deadline().and_then(|at| self.instant_of(at));
        if self.has_outstanding() && self.waker.is_none() {
            let poll = Instant::now() + OUTSTANDING_HINT;
            return Drive::At(deadline.map_or(poll, |at| at.min(poll)));
        }
        deadline.map_or(Drive::Idle, Drive::At)
    }

    fn run(&mut self, deadline: Instant, mode: JobLane, lending: Lending) -> Drive {
        loop {
            let now = Instant::now();
            if now >= deadline || !self.step(mode, lending, now) {
                break;
            }
        }
        self.status(mode, lending)
    }

    /// Makes progress on everything until `deadline`, on the calling thread: releases dropped
    /// tickets, snapshots and iterators, ends writer delays that are due, runs the file operations
    /// the engine asked for and steps the block decode, flush and compaction jobs, decodes first,
    /// then flushes.
    ///
    /// The work is taken one item at a time, an item being one file operation or one job step (a
    /// chunk of at most 64 KiB or about 64 entries of a merge), and the clock is read before
    /// each. A call overruns the deadline by at most one item, and nothing runs once it has
    /// passed. See [`Drive`] for what the return value asks of the caller.
    /// [`drive_requests`](LevelDb::drive_requests) and [`drive_jobs`](LevelDb::drive_jobs) split
    /// the work for hosts with two priorities: use both, or this.
    pub fn drive(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, JobLane::Everything, self.lending)
    }

    /// Like [`drive`](LevelDb::drive), for the latency-sensitive side: it releases, runs file
    /// operations and ends delays, steps block decode jobs, which requests wait for, and steps the
    /// flush job only while [`Engine::flush_urgent`] says writers are stalled on it. Other jobs wait
    /// for [`drive_jobs`](LevelDb::drive_jobs).
    pub fn drive_requests(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, JobLane::Requests, self.lending)
    }

    /// Like [`drive`](LevelDb::drive), for the background side: it steps the flush and compaction
    /// jobs, flushes first, never a block decode, and like every drive call it also releases,
    /// runs file operations and ends delays. Block decodes, which requests wait for, are left to
    /// [`drive_requests`](LevelDb::drive_requests), so a host that calls only this never answers
    /// a read that needs a decode. Under a [`Lending`] policy other than [`Lending::Off`] the jobs
    /// are lent, so it steps none.
    pub fn drive_jobs(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, JobLane::Background, self.lending)
    }

    /// Drives the database until `ticket` has its answer and takes it, sleeping while only a
    /// writer delay is pending. For tools and tests that have nothing else to do. Rather than
    /// wait for lent jobs it takes them back and steps them itself, so it never depends on another
    /// thread or task making progress.
    ///
    /// # Errors
    ///
    /// Fails with the error of the request, and with [`ErrorKind::Internal`] if the database goes
    /// idle without answering, which happens when the ticket was taken already.
    pub fn wait<T: TicketValue>(&mut self, ticket: &Ticket<T>) -> Result<T> {
        loop {
            if let Some(result) = self.take(ticket) {
                return result;
            }
            match self.run(
                Instant::now()
                    .checked_add(WAIT_SLICE)
                    .unwrap_or_else(Instant::now),
                JobLane::Everything,
                Lending::Off,
            ) {
                Drive::Busy => {}
                Drive::Idle if self.has_outstanding() => {
                    if !self.reclaim(Instant::now()) {
                        self.block(WAIT_SLICE);
                    }
                }
                Drive::At(_) if self.reclaim(Instant::now()) => {}
                Drive::At(due) => {
                    self.block(
                        due.saturating_duration_since(Instant::now())
                            .min(WAIT_SLICE),
                    );
                }
                Drive::Idle => {
                    return self.take(ticket).unwrap_or_else(|| {
                        Err(Error::new(
                            ErrorKind::Internal,
                            "the database is idle but the ticket has no answer",
                        ))
                    });
                }
            }
        }
    }

    /// Whether the result of `ticket` is ready to be taken. A ticket of another database is
    /// done at once, since taking it fails.
    #[must_use]
    pub fn is_done<T>(&self, ticket: &Ticket<T>) -> bool {
        if !ticket.is_from(&self.releases) {
            return true;
        }
        match &ticket.kind {
            Kind::One(op) => self.results.contains_key(op),
            Kind::Many(ops) => ops.iter().all(|op| self.results.contains_key(op)),
        }
    }

    /// Takes the result of `ticket`, or `None` while it is pending or after it was taken. A
    /// ticket of another database fails with [`ErrorKind::InvalidArgument`] and keeps its own
    /// result for its database.
    pub fn take<T: TicketValue>(&mut self, ticket: &Ticket<T>) -> Option<Result<T>> {
        if !ticket.is_from(&self.releases) {
            return Some(Err(Error::new(
                ErrorKind::InvalidArgument,
                "the ticket belongs to another database",
            )));
        }
        let value = match &ticket.kind {
            Kind::One(op) => self.results.remove(op).map(|result| {
                result.and_then(|response| T::from_response(response, &self.releases))
            }),
            Kind::Many(ops) => {
                if !ops.iter().all(|op| self.results.contains_key(op)) {
                    return None;
                }
                let responses = ops
                    .iter()
                    .filter_map(|op| self.results.remove(op))
                    .collect();
                Some(T::from_responses(responses, &self.releases))
            }
        };
        if value.is_some() {
            ticket.mark_taken();
        }
        value
    }

    /// Gives up the result of `ticket`, as dropping it does, and releases it right away.
    #[allow(clippy::needless_pass_by_value)]
    pub fn discard<T>(&mut self, ticket: Ticket<T>) {
        drop(ticket);
        self.release_dropped();
    }

    /// Applies `batch` atomically.
    ///
    /// The ticket fails with the I/O error that stopped the write. The database then refuses
    /// further writes.
    pub fn write(&mut self, batch: WriteBatch) -> Ticket<()> {
        self.write_with(batch, WriteOptions::default())
    }

    /// Like [`write`](LevelDb::write), with `options`: with `sync` the write is on stable storage
    /// when the ticket resolves.
    pub fn write_with(&mut self, batch: WriteBatch, options: WriteOptions) -> Ticket<()> {
        self.request(Request::write(batch, options))
    }

    /// Sets `key` to `value`.
    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Ticket<()> {
        self.put_with(key, value, WriteOptions::default())
    }

    /// Like [`put`](LevelDb::put), with `options`.
    pub fn put_with(
        &mut self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        options: WriteOptions,
    ) -> Ticket<()> {
        self.request(Request::put(key, value, options))
    }

    /// Removes `key`.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Ticket<()> {
        self.delete_with(key, WriteOptions::default())
    }

    /// Like [`delete`](LevelDb::delete), with `options`.
    pub fn delete_with(&mut self, key: impl AsRef<[u8]>, options: WriteOptions) -> Ticket<()> {
        self.request(Request::delete(key, options))
    }

    /// Reads the value of `key`, which is `None` if it has none.
    ///
    /// The ticket fails if a table the lookup needs cannot be read or is corrupt.
    pub fn get(&mut self, key: impl AsRef<[u8]>) -> Ticket<Option<Vec<u8>>> {
        self.get_with(key, ReadOptions::default())
    }

    /// Like [`get`](LevelDb::get), with `options`.
    pub fn get_with(
        &mut self,
        key: impl AsRef<[u8]>,
        options: ReadOptions,
    ) -> Ticket<Option<Vec<u8>>> {
        self.request(Request::get(key, None, options))
    }

    /// Reads the values of `keys` with one lookup each; the ticket resolves to the values in the
    /// order of `keys` once all lookups finished, or to the first error.
    pub fn get_many(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        self.get_many_with(keys, ReadOptions::default())
    }

    /// Like [`get_many`](LevelDb::get_many), with `options`.
    pub fn get_many_with(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        options: ReadOptions,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        self.get_many_at(keys, None, options)
    }

    fn get_many_at(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        snapshot: Option<leveldb::Snapshot>,
        options: ReadOptions,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        let mut keys = keys.into_iter().enumerate().collect::<Vec<_>>();
        keys.sort_unstable_by(|(_, a), (_, b)| a.as_ref().cmp(b.as_ref()));
        let mut ops = keys
            .into_iter()
            .map(|(at, key)| (at, self.track(Request::get(key, snapshot, options))))
            .collect::<Vec<_>>();
        ops.sort_unstable_by_key(|&(at, _)| at);
        let ops = ops.into_iter().map(|(_, op)| op).collect();
        Ticket::new(Kind::Many(ops), &self.releases)
    }

    /// Writes the memtable to a table; the ticket resolves when that is done.
    pub fn flush(&mut self) -> Ticket<()> {
        self.request(Request::Flush)
    }

    /// Compacts the entries between `from` and `to` (the whole database for `None` bounds) down
    /// to the deepest level they reach; the ticket resolves when that is done.
    pub fn compact_range(&mut self, from: Option<&[u8]>, to: Option<&[u8]>) -> Ticket<()> {
        self.request(Request::compact_range(from, to))
    }

    /// Reads the approximate number of bytes of file space the entries of each `(start, limit)`
    /// range use. Memtable contents are not counted.
    pub fn approximate_sizes(&mut self, ranges: &[(&[u8], &[u8])]) -> Ticket<Vec<u64>> {
        self.request(Request::approximate_sizes(ranges))
    }

    /// Resolves when no flush or compaction is running or due.
    pub fn wait_idle(&mut self) -> Ticket<()> {
        self.request(Request::WaitIdle)
    }

    /// Reads `property`, which is `None` if the database has no such property, such as a level
    /// it does not have.
    pub fn property(&mut self, property: Property) -> Ticket<Option<String>> {
        self.request(Request::property(property))
    }

    /// Reads the property called `name` (`leveldb.stats`, for instance), which is `None` if
    /// there is no such property. [`property`](LevelDb::property) names the ones that exist.
    pub fn property_raw(&mut self, name: &str) -> Ticket<Option<String>> {
        self.request(Request::property_raw(name))
    }

    /// Takes a snapshot of the current state.
    pub fn snapshot(&mut self) -> Ticket<Snapshot> {
        self.snapshot_with(ReadOptions::default())
    }

    /// Like [`snapshot`](LevelDb::snapshot), with `options`.
    pub fn snapshot_with(&mut self, options: ReadOptions) -> Ticket<Snapshot> {
        self.request(Request::snapshot(options))
    }

    /// Reads as of `snapshot`: the view has the read methods of the database, and releases
    /// nothing: the snapshot is released when it and its clones are dropped.
    pub fn at<'a>(&'a mut self, snapshot: &'a Snapshot) -> At<'a> {
        At { db: self, snapshot }
    }

    /// Opens a cursor over the current state, for stepping the engine iterator yourself. It
    /// points at no entry until it is moved.
    pub fn cursor(&mut self) -> Ticket<DbIterId> {
        self.cursor_with(&Bounds::all(), ReadOptions::default())
    }

    /// Like [`cursor`](LevelDb::cursor), for a cursor that only yields the keys in `bounds`, read
    /// with `options`.
    pub fn cursor_with(&mut self, bounds: &Bounds, options: ReadOptions) -> Ticket<DbIterId> {
        self.request(Request::new_bounded_iterator(None, bounds, options))
    }

    /// Moves `iter` by `step` and returns what the engine answers: an entry for a seek, a page for
    /// [`IterStep::Next`] and [`IterStep::Prev`].
    ///
    /// An iterator takes one step at a time: take the ticket before making the next step.
    pub fn iter_step(&mut self, iter: &DbIterId, step: IterStep) -> Ticket<IterReply> {
        self.request(Request::step(iter.id(), step))
    }

    /// Moves `iter` to the first entry and returns it.
    pub fn iter_seek_to_first(&mut self, iter: &DbIterId) -> Ticket<Option<Entry>> {
        self.request(Request::step(iter.id(), IterStep::SeekFirst))
    }

    /// Moves `iter` to the last entry and returns it.
    pub fn iter_seek_to_last(&mut self, iter: &DbIterId) -> Ticket<Option<Entry>> {
        self.request(Request::step(iter.id(), IterStep::SeekLast))
    }

    /// Moves `iter` to the first entry at or after `key` and returns it.
    pub fn iter_seek(&mut self, iter: &DbIterId, key: &[u8]) -> Ticket<Option<Entry>> {
        self.request(Request::seek(iter.id(), key))
    }

    /// Moves `iter` forward over up to `max_entries` entries, or until their keys and values
    /// total `max_bytes`, and returns them. See [`IterStep::Next`].
    pub fn iter_next_page(
        &mut self,
        iter: &DbIterId,
        max_entries: usize,
        max_bytes: usize,
    ) -> Ticket<Page> {
        self.request(Request::step(
            iter.id(),
            IterStep::Next {
                max_entries,
                max_bytes,
            },
        ))
    }

    /// Moves `iter` backward over up to `max_entries` entries, or until their keys and values
    /// total `max_bytes`, and returns them. See [`IterStep::Prev`].
    pub fn iter_prev_page(
        &mut self,
        iter: &DbIterId,
        max_entries: usize,
        max_bytes: usize,
    ) -> Ticket<Page> {
        self.request(Request::step(
            iter.id(),
            IterStep::Prev {
                max_entries,
                max_bytes,
            },
        ))
    }

    /// Moves `iter` to the next entry and returns it; `None` once past the last. This steps the
    /// engine one entry at a time: a [`PagedScan`](crate::PagedScan) fetches pages.
    pub fn iter_advance(&mut self, iter: &DbIterId) -> Ticket<Option<Entry>> {
        self.request(Request::step(iter.id(), IterStep::Next1))
    }

    /// Moves `iter` to the previous entry and returns it; `None` once before the first.
    pub fn iter_retreat(&mut self, iter: &DbIterId) -> Ticket<Option<Entry>> {
        self.request(Request::step(iter.id(), IterStep::Prev1))
    }

    /// Releases `iter`. Its ticket resolves when the engine has closed it, and can be discarded.
    #[allow(clippy::needless_pass_by_value)]
    pub fn close_iter(&mut self, iter: DbIterId) -> Ticket<()> {
        self.request(Request::CloseIterator(iter.into_id()))
    }

    pub(crate) fn open_iterator(
        &mut self,
        snapshot: Option<&Snapshot>,
        bounds: &Bounds,
        options: ReadOptions,
    ) -> Ticket<DbIterId> {
        let snapshot = snapshot.map(Snapshot::engine);
        self.request(Request::new_bounded_iterator(snapshot, bounds, options))
    }

    /// Flushes the memtable to a table and releases the database lock. Later requests fail with
    /// [`ErrorKind::Closed`].
    ///
    /// Writes already submitted complete, unless one is stalled on a full level 0, which fails
    /// with [`ErrorKind::Closed`] with the writes behind it. Other requests that are still
    /// waiting fail with [`ErrorKind::Closed`]. The ticket fails with the error that stopped the
    /// flush; the lock is released regardless.
    pub fn close(&mut self) -> Ticket<()> {
        self.request(Request::Close { flush: true })
    }
}

/// The read methods of a [`LevelDb`] as of a snapshot; see [`LevelDb::at`].
#[derive(Debug)]
pub struct At<'a> {
    db: &'a mut LevelDb,
    snapshot: &'a Snapshot,
}

impl At<'_> {
    pub(crate) fn snapshot(&self) -> &Snapshot {
        self.snapshot
    }

    /// Reads the value of `key` as of the snapshot.
    ///
    /// The ticket fails if a table the lookup needs cannot be read or is corrupt, and if the
    /// snapshot is from another database.
    pub fn get(&mut self, key: impl AsRef<[u8]>) -> Ticket<Option<Vec<u8>>> {
        self.get_with(key, ReadOptions::default())
    }

    /// Like [`get`](At::get), with `options`.
    pub fn get_with(
        &mut self,
        key: impl AsRef<[u8]>,
        options: ReadOptions,
    ) -> Ticket<Option<Vec<u8>>> {
        self.db
            .request(Request::get(key, Some(self.snapshot.engine()), options))
    }

    /// Reads the values of `keys` as of the snapshot, as [`LevelDb::get_many`] does.
    pub fn get_many(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        self.get_many_with(keys, ReadOptions::default())
    }

    /// Like [`get_many`](At::get_many), with `options`.
    pub fn get_many_with(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        options: ReadOptions,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        self.db
            .get_many_at(keys, Some(self.snapshot.engine()), options)
    }

    /// Opens a cursor over the snapshot, as [`LevelDb::cursor`] does.
    pub fn cursor(&mut self) -> Ticket<DbIterId> {
        self.cursor_with(&Bounds::all(), ReadOptions::default())
    }

    /// Like [`cursor`](At::cursor), for a cursor that only yields the keys in `bounds`, read with
    /// `options`.
    pub fn cursor_with(&mut self, bounds: &Bounds, options: ReadOptions) -> Ticket<DbIterId> {
        self.db.open_iterator(Some(self.snapshot), bounds, options)
    }
}
