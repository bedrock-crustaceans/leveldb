mod drive;
mod requests;

pub use drive::{Drive, Lending};

use crate::exec::Executor;
use crate::files::{Files, MemFiles, StdFiles};
use crate::runner::Lent;
use crate::ticket::{Kind, Release, Releases, Ticket, TicketValue};
use crate::waker::SharedWaker;
use bevy_ecs::resource::Resource;
use drive::WAIT_SLICE;
use leveldb::engine::{
    Engine, Input, IoClass, IoId, IoRequest, Job, JobLane, JobQueue, OpId, Ops, Output, Request,
    Response, Routed, Status, Time, Urgency, WorkId, WriteGate,
};
use leveldb::{Error, ErrorKind, Options, Result};
use leveldb_files::DynFiles;
use leveldb_files::{Clock, db_label};

use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::fmt;
use std::path::Path;
use std::time::Instant;

/// A database that the caller drives. It owns the sans-io engine, the file executor and every open
/// handle. It starts no thread and blocks only in [`wait`](LevelDb::wait).
///
/// Each request method returns a [`Ticket`]. Call [`drive`](LevelDb::drive) regularly so file
/// operations run, answers arrive and background work advances; the
/// [`LevelDbPlugin`](crate::LevelDbPlugin) does this every frame. Fetch results with
/// [`take`](LevelDb::take). The work runs on the thread that drives, so drive from a system, from a
/// scheduler task, or from a thread or task you moved the database into. Flushes and compactions can
/// instead be lent with [`lend_job`](LevelDb::lend_job).
///
/// A request observes the writes applied when it was made. A write is applied when its ticket
/// resolves, so take a write's ticket before reading what it wrote, or set
/// [`ReadOptions::wait_for_pending_writes`](leveldb::ReadOptions::wait_for_pending_writes).
///
/// Requests made before the open finishes wait in the engine. If the open fails, they all resolve to
/// the open error. See [`is_ready`](LevelDb::is_ready) and [`error`](LevelDb::error).
///
/// Dropping the database closes it without flushing and returns once the lock is released.
/// Unflushed writes stay in the log and are recovered on the next open. Use
/// [`close`](LevelDb::close) to flush first.
#[derive(Resource)]
pub struct LevelDb {
    engine: Engine,
    clock: Clock,
    exec: Executor,
    io: VecDeque<(IoId, IoRequest, IoClass)>,
    continuing: bool,
    jobs: JobQueue,
    lent: Lent,
    lending: Lending,
    waker: SharedWaker,
    ops: Ops<()>,
    results: FxHashMap<OpId, Result<Response>>,
    releases: Releases,
    gate: WriteGate<()>,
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
    /// Opens the database in the directory `path`, creating it if `options` allow. Driven like every
    /// request; see [`is_ready`](LevelDb::is_ready).
    ///
    /// # Errors
    ///
    /// Fails if `options` are rejected, for instance by naming an unregistered compressor. Errors
    /// from the directory itself surface through [`error`](LevelDb::error).
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<LevelDb> {
        let options = options.default_label(db_label(path.as_ref()));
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
        let mut gate = WriteGate::new(&options);
        gate.set_enabled(false);
        let engine = Engine::open(options, Time::ZERO)?;
        let waker = SharedWaker::default();
        let mut db = LevelDb {
            engine,
            clock: Clock::new(),
            exec: Executor::new(DynFiles::new(files), waker.clone()),
            io: VecDeque::new(),
            continuing: false,
            jobs: JobQueue::new(),
            lent: Lent::new(waker.clone()),
            lending: Lending::Off,
            waker,
            ops: Ops::new(),
            results: FxHashMap::default(),
            releases: Releases::default(),
            gate,
        };
        db.accept_outputs();
        Ok(db)
    }

    /// Whether the database has finished opening and is healthy: not closed, and with no
    /// [`error`](LevelDb::error).
    #[must_use]
    pub fn is_ready(&self) -> bool {
        matches!(self.engine.status(), Status::Ready)
    }

    /// The error that stopped the database, or `None` while it opens, works or is closed.
    ///
    /// After a failed flush, compaction or log write, reads still work and every write fails with
    /// this error until the database is opened again. After a failed open, or a panic in user code
    /// such as a comparator, every request fails.
    #[must_use]
    pub fn error(&self) -> Option<&Error> {
        self.engine.status().error()
    }

    /// Whether a write submitted now would be accepted instead of failing with [`ErrorKind::Busy`].
    /// See [`Engine::can_write`].
    ///
    /// `false` usually means that the write queue is full, which passes. It is also `false` for good
    /// once the database has an [`error`](LevelDb::error) or is closed, so check
    /// [`error`](LevelDb::error) before skipping a write. With
    /// [`set_queue_writes`](LevelDb::set_queue_writes) on, a write past the limit waits instead of
    /// failing.
    #[must_use]
    pub fn can_write(&self) -> bool {
        self.engine.can_write()
    }

    /// Why the engine wants background work to run soon, or `None` if nothing is pressing. See
    /// [`Engine::needs_progress`].
    #[must_use]
    pub fn needs_progress(&self) -> Option<Urgency> {
        self.engine.needs_progress()
    }

    fn handle(&mut self, now: Instant, input: Input) {
        self.engine.handle_caught(self.clock.time_of(now), input);
        self.accept_outputs();
    }

    fn accept_outputs(&mut self) {
        while let Some(output) = self.engine.poll() {
            self.accept(output);
        }
        self.fail_unanswered();
    }

    fn fail_unanswered(&mut self) {
        let Status::Failed(error) = self.engine.status() else {
            return;
        };
        if self.ops.is_empty() || !self.io.is_empty() || !self.exec.is_idle() {
            return;
        }
        let error = error.clone();
        for op in self.ops.unanswered() {
            self.route(op, Err(error.clone()));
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
        self.gate.complete(op);
        self.admit_held();
    }

    fn submit(&mut self, request: Request, tracked: bool) -> OpId {
        let op = if tracked {
            self.ops.track(&request, ())
        } else {
            self.ops.untracked()
        };
        if let Some((op, request, ())) = self.gate.submit(op, request, ()) {
            self.handle(Instant::now(), Input::Request(op, request));
        }
        op
    }

    fn admit_held(&mut self) {
        while let Some((op, request, ())) = self.gate.release() {
            self.handle(Instant::now(), Input::Request(op, request));
        }
    }

    /// Chooses what happens to a write while more than
    /// [`max_queued_write_bytes`](Options::max_queued_write_bytes) of writes wait. With `false`,
    /// the default, it fails with [`ErrorKind::Busy`]. With `true` it is held here, in order with
    /// every request behind it, until earlier writes are answered, as the tokio host does.
    pub fn set_queue_writes(&mut self, queue: bool) {
        self.gate.set_enabled(queue);
        self.admit_held();
    }

    fn track(&mut self, request: Request) -> OpId {
        self.submit(request, true)
    }

    fn fire(&mut self, request: Request) {
        self.submit(request, false);
    }

    pub(crate) fn releases(&self) -> &Releases {
        &self.releases
    }

    pub(crate) fn request<T>(&mut self, request: Request) -> Ticket<T> {
        let op = self.track(request);
        Ticket::new(Kind::One(op), &self.releases)
    }

    pub(crate) fn refuse<T>(&mut self, reason: &'static str) -> Ticket<T> {
        let op = self.ops.untracked();
        self.results
            .insert(op, Err(Error::new(ErrorKind::InvalidArgument, reason)));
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

    fn abandon_pending(&mut self, op: OpId) -> Option<Request> {
        let cancel = self.ops.abandon(op).1;
        if cancel.is_some() && self.gate.cancel(op) {
            let cancelled = Error::new(ErrorKind::Cancelled, "the operation was cancelled");
            let _ = self.ops.route(op, Err(cancelled));
            return None;
        }
        cancel
    }

    fn abandon(&mut self, op: OpId) {
        let release = match self.results.remove(&op) {
            Some(result) => result.ok().as_ref().and_then(Response::release),
            None => self.abandon_pending(op),
        };
        if let Some(request) = release {
            self.fire(request);
        }
    }

    /// Drives the database until `ticket` has its answer, then consumes the ticket and takes the
    /// answer. Sleeps while only a writer delay is pending. For tools and tests that have nothing
    /// else to do. Lent jobs are taken back and stepped here, so it never depends on another thread.
    ///
    /// # Errors
    ///
    /// Fails with the error of the request, and with [`ErrorKind::Internal`] if the database goes
    /// idle without answering.
    pub fn wait<T: TicketValue>(&mut self, mut ticket: Ticket<T>) -> Result<T> {
        loop {
            if let Some(result) = self.take(&mut ticket) {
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
                    return self.take(&mut ticket).unwrap_or_else(|| {
                        Err(Error::new(
                            ErrorKind::Internal,
                            "the database is idle but the request has no answer",
                        ))
                    });
                }
            }
        }
    }

    /// Whether the result of `ticket` is ready to be taken. A ticket of another database counts as
    /// ready, since taking it fails.
    #[must_use]
    pub fn is_done<T>(&self, ticket: &Ticket<T>) -> bool {
        if !ticket.is_from(&self.releases) {
            return true;
        }
        match &ticket.kind {
            Kind::One(op) => self.results.contains_key(op),
            Kind::Many(ops, _) => ops.iter().all(|op| self.results.contains_key(op)),
        }
    }

    /// Takes the result of `ticket`, or `None` while it is pending or after it was taken. A ticket of
    /// another database fails with [`ErrorKind::InvalidArgument`] and keeps its result for its own
    /// database.
    pub fn take<T: TicketValue>(&mut self, ticket: &mut Ticket<T>) -> Option<Result<T>> {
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
            Kind::Many(ops, join) => {
                if !ops.iter().all(|op| self.results.contains_key(op)) {
                    return None;
                }
                let responses = ops
                    .iter()
                    .filter_map(|op| self.results.remove(op))
                    .collect();
                Some(join(responses))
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
}
