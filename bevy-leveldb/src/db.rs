use crate::exec::{Execute, Executor};
use crate::files::{Files, StdFiles};
use crate::mem::MemFiles;
use crate::ticket::{DbIterId, Kind, Release, Releases, Snapshot, Ticket, TicketValue};
use bevy_ecs::resource::Resource;
use leveldb::cursor::{Bounds, Entry, IterReply, Page};
use leveldb::engine::{
    Engine, Input, IoId, IoRequest, IterStep, Job, JobKind, JobReport, JobStep, OpId, Ops, Output,
    Request, Response, Routed, Urgency, WorkId,
};
use leveldb::{Error, ErrorKind, Options, Property, ReadOptions, Result, WriteBatch, WriteOptions};

use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::fmt;
use std::path::Path;
use std::time::{Duration, Instant};

const WAIT_SLICE: Duration = Duration::from_millis(5);

/// What [`LevelDb::drive`] found left to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Drive {
    /// Nothing is pending. Drive again after making a request.
    Idle,
    /// Work is ready: a file operation to run, a job step to take or a request to release. Drive
    /// again as soon as there is time.
    Busy,
    /// Nothing is ready to run. Drive again at this instant, the engine's deadline: a delay that slows
    /// writers down or a database lock retry.
    At(Instant),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Requests,
    Everything,
}

/// A database that the caller drives. It owns the sans-io engine, the file executor and every
/// open handle, runs no thread of its own and never blocks except in [`wait`](LevelDb::wait).
///
/// Make requests with the methods below, each of which returns a [`Ticket`], and call
/// [`drive`](LevelDb::drive) regularly so file operations run, answers arrive and background
/// flushes and compactions advance; the [`LevelDbPlugin`](crate::LevelDbPlugin) does it every
/// frame. Fetch results with [`take`](LevelDb::take). Everything runs inline on the calling
/// thread, so the thread that drives is the thread that does the work: drive it from a system,
/// from a scheduler task, or move the database into a thread or task of your own and drive it
/// there.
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
    exec: Box<dyn Execute>,
    io: VecDeque<(IoId, IoRequest)>,
    decodes: VecDeque<(WorkId, Job)>,
    flushes: VecDeque<(WorkId, Job)>,
    compactions: VecDeque<(WorkId, Job)>,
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
            .field(
                "jobs",
                &(self.decodes.len() + self.flushes.len() + self.compactions.len()),
            )
            .finish_non_exhaustive()
    }
}

impl Drop for LevelDb {
    fn drop(&mut self) {
        if self.engine.needs_close() {
            self.submit(Request::Close { flush: false }, false);
        }
        while self.step(Mode::Everything, Instant::now()) {}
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
        let mut db = LevelDb {
            engine: Engine::open(options, Instant::now())?,
            exec: Box::new(Executor::new(files)),
            io: VecDeque::new(),
            decodes: VecDeque::new(),
            flushes: VecDeque::new(),
            compactions: VecDeque::new(),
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
            || !self.decodes.is_empty()
            || !self.flushes.is_empty()
            || !self.compactions.is_empty()
            || self.engine.deadline().is_some()
            || !self.releases.is_empty()
    }

    fn handle(&mut self, now: Instant, input: Input) {
        self.engine.handle(now, input);
        self.accept_outputs();
    }

    fn accept_outputs(&mut self) {
        while let Some(output) = self.engine.poll() {
            self.accept(output);
        }
    }

    fn accept(&mut self, output: Output) {
        match output {
            Output::Io(id, request) => self.io.push_back((id, request)),
            Output::Work(id, job) => self.accept_job(id, job),
            Output::Abandon(id) => self.abandon_job(id),
            Output::Ready(_) => {}
            Output::Done(op, result) => self.route(op, result),
        }
    }

    fn abandon_job(&mut self, id: WorkId) {
        self.decodes.retain(|(queued, _)| *queued != id);
        self.flushes.retain(|(queued, _)| *queued != id);
        self.compactions.retain(|(queued, _)| *queued != id);
    }

    fn accept_job(&mut self, id: WorkId, job: Job) {
        match job.kind() {
            JobKind::Decode => self.decodes.push_back((id, job)),
            JobKind::Flush => self.flushes.push_back((id, job)),
            JobKind::Compaction => self.compactions.push_back((id, job)),
        }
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

    fn jobs_allowed(&self, mode: Mode) -> bool {
        mode == Mode::Everything || self.engine.flush_urgent()
    }

    fn has_job(&self, mode: Mode) -> bool {
        !self.decodes.is_empty()
            || (self.jobs_allowed(mode)
                && (!self.flushes.is_empty()
                    || (mode != Mode::Requests && !self.compactions.is_empty())))
    }

    fn step_decode(&mut self, now: Instant) -> bool {
        let Some((id, mut job)) = self.decodes.pop_front() else {
            return false;
        };
        match job.step() {
            JobStep::Done(output) => self.handle(now, Input::Work(id, JobReport::Done(output))),
            JobStep::Wait => self.handle(now, Input::Work(id, JobReport::Wait(job))),
            JobStep::More | JobStep::Output(_) | JobStep::ReadAhead(_) => {
                self.decodes.push_front((id, job));
            }
        }
        true
    }

    fn step_job(&mut self, mode: Mode, now: Instant) -> bool {
        if self.step_decode(now) {
            return true;
        }
        if !self.jobs_allowed(mode) {
            return false;
        }
        let from_flushes = !self.flushes.is_empty();
        let queue = if from_flushes {
            &mut self.flushes
        } else if mode == Mode::Requests {
            return false;
        } else {
            &mut self.compactions
        };
        let Some((id, mut job)) = queue.pop_front() else {
            return false;
        };
        let step = job.step();
        match step {
            JobStep::Wait => {
                self.handle(now, Input::Work(id, JobReport::Wait(job)));
                return true;
            }
            JobStep::Done(_) => {}
            JobStep::More | JobStep::Output(_) | JobStep::ReadAhead(_) => {
                let queue = if from_flushes {
                    &mut self.flushes
                } else {
                    &mut self.compactions
                };
                queue.push_front((id, job));
            }
        }
        if let Some(report) = step.into_report() {
            self.handle(now, Input::Work(id, report));
        }
        true
    }

    fn deadline_due(&self, now: Instant) -> bool {
        self.engine.deadline().is_some_and(|at| now >= at)
    }

    fn step(&mut self, mode: Mode, now: Instant) -> bool {
        if self.release_dropped() {
            return true;
        }
        if self.deadline_due(now) {
            self.handle(now, Input::Tick);
            return true;
        }
        if let Some((id, request)) = self.io.pop_front() {
            let result = self.exec.execute(request);
            self.handle(now, Input::Completed(id, result));
            return true;
        }
        self.step_job(mode, now)
    }

    fn status(&self, mode: Mode) -> Drive {
        if !self.releases.is_empty()
            || !self.io.is_empty()
            || self.has_job(mode)
            || self.deadline_due(Instant::now())
        {
            return Drive::Busy;
        }
        match self.engine.deadline() {
            Some(at) => Drive::At(at),
            None => Drive::Idle,
        }
    }

    fn run(&mut self, deadline: Instant, mode: Mode) -> Drive {
        loop {
            let now = Instant::now();
            if now >= deadline || !self.step(mode, now) {
                break;
            }
        }
        self.status(mode)
    }

    /// Makes progress on everything until `deadline`, on the calling thread: releases dropped
    /// tickets, snapshots and iterators, ends writer delays that are due, runs the file operations
    /// the engine asked for and steps the block decode, flush and compaction jobs, decodes first, then flushes.
    ///
    /// The work is taken one item at a time, an item being one file operation or one job step (a
    /// chunk of at most 256 KiB or about 64 entries of a merge), and the clock is read before
    /// each. A call overruns the deadline by at most one item, and nothing runs once it has
    /// passed. See [`Drive`] for what the return value asks of the caller.
    /// [`drive_requests`](LevelDb::drive_requests) and [`drive_jobs`](LevelDb::drive_jobs) split
    /// the work for hosts with two priorities.
    pub fn drive(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, Mode::Everything)
    }

    /// Like [`drive`](LevelDb::drive), for the latency-sensitive side: it releases, runs file
    /// operations and ends delays, steps block decode jobs, which requests wait for, and steps the flush job only while [`Engine::flush_urgent`]
    /// says writers are about to stall. Other jobs wait for [`drive_jobs`](LevelDb::drive_jobs).
    pub fn drive_requests(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, Mode::Requests)
    }

    /// Like [`drive`](LevelDb::drive), for the background side: it steps the jobs, decodes first and then flushes,
    /// together with the file operations they cause.
    pub fn drive_jobs(&mut self, deadline: Instant) -> Drive {
        self.run(deadline, Mode::Everything)
    }

    /// Drives the database until `ticket` has its answer and takes it, sleeping while only a
    /// writer delay is pending. For tools and tests that have nothing else to do.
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
            match self.drive(Instant::now() + WAIT_SLICE) {
                Drive::Busy => {}
                Drive::At(due) => {
                    std::thread::sleep(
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

    /// Whether the result of `ticket` is ready to be taken.
    #[must_use]
    pub fn is_done<T>(&self, ticket: &Ticket<T>) -> bool {
        match &ticket.kind {
            Kind::One(op) => self.results.contains_key(op),
            Kind::Many(ops) => ops.iter().all(|op| self.results.contains_key(op)),
        }
    }

    /// Takes the result of `ticket`, or `None` while it is pending or after it was taken.
    pub fn take<T: TicketValue>(&mut self, ticket: &Ticket<T>) -> Option<Result<T>> {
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
        let ops = keys
            .into_iter()
            .map(|key| self.track(Request::get(key, snapshot, options)))
            .collect::<Vec<_>>();
        Ticket::new(Kind::Many(ops.into_boxed_slice()), &self.releases)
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
        self.request(Request::step(
            iter.id(),
            IterStep::Next {
                max_entries: 1,
                max_bytes: 0,
            },
        ))
    }

    /// Moves `iter` to the previous entry and returns it; `None` once before the first.
    pub fn iter_retreat(&mut self, iter: &DbIterId) -> Ticket<Option<Entry>> {
        self.request(Request::step(
            iter.id(),
            IterStep::Prev {
                max_entries: 1,
                max_bytes: 0,
            },
        ))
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
