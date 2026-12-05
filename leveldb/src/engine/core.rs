use crate::engine::Time;
use crate::engine::close::{Closing, closed_status};
use crate::engine::compact::Compact;
use crate::engine::flush::Flush;
use crate::engine::io::{IoGate, IoId, IoRequest, IoResult};
use crate::engine::manifest::ManifestCommit;
use crate::engine::manual::Manual;
use crate::engine::memtable::{LookupResult, MemTable};
use crate::engine::memtables::Memtables;
use crate::engine::needs::Reads;
use crate::engine::open::Open;
use crate::engine::snapshot::{Snapshot, SnapshotList};
use crate::engine::work::{JobReport, WorkId};
use crate::options::{Options, ReadOptions};
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::key_types::LookupKey;
use crate::util::types::FileNum;
use crate::versions::Versions;
use crate::versions::level::{Level, PerLevel};

use rustc_hash::FxHashSet;
use std::collections::VecDeque;

pub use crate::engine::protocol::{
    Input, IterId, IterStep, MAX_STEP_ENTRIES, OpId, Output, Request, Response,
};
pub(super) use crate::engine::write::WriteState;

#[derive(Debug)]
pub(super) enum Cont {
    Iter(IterId, OpId),
    Backlog,
}

#[derive(Clone, Copy, Default)]
pub(super) struct LevelStats {
    pub(super) micros: u64,
    pub(super) read: usize,
    pub(super) written: usize,
}

pub(super) struct Parked {
    pub(super) op: OpId,
    pub(super) request: Request,
    after: u64,
}

#[derive(Default)]
pub(super) struct ParkedQueue {
    queue: VecDeque<Parked>,
    ops: FxHashSet<OpId>,
}

impl ParkedQueue {
    fn push(&mut self, parked: Parked) {
        self.ops.insert(parked.op);
        self.queue.push_back(parked);
    }

    fn front(&self) -> Option<&Parked> {
        self.queue.front()
    }

    fn pop(&mut self) -> Option<Parked> {
        let parked = self.queue.pop_front()?;
        self.ops.remove(&parked.op);
        Some(parked)
    }

    fn remove(&mut self, op: OpId) -> bool {
        if !self.ops.remove(&op) {
            return false;
        }
        self.queue.retain(|parked| parked.op != op);
        true
    }

    fn contains(&self, op: OpId) -> bool {
        self.ops.contains(&op)
    }

    pub(super) fn take(&mut self) -> VecDeque<Parked> {
        self.ops.clear();
        std::mem::take(&mut self.queue)
    }
}

pub(super) type ManualRequest = (OpId, Option<Vec<u8>>, Option<Vec<u8>>);

pub(super) struct FlushState {
    pub(super) active: Option<Flush>,
    pub(super) frozen: u64,
    pub(super) flushed: u64,
    pub(super) force_flush: bool,
    pub(super) flush_waiters: Vec<(OpId, u64)>,
}

pub(super) struct Background {
    pub(super) compaction: Option<Compact>,
    pub(super) manual: Option<Manual>,
    pub(super) manual_queue: VecDeque<ManualRequest>,
    pub(super) obsolete: std::collections::BTreeSet<FileNum>,
    pub(super) removing: usize,
}

pub(super) struct Core {
    pub(super) opt: Options,
    pub(super) stats: PerLevel<LevelStats>,
    pub(super) idle_waiters: Vec<OpId>,
    pub(super) versions: Versions,
    pub(super) memtables: Memtables,
    pub(super) commit: ManifestCommit,
    pub(super) write: WriteState,
    pub(super) flush: FlushState,
    pub(super) background: Background,
    pub(super) buffer_size: usize,
    pub(super) parked: ParkedQueue,
    pub(super) failed: Option<Error>,
    pub(super) closing: Option<Closing>,
    pub(super) reads: Reads,
    pub(super) snapshots: SnapshotList,
}

impl Core {
    pub(super) fn writes_blocked(&self) -> bool {
        let switching = self.flush.active.as_ref().is_some_and(Flush::is_switching);
        let stalled = self.memtables.immutable().is_some()
            && self.memtables.active.approx_mem_usage() >= self.buffer_size;
        let l0_full =
            self.versions.current().files[Level::ZERO].len() >= self.opt.l0_stop_writes_trigger;
        switching || stalled || l0_full || self.write.delay_until.is_some()
    }

    pub(super) fn slowed(&self) -> bool {
        self.versions.current().files[Level::ZERO].len() >= self.opt.l0_slowdown_writes_trigger
    }
}

impl Core {
    pub(super) fn completed(&mut self, ox: &mut Outbox, waiting: Waiting, result: IoResult) {
        match waiting {
            Waiting::Write => self.write_progress(ox, result),
            Waiting::Flush if !self.ignores_background() => self.flush_progress(ox, result),
            Waiting::Manifest if !self.ignores_background() => self.manifest_io_done(ox, result),
            Waiting::WorkRead(id, file, offset) => {
                self.work_read_done(ox, id, file, offset, result);
            }
            Waiting::CompactWrite if !self.ignores_background() => {
                self.compact_io_done(ox, result);
            }
            Waiting::Obsolete => {
                if let Err(e) = result {
                    tracing::warn!("Could not remove an obsolete file: {}", e);
                }
                self.background.removing -= 1;
                self.release_idle_waiters(ox);
            }
            Waiting::TableOpen(file) => {
                if let Err(e) = result {
                    self.open_failed(ox, file, &e);
                }
            }
            Waiting::TableRead(file) if self.closing.is_none() => {
                self.table_read_done(ox, file, result);
            }
            Waiting::BlockRead(file, offset) if self.closing.is_none() => {
                self.block_read_done(ox, file, offset, result);
            }
            Waiting::Ignore
            | Waiting::Flush
            | Waiting::Manifest
            | Waiting::CompactWrite
            | Waiting::TableRead(_)
            | Waiting::BlockRead(..) => {}
            Waiting::Open | Waiting::Cleanup | Waiting::Close(_) => {
                tracing::warn!("Ignored a completion that nothing is waiting for: {waiting:?}");
            }
        }
    }

    pub(super) fn tick(&mut self, ox: &mut Outbox) {
        if self.write.delay_until.is_some_and(|at| ox.now() >= at) {
            self.write.delay_until = None;
        }
    }

    fn settle(&mut self, ox: &mut Outbox) {
        self.maybe_freeze(ox);
        self.pump_writes(ox);
        self.release_parked(ox, false);
        self.release_idle_waiters(ox);
    }

    pub(super) fn serve_get(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        key: &[u8],
        snapshot: Option<&Snapshot>,
        read: ReadOptions,
    ) {
        let seq = match snapshot {
            Some(snapshot) => match self.snapshots.check_live(snapshot) {
                Ok(()) => snapshot.sequence(),
                Err(e) => {
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
            },
            None => self.versions.last_sequence(),
        };
        let lookup = LookupKey::new(key, seq);
        let found = match self.memtables.active.get(&lookup) {
            LookupResult::NotFound => self
                .memtables
                .immutable()
                .map_or(LookupResult::NotFound, |imm| imm.get(&lookup)),
            other => other,
        };
        let has_tables = self
            .versions
            .current()
            .files
            .iter()
            .any(|level| !level.is_empty());
        if matches!(found, LookupResult::NotFound) && has_tables {
            self.begin_table_get(ox, op, lookup, read);
            return;
        }
        let result = match found {
            LookupResult::Value(value) => Ok(Response::Value(Some(value))),
            LookupResult::Deleted | LookupResult::NotFound => Ok(Response::Value(None)),
        };
        ox.out.push_back(Output::Done(op, result));
    }

    pub(super) fn serve(&mut self, ox: &mut Outbox, op: OpId, request: Request) {
        if self.closing.is_some() {
            ox.out.push_back(Output::Done(op, Err(closed_status())));
            return;
        }
        let waits = match &request {
            Request::Get { options, .. }
            | Request::GetSnapshot { options }
            | Request::NewIterator { options, .. } => options.wait_for_pending_writes,
            Request::Flush | Request::WaitIdle => true,
            _ => false,
        };
        let cancellable =
            waits || matches!(request, Request::Get { .. } | Request::ApproximateSizes(_));
        if cancellable && (self.parked.contains(op) || self.reads.is_live(op)) {
            let in_use = Error::new(ErrorKind::InvalidArgument, "the op id is in use");
            ox.out.push_back(Output::Done(op, Err(in_use)));
            return;
        }
        if waits && self.write.accepted_writes > self.write.applied_writes {
            self.parked.push(Parked {
                op,
                request,
                after: self.write.accepted_writes,
            });
            return;
        }
        self.serve_now(ox, op, request);
    }

    pub(super) fn drop_iterator(&mut self, ox: &mut Outbox, id: IterId, step_error: &Error) {
        if let Some(iter) = self.reads.iters.remove(&id) {
            for &id in iter.pinned() {
                self.memtables.unpin(id);
            }
            let queued = iter.queued.into_iter().map(|(op, _)| op);
            for step_op in iter.in_flight.into_iter().chain(queued) {
                ox.out
                    .push_back(Output::Done(step_op, Err(step_error.clone())));
            }
        }
    }

    fn remove_iterator(&mut self, ox: &mut Outbox, id: IterId, step_error: &Error) {
        self.drop_iterator(ox, id, step_error);
        self.collect_obsolete(ox);
    }

    pub(super) fn flush_target(&mut self) -> u64 {
        if self.memtables.active.len() > 0 {
            self.flush.force_flush = true;
            self.flush.frozen + 1
        } else {
            self.flush.frozen
        }
    }

    fn cancel(&mut self, ox: &mut Outbox, target: OpId) {
        let cancelled = Error::new(ErrorKind::Cancelled, "the operation was cancelled");
        if self.parked.remove(target)
            || self.reads.gets.remove(&target).is_some()
            || self.reads.sizes.remove(&target).is_some()
        {
            ox.respond(target, Err(cancelled));
        }
    }

    pub(super) fn release_parked(&mut self, ox: &mut Outbox, all: bool) {
        let all = all || (self.failed.is_some() && self.write.group.is_none());
        while let Some(parked) = self.parked.front() {
            if !all && parked.after > self.write.applied_writes {
                return;
            }
            let Some(Parked { op, request, .. }) = self.parked.pop() else {
                return;
            };
            self.serve_now(ox, op, request);
        }
    }

    fn serve_now(&mut self, ox: &mut Outbox, op: OpId, request: Request) {
        match request {
            Request::Get {
                key,
                snapshot,
                options,
            } => {
                self.serve_get(ox, op, &key, snapshot.as_ref(), options);
            }
            Request::GetSnapshot { .. } => {
                if self.snapshots.len() >= self.opt.max_snapshots {
                    let busy = Error::new(ErrorKind::Busy, "too many snapshots are live");
                    ox.out.push_back(Output::Done(op, Err(busy)));
                    return;
                }
                let snapshot = self.snapshots.new_snapshot(self.versions.last_sequence());
                ox.out
                    .push_back(Output::Done(op, Ok(Response::Snapshot(snapshot))));
            }
            Request::NewIterator {
                snapshot,
                bounds,
                options,
            } => self.new_iterator(ox, op, snapshot, bounds, options),
            Request::Iter { id, step } => {
                self.begin_iter_step(ox, op, id, step);
            }
            Request::Flush => {
                if let Some(e) = self.failed.clone() {
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
                let target = self.flush_target();
                if self.flush.flushed >= target {
                    ox.out.push_back(Output::Done(op, Ok(Response::Flushed)));
                } else {
                    self.flush.flush_waiters.push((op, target));
                    self.maybe_freeze(ox);
                }
            }
            Request::CompactRange { from, to } => self.begin_manual(ox, op, from, to),
            Request::ApproximateSizes(ranges) => self.begin_sizes(ox, op, ranges),
            Request::WaitIdle => {
                if let Some(e) = self.failed.clone() {
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
                self.idle_waiters.push(op);
                self.maybe_compact(ox);
                self.release_idle_waiters(ox);
            }
            Request::Property(name) => {
                let value = self.property(&name);
                ox.out
                    .push_back(Output::Done(op, Ok(Response::Property(value))));
            }
            Request::Close { flush } => self.begin_close(ox, op, flush),
            Request::CloseIterator(id) => {
                let closed = Error::new(ErrorKind::InvalidArgument, "iterator closed");
                self.remove_iterator(ox, id, &closed);
                ox.out.push_back(Output::Done(op, Ok(Response::Closed)));
            }
            Request::ReleaseSnapshot(snapshot) => {
                self.snapshots.release(snapshot);
                ox.out.push_back(Output::Done(op, Ok(Response::Released)));
            }
            Request::Cancel(target) => {
                self.cancel(ox, target);
                ox.out.push_back(Output::Done(op, Ok(Response::Cancelled)));
            }
            Request::Write { batch, sync } => {
                if let Some(e) = &self.failed {
                    let e = e.clone();
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
                if batch.count() == u32::MAX {
                    let e =
                        Error::new(ErrorKind::InvalidArgument, "the batch has too many entries");
                    ox.out.push_back(Output::Done(op, Err(e)));
                    return;
                }
                if self.write_queue_full() {
                    let busy = Error::new(ErrorKind::Busy, "too many writes are queued");
                    ox.out.push_back(Output::Done(op, Err(busy)));
                    return;
                }
                self.write.queued_bytes += batch.approximate_size();
                self.write.accepted_writes += 1;
                self.write.queue.push_back((op, batch, sync));
                self.pump_writes(ox);
            }
        }
    }

    pub(super) fn release_idle_waiters(&mut self, ox: &mut Outbox) {
        let idle = self.flush.active.is_none()
            && self.memtables.immutable().is_none()
            && self.background.compaction.is_none()
            && self.background.manual.is_none()
            && self.background.manual_queue.is_empty()
            && self.background.removing == 0
            && !self.versions.needs_compaction()
            && !self.writes_blocked();
        if !idle {
            return;
        }
        for op in std::mem::take(&mut self.idle_waiters) {
            ox.out.push_back(Output::Done(op, Ok(Response::Idle)));
        }
    }

    pub(super) fn latch_failure(&mut self, ox: &mut Outbox, e: &Error) {
        let e = self.failed.get_or_insert_with(|| e.clone()).clone();
        self.write.delay_until = None;
        self.abandon_flush_job(ox);
        self.background.abandon_compaction_job(ox);
        let in_flight = self.write.group.as_ref().map_or(0, |group| group.ops.len());
        self.write.queued_bytes = self.write.group.as_ref().map_or(0, |group| {
            group
                .ops
                .iter()
                .map(|(_, batch, _)| batch.approximate_size())
                .sum()
        });
        let unresolved = (in_flight + self.write.queue.len()) as u64;
        self.write.applied_writes = self.write.accepted_writes - unresolved;
        self.release_parked(ox, false);
        let mut ops: Vec<OpId> = Vec::new();
        ops.extend(self.write.queue.drain(..).map(|(op, ..)| op));
        ops.extend(self.flush.flush_waiters.drain(..).map(|(op, _)| op));
        ops.append(&mut self.idle_waiters);
        if let Some(manual) = self.background.manual.take() {
            ops.push(manual.op());
        }
        ops.extend(self.background.manual_queue.drain(..).map(|(op, ..)| op));
        for op in ops {
            ox.out.push_back(Output::Done(op, Err(e.clone())));
        }
    }
}

pub(super) enum State {
    Opening(Box<Open>),
    Ready(Box<Core>),
    Failed(Error),
    Closed,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Waiting {
    Open,
    Write,
    Flush,
    Manifest,
    TableOpen(FileNum),
    TableRead(FileNum),
    BlockRead(FileNum, u64),
    Close(OpId),
    WorkRead(WorkId, FileNum, u64),
    CompactWrite,
    Cleanup,
    Obsolete,
    Ignore,
}

/// The database as a state machine. [`handle`](Engine::handle) takes an [`Input`] and
/// [`poll`](Engine::poll) yields the resulting [`Output`]s; the engine never blocks and does no
/// I/O itself. See the [module documentation](crate::engine) for how to drive it.
pub struct Engine {
    pub(super) opt: Options,
    pub(super) state: State,
    pub(super) ox: Outbox,
    pub(super) backlog: VecDeque<(OpId, Request)>,
    pub(super) backlog_bytes: usize,
    pub(super) close_requested: bool,
    pub(super) span: tracing::Span,
}

pub(super) struct Outbox {
    pub(super) clock: Time,
    pub(super) out: VecDeque<Output>,
    next_io: u64,
    pub(super) next_work: u64,
    pub(super) gate: IoGate<Waiting>,
    conts: VecDeque<Cont>,
    continuing: bool,
}

impl Outbox {
    pub(super) fn now(&self) -> Time {
        self.clock
    }

    pub(super) fn defer(&mut self, cont: Cont) {
        self.conts.push_back(cont);
        self.ask_continue();
    }

    fn ask_continue(&mut self) {
        if !self.continuing && !self.conts.is_empty() {
            self.continuing = true;
            self.out.push_back(Output::Continue);
        }
    }

    fn next_cont(&mut self) -> Option<Cont> {
        self.continuing = false;
        self.conts.pop_front()
    }

    pub(super) fn respond(&mut self, op: OpId, result: Result<Response>) {
        self.out.push_back(Output::Done(op, result));
    }

    pub(super) fn issue(&mut self, waiting: Waiting, request: IoRequest) {
        let id = IoId(self.next_io);
        self.next_io += 1;
        self.gate.issue(id, request, waiting, &mut self.out);
    }

    pub(super) fn close_open_handles(&mut self) {
        for file in self.gate.open_handles() {
            self.issue(Waiting::Ignore, IoRequest::Close(file));
        }
    }

    pub(super) fn finish_io(&mut self, id: IoId, succeeded: bool) -> Option<Waiting> {
        self.gate.finish(id, succeeded)
    }

    pub(super) fn release_io(&mut self) {
        self.gate.release(&mut self.out);
    }
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.state {
            State::Opening(_) => "opening",
            State::Ready(_) => "ready",
            State::Failed(_) => "failed",
            State::Closed => "closed",
        };
        f.debug_struct("Engine")
            .field("state", &state)
            .field("pending_outputs", &self.ox.out.len())
            .field("backlog", &self.backlog.len())
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// Starts opening the database described by `opt`, which is checked and clipped first like
    /// [`Options::default`] values are meant to be. The first outputs ask for the I/O of
    /// recovery; [`Output::Ready`] reports how it ended. Requests submitted before then wait.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `opt` cannot work, for instance because its compressor is
    /// not registered in its compressor list.
    pub fn open(opt: Options, now: Time) -> Result<Engine> {
        let opt = opt.sanitized()?;
        let span = crate::options::database_span(&opt);
        let mem = MemTable::new(opt.cmp.clone());
        let mut gate = IoGate::new(crate::engine::needs::table_slots(&opt));
        gate.set_inline_reads(opt.inline_reads);
        let mut engine = Engine {
            opt,
            state: State::Opening(Box::new(Open::new(mem, now))),
            ox: Outbox {
                clock: now,
                out: VecDeque::new(),
                next_io: 0,
                next_work: 0,
                gate,
                conts: VecDeque::new(),
                continuing: false,
            },
            backlog: VecDeque::new(),
            backlog_bytes: 0,
            close_requested: false,
            span,
        };
        engine.ox.issue(Waiting::Open, IoRequest::Lock);
        Ok(engine)
    }

    /// Takes the next output, or `None` once the engine waits for more input.
    pub fn poll(&mut self) -> Option<Output> {
        self.ox.out.pop_front()
    }

    /// Feeds the engine an input. Call [`poll`](Engine::poll) afterwards until it returns `None`.
    pub fn handle(&mut self, now: Time, input: Input) {
        self.ox.clock = now;
        if self.span.is_disabled() {
            self.apply(input);
        } else {
            let span = self.span.clone();
            let _entered = span.enter();
            self.apply(input);
        }
    }

    fn apply(&mut self, input: Input) {
        if matches!(input, Input::Request(_, Request::Close { .. })) {
            self.close_requested = true;
        }
        match &mut self.state {
            State::Ready(core) => core.tick(&mut self.ox),
            State::Opening(_) => self.retry_lock(),
            State::Failed(_) | State::Closed => {}
        }
        match (input, &mut self.state) {
            (Input::Request(op, request), State::Opening(_)) => {
                self.request_while_opening(op, request);
            }
            (Input::Request(op, _), State::Failed(e)) => {
                self.ox.out.push_back(Output::Done(op, Err(e.clone())));
            }
            (Input::Request(op, _), State::Closed) => {
                self.ox
                    .out
                    .push_back(Output::Done(op, Err(closed_status())));
            }
            (Input::Request(op, request), State::Ready(_)) if !self.backlog.is_empty() => {
                self.queue_backlog(op, request);
            }
            (Input::Request(op, request), State::Ready(core)) => {
                core.serve(&mut self.ox, op, request);
            }
            (Input::Continue, _) => self.continue_work(),
            (Input::Completed(io, result), _) => self.completed(io, result),
            (Input::Work(id, report), State::Ready(core)) => {
                core.work_report(&mut self.ox, id, report);
            }
            (Input::Work(id, JobReport::Done(output)), State::Opening(_)) => {
                self.open_work_done(id, output);
            }
            (Input::Work(id, _), State::Opening(_)) => {
                tracing::warn!("Ignored a report for {id:?} that recovery does not expect");
            }
            (Input::Tick, State::Ready(core)) => core.tick(&mut self.ox),
            (Input::Tick, State::Opening(_)) => self.retry_lock(),
            (Input::Work(..) | Input::Tick, _) => {}
        }
        if let State::Ready(core) = &mut self.state {
            core.settle(&mut self.ox);
            core.advance_close(&mut self.ox);
        }
        self.fail_stranded_backlog();
        self.ox.release_io();
    }

    fn continue_work(&mut self) {
        let Some(cont) = self.ox.next_cont() else {
            return;
        };
        match (cont, &mut self.state) {
            (Cont::Iter(id, op), State::Ready(core)) => core.continue_iter(&mut self.ox, id, op),
            (Cont::Backlog, State::Ready(_)) => self.serve_backlog(),
            _ => {}
        }
        self.ox.ask_continue();
    }

    fn completed(&mut self, io: IoId, result: IoResult) {
        let Some(waiting) = self.ox.finish_io(io, result.is_ok()) else {
            tracing::warn!("Ignored a completion for {io:?}, which is not an outstanding request");
            return;
        };
        match (waiting, &mut self.state) {
            (Waiting::Open, _) => self.open_progress(result),
            (Waiting::Cleanup, _) => self.cleanup_done(&result),
            (Waiting::Close(op), _) => self.finish_close(op, result),
            (waiting, State::Ready(core)) => core.completed(&mut self.ox, waiting, result),
            (Waiting::Ignore, _) => {}
            (waiting, _) => {
                tracing::warn!("Ignored a completion that nothing is waiting for: {waiting:?}");
            }
        }
    }

    pub(super) fn finish_close(&mut self, op: OpId, result: IoResult) {
        let flush_error = match &self.state {
            State::Ready(core) => core.closing.filter(|c| c.flush).and(core.failed.clone()),
            _ => None,
        };
        self.state = State::Closed;
        let response = match (result, flush_error) {
            (Err(e), _) | (Ok(_), Some(e)) => Err(e),
            (Ok(_), None) => Ok(Response::Closed),
        };
        self.ox.out.push_back(Output::Done(op, response));
    }

    /// The instant at which the engine wants to be sent [`Input::Tick`], if it does. A host
    /// sleeps until it after every poll and keeps no timer of its own: the engine sets it to slow
    /// writers while level 0 is crowded and to retry a database lock that is still held, and
    /// clears it when it no longer matters, on close and on failure included. An early or stale
    /// tick is ignored, so a host may tick whenever it wakes.
    #[must_use]
    pub fn deadline(&self) -> Option<Time> {
        match &self.state {
            State::Opening(open) => open.lock_retry_at,
            State::Ready(core) => core.write.delay_until,
            State::Failed(_) | State::Closed => None,
        }
    }

    /// The memtable pins held by iterators, and the retired memtables they keep readable.
    #[cfg(test)]
    #[must_use]
    pub fn memtable_pins(&self) -> (usize, usize) {
        match &self.state {
            State::Ready(core) => core.memtables.retained(),
            _ => (0, 0),
        }
    }

    /// Whether any snapshot is still held.
    #[cfg(test)]
    pub fn has_snapshots(&mut self) -> bool {
        match &mut self.state {
            State::Ready(core) => !core.snapshots.empty(),
            _ => false,
        }
    }

    #[cfg(test)]
    #[must_use]
    #[allow(missing_docs)]
    pub fn pooled_buffers(&self) -> (u64, usize) {
        match &self.state {
            State::Ready(core) => (core.write.buffers.reused(), core.write.buffers.pooled()),
            _ => (0, 0),
        }
    }

    /// The number of table files in the current version.
    #[cfg(test)]
    pub fn level_file_count(&self) -> usize {
        match &self.state {
            State::Ready(core) => core.versions.current().files.iter().map(Vec::len).sum(),
            _ => 0,
        }
    }

    /// The number of table files at each level of the current version.
    #[cfg(test)]
    pub fn level_file_counts(&self) -> Vec<usize> {
        match &self.state {
            State::Ready(core) => core.versions.current().files.iter().map(Vec::len).collect(),
            _ => Vec::new(),
        }
    }

    /// The bytes compactions have read and written, summed over all levels.
    #[cfg(test)]
    #[must_use]
    pub fn compaction_totals(&self) -> (usize, usize) {
        match &self.state {
            State::Ready(core) => core.stats.iter().fold((0, 0), |(read, written), s| {
                (read + s.read, written + s.written)
            }),
            _ => (0, 0),
        }
    }

    /// The numbers of the table files in the current version.
    #[cfg(test)]
    #[must_use]
    pub fn version_files(&self) -> std::collections::BTreeSet<FileNum> {
        match &self.state {
            State::Ready(core) => core
                .versions
                .current()
                .files
                .iter()
                .flat_map(|level| level.iter().map(|f| f.num))
                .collect(),
            _ => std::collections::BTreeSet::new(),
        }
    }

    /// Whether the database is open: true from a successful open until a close or a failure of the
    /// open has ended it. A close that is still under way counts as open, but it refuses requests.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        matches!(self.state, State::Ready(_))
    }

    /// Whether the engine is still opening.
    #[must_use]
    pub fn is_opening(&self) -> bool {
        matches!(self.state, State::Opening(_))
    }

    /// The error that failed the running database, if one did. Every later write and background
    /// task fails with it until the database is reopened; reads still work.
    #[must_use]
    pub fn failure(&self) -> Option<&Error> {
        match &self.state {
            State::Ready(core) => core.failed.as_ref(),
            _ => None,
        }
    }

    /// The error that stopped the open, if it failed.
    #[must_use]
    pub fn open_error(&self) -> Option<&Error> {
        match &self.state {
            State::Failed(e) => Some(e),
            _ => None,
        }
    }

    /// Whether a [`Request::Close`] finished, so the database lock is released.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        matches!(self.state, State::Closed)
    }

    /// Whether the engine still holds or is taking the database lock and no [`Request::Close`]
    /// was submitted, so a host going away must submit one.
    #[must_use]
    pub fn needs_close(&self) -> bool {
        !self.close_requested && matches!(self.state, State::Opening(_) | State::Ready(_))
    }
}

#[cfg(test)]
mod tests;
