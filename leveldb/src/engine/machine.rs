use crate::engine::Time;
use crate::engine::close::closed_status;
use crate::engine::core::Core;
use crate::engine::io::{IoGate, IoId, IoRequest, IoResult};
use crate::engine::memtable::MemTable;
use crate::engine::op_queue::OpQueue;
use crate::engine::open::Open;
use crate::engine::outbox::{Cont, Outbox, Waiting};
use crate::engine::protocol::{Input, OpId, Output, Request, Response};
use crate::engine::work::JobReport;
use crate::options::Options;
use crate::table::table_options::TableOptions;
use crate::util::error::{Error, ErrorKind, Result};

#[cfg(test)]
use crate::util::types::FileNum;
#[cfg(test)]
use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

pub(super) enum State {
    Opening(Box<Open>),
    Ready(Box<Core>),
    Failed(Error),
    Closed,
}

/// Where an [`Engine`] is in its life, from [`Engine::status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Status<'a> {
    /// Recovery is still running. Requests wait until it ends.
    Opening,
    /// The database is open and healthy. A close still under way counts as open but refuses
    /// requests.
    Ready,
    /// The database is open, but a flush, a compaction or a log write failed with this error.
    /// Reads still work. Writes, flushes and compactions fail with it until the database is
    /// opened again.
    Degraded(&'a Error),
    /// The open failed with this error, a close ended it early, or the engine panicked under
    /// [`Engine::handle_caught`]. Every request fails with it.
    Failed(&'a Error),
    /// A [`Request::Close`] finished and the database lock is released.
    Closed,
}

impl<'a> Status<'a> {
    /// The error of a [`Status::Degraded`] or [`Status::Failed`] engine.
    #[must_use]
    pub fn error(self) -> Option<&'a Error> {
        match self {
            Status::Degraded(e) | Status::Failed(e) => Some(e),
            _ => None,
        }
    }
}

/// The database as a state machine. [`handle`](Engine::handle) takes an [`Input`] and
/// [`poll`](Engine::poll) yields the resulting [`Output`]s.
///
/// See the [module documentation](crate::engine) for how to drive it.
pub struct Engine {
    pub(super) opt: Arc<Options>,
    pub(super) table_opt: Arc<TableOptions>,
    pub(super) state: State,
    pub(super) ox: Outbox,
    pub(super) backlog: OpQueue<Request>,
    pub(super) backlog_bytes: usize,
    pub(super) close_requested: bool,
    pub(super) span: tracing::Span,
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
    /// Starts opening the database described by `opt`.
    ///
    /// The first outputs ask for the I/O of recovery. [`Output::Ready`] reports how the open ended.
    /// Requests submitted before then wait.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `opt` is invalid, for example if its compressor is not in
    /// its compressor list.
    pub fn open(opt: Options, now: Time) -> Result<Engine> {
        let opt = Arc::new(opt.tagged().sanitized()?);
        let span = crate::options::database_span(&opt);
        let mem = MemTable::new(opt.cmp.clone());
        let gate = IoGate::new(crate::engine::needs::table_slots(&opt), opt.inline_reads);
        let mut engine = Engine {
            table_opt: opt.internal_table_options(),
            opt,
            state: State::Opening(Box::new(Open::new(mem, now))),
            ox: Outbox::new(now, gate),
            backlog: OpQueue::default(),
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
    ///
    /// A panic in user code, such as a [`Comparator`](crate::Comparator), unwinds into the caller
    /// and leaves the engine unusable. See [`handle_caught`](Engine::handle_caught).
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

    /// Like [`handle`](Engine::handle), and a panic fails the engine with
    /// [`ErrorKind::Internal`] instead of unwinding into the caller.
    ///
    /// The engine then releases the lock and is [`Status::Failed`]. Requests it was working on get
    /// no answer, so once it has no more outputs and I/O the host fails those left in
    /// [`Ops::unanswered`](crate::engine::Ops::unanswered).
    pub fn handle_caught(&mut self, now: Time, input: Input) {
        let opening = matches!(self.state, State::Opening(_));
        let live = opening || matches!(self.state, State::Ready(_));
        let handled = catch_unwind(AssertUnwindSafe(|| self.handle(now, input)));
        if handled.is_err() && live {
            self.fail_panicked(opening);
        }
    }

    fn fail_panicked(&mut self, opening: bool) {
        let e = Error::new(ErrorKind::Internal, "the engine panicked");
        if let State::Ready(core) = &mut self.state {
            core.abandon_flush_job(&mut self.ox);
            core.background.abandon_compaction_job(&mut self.ox);
        }
        let announced = self.ox.out.iter().any(|o| matches!(o, Output::Ready(_)));
        if opening && !announced {
            self.ox.out.push_back(Output::Ready(Err(e.clone())));
        }
        self.state = State::Failed(e);
        self.ox.drop_conts();
        self.ox.close_open_handles();
        self.ox.issue(Waiting::Ignore, IoRequest::Unlock);
        self.fail_stranded_backlog();
        self.ox.release_io();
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
                self.ox.respond(op, Err(e.clone()));
            }
            (Input::Request(op, _), State::Closed) => {
                self.ox.respond(op, Err(closed_status()));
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
        self.ox.drop_conts();
        let response = match (result, flush_error) {
            (Err(e), _) | (Ok(_), Some(e)) => Err(e),
            (Ok(_), None) => Ok(Response::Closed),
        };
        self.ox.respond(op, response);
    }

    /// When the engine wants to be sent [`Input::Tick`], if at all.
    ///
    /// A host sleeps until this instant after every poll. Early or stale ticks are ignored.
    #[must_use]
    pub fn deadline(&self) -> Option<Time> {
        match &self.state {
            State::Opening(open) => open.lock_retry_at(),
            State::Ready(core) => core.write.delay_until,
            State::Failed(_) | State::Closed => None,
        }
    }

    /// The memtable pins held by iterators, and the retired memtables they keep readable.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn memtable_pins(&self) -> (usize, usize) {
        match &self.state {
            State::Ready(core) => core.memtables.retained(),
            _ => (0, 0),
        }
    }

    /// Whether any snapshot is still held.
    #[cfg(test)]
    pub(crate) fn has_snapshots(&mut self) -> bool {
        match &mut self.state {
            State::Ready(core) => !core.snapshots.is_empty(),
            _ => false,
        }
    }

    /// The write buffers reused so far and the number waiting in the pool.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn pooled_buffers(&self) -> (u64, usize) {
        match &self.state {
            State::Ready(core) => (core.write.buffers.reused(), core.write.buffers.pooled()),
            _ => (0, 0),
        }
    }

    /// The number of table files in the current version.
    #[cfg(test)]
    pub(crate) fn level_file_count(&self) -> usize {
        match &self.state {
            State::Ready(core) => core.versions.current().files.iter().map(Vec::len).sum(),
            _ => 0,
        }
    }

    /// The number of table files at each level of the current version.
    #[cfg(test)]
    pub(crate) fn level_file_counts(&self) -> Vec<usize> {
        match &self.state {
            State::Ready(core) => core.versions.current().files.iter().map(Vec::len).collect(),
            _ => Vec::new(),
        }
    }

    /// The bytes compactions have read and written, summed over all levels.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn compaction_totals(&self) -> (usize, usize) {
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
    pub(crate) fn version_files(&self) -> BTreeSet<FileNum> {
        match &self.state {
            State::Ready(core) => core
                .versions
                .current()
                .files
                .iter()
                .flat_map(|level| level.iter().map(|f| f.num))
                .collect(),
            _ => BTreeSet::new(),
        }
    }

    /// Where the engine is in its life. See [`Status`].
    #[must_use]
    pub fn status(&self) -> Status<'_> {
        match &self.state {
            State::Opening(_) => Status::Opening,
            State::Ready(core) => core.failed.as_ref().map_or(Status::Ready, Status::Degraded),
            State::Failed(e) => Status::Failed(e),
            State::Closed => Status::Closed,
        }
    }

    /// Whether the engine holds or is taking the database lock and no [`Request::Close`] was
    /// submitted. A host shutting down must submit one.
    #[must_use]
    pub fn needs_close(&self) -> bool {
        !self.close_requested && matches!(self.state, State::Opening(_) | State::Ready(_))
    }
}
