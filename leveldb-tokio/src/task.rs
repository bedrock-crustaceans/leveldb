use crate::exec::Executor;
use crate::files::Files;
use crate::inner::Shared;
use leveldb::engine::{
    Engine, Input, Job, JobReport, JobStep, OpId, Ops, Output, Request, Response, Routed, Status,
    Time, WorkId, WriteGate,
};
use leveldb::{Error, ErrorKind, Options, Result};

use crate::pool::IoPool;
use leveldb_files::Clock;
use rustc_hash::FxHashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio::task::unconstrained;
use tokio::time::{Instant as TokioInstant, sleep_until};

pub(crate) type Reply = oneshot::Sender<Result<Response>>;

pub(crate) enum Command {
    Submit {
        op: OpId,
        request: Request,
        reply: Option<Reply>,
    },
    Fire(Request),
    Cancel(OpId),
}

pub(crate) fn closed() -> Error {
    Error::new(ErrorKind::Closed, "the database is closed")
}

const JOB_REPORTS_IN_FLIGHT: usize = 8;
const COMMANDS_PER_TURN: usize = 1024;

struct JobEvent {
    id: WorkId,
    report: JobReport,
}

struct Task<F: Files> {
    engine: Engine,
    exec: Executor<F>,
    commands: mpsc::UnboundedReceiver<Command>,
    reports: mpsc::Receiver<JobEvent>,
    report_sender: mpsc::Sender<JobEvent>,
    ops: Ops<Reply>,
    shared: Arc<Shared>,
    opened: Option<oneshot::Sender<Result<()>>>,
    jobs: FxHashMap<WorkId, Arc<AtomicBool>>,
    disconnected: bool,
    continuing: bool,
    clock: Clock,
    gate: WriteGate<Option<Reply>>,
}

pub(crate) fn spawn<F: Files>(
    files: F,
    options: Options,
    commands: mpsc::UnboundedReceiver<Command>,
    opened: oneshot::Sender<Result<()>>,
    pool: Arc<IoPool>,
    shared: Arc<Shared>,
) -> Result<()> {
    let runtime = Handle::try_current().map_err(|_| {
        Error::new(
            ErrorKind::InvalidArgument,
            "a database must be opened within a tokio runtime",
        )
    })?;
    let task = Task::new(files, options, commands, opened, pool, shared)?;
    drop(runtime.spawn(task.run()));
    Ok(())
}

impl<F: Files> Drop for Task<F> {
    fn drop(&mut self) {
        for stop in self.jobs.values() {
            stop.store(true, Ordering::Release);
        }
        self.refuse_commands();
        self.refuse_accepted();
    }
}

impl<F: Files> Task<F> {
    /// Answers every command left in the channel. A sender can have counted its command without
    /// having stored it yet, and dropping the receiver would leave that one behind for good.
    fn refuse_commands(&mut self) {
        self.commands.close();
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            let next = pin!(unconstrained(self.commands.recv()));
            match next.poll(&mut cx) {
                Poll::Ready(Some(Command::Submit {
                    reply: Some(reply), ..
                })) => {
                    let _ = answer(reply, Err(closed()));
                }
                Poll::Ready(Some(_)) => {}
                Poll::Ready(None) => return,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    /// Answers every request the task has taken on, one by one, so that a waker that panics harms no
    /// other caller.
    fn refuse_accepted(&mut self) {
        self.ready(Err(closed()));
        while let Some((_, _, reply)) = self.gate.take_held() {
            if let Some(reply) = reply {
                let _ = answer(reply, Err(closed()));
            }
        }
        for op in self.ops.unanswered() {
            if let Routed::Deliver(reply, result) = self.ops.route(op, Err(closed())) {
                let _ = answer(reply, result);
            }
        }
    }

    fn new(
        files: F,
        options: Options,
        commands: mpsc::UnboundedReceiver<Command>,
        opened: oneshot::Sender<Result<()>>,
        pool: Arc<IoPool>,
        shared: Arc<Shared>,
    ) -> Result<Task<F>> {
        let gate = WriteGate::new(&options);
        let engine = Engine::open(options, Time::ZERO)?;
        let (report_sender, reports) = mpsc::channel(JOB_REPORTS_IN_FLIGHT);
        Ok(Task {
            engine,
            exec: Executor::new(files, pool),
            commands,
            reports,
            report_sender,
            ops: Ops::new(),
            shared,
            opened: Some(opened),
            jobs: FxHashMap::default(),
            disconnected: false,
            continuing: false,
            clock: Clock::new(),
            gate,
        })
    }

    async fn run(mut self) {
        loop {
            self.pump();
            if self.finished() {
                self.fail_unanswered();
                break;
            }
            let deadline = self.engine.deadline();
            let clock = self.clock;
            tokio::select! {
                command = self.commands.recv(), if !self.disconnected => match command {
                    Some(command) => {
                        self.accept(command);
                        self.accept_queued();
                    }
                    None => self.disconnected = true,
                },
                Some((id, result)) = self.exec.next(), if !self.exec.is_idle() => {
                    self.handle(Input::Completed(id, result));
                }
                Some(event) = self.reports.recv() => {
                    if event.report.is_done() {
                        self.jobs.remove(&event.id);
                    }
                    self.handle(Input::Work(event.id, event.report));
                }
                () = wait_until(clock, deadline) => self.handle(Input::Tick),
                () = tokio::task::yield_now(), if self.continuing => {
                    self.continuing = false;
                    self.handle(Input::Continue);
                }
            }
            if self.disconnected && self.engine.needs_close() {
                self.submit(Request::Close { flush: false });
            }
        }
    }

    fn finished(&self) -> bool {
        matches!(self.engine.status(), Status::Failed(_) | Status::Closed) && self.exec.is_idle()
    }

    fn fail_unanswered(&mut self) {
        let error = self.engine.status().error().cloned().unwrap_or_else(closed);
        for op in self.ops.unanswered() {
            self.route(op, Err(error.clone()));
        }
        self.pump();
    }

    fn handle(&mut self, input: Input) {
        self.engine.handle_caught(self.clock.now(), input);
        self.shared.publish_error(self.engine.status().error());
    }

    fn pump(&mut self) {
        while let Some(output) = self.engine.poll() {
            match output {
                Output::Io(id, request, class) => self.exec.submit(id, request, class),
                Output::Work(id, job) => self.spawn_job(id, job),
                Output::Abandon(id) => self.abandon_job(id),
                Output::Ready(result) => self.ready(result),
                Output::Done(op, result) => self.route(op, result),
                Output::Continue => self.continuing = true,
            }
        }
    }

    fn ready(&mut self, result: Result<()>) {
        if let Some(opened) = self.opened.take() {
            let _ = answer(opened, result);
        }
    }

    fn route(&mut self, op: OpId, result: Result<Response>) {
        self.gate.complete(op);
        self.admit_held();
        let release = match self.ops.route(op, result) {
            Routed::Deliver(waiter, result) => match answer(waiter, result) {
                Err(Ok(response)) => response.release(),
                _ => None,
            },
            Routed::Release(request) => Some(request),
            Routed::Dropped => None,
        };
        if let Some(request) = release {
            self.submit(request);
        }
    }

    fn submit(&mut self, request: Request) {
        let op = self.shared.next_op();
        self.submit_as(op, request, None);
    }

    fn admit_held(&mut self) {
        while let Some((op, request, reply)) = self.gate.release() {
            self.start(op, request, reply);
        }
    }

    fn submit_as(&mut self, op: OpId, request: Request, reply: Option<Reply>) {
        if let Some((op, request, reply)) = self.gate.submit(op, request, reply) {
            self.start(op, request, reply);
        }
    }

    fn start(&mut self, op: OpId, request: Request, reply: Option<Reply>) {
        if let Some(reply) = reply {
            self.ops.track_as(op, &request, reply);
        }
        self.handle(Input::Request(op, request));
    }

    fn accept(&mut self, command: Command) {
        match command {
            Command::Submit { op, request, reply } => self.submit_as(op, request, reply),
            Command::Fire(request) => self.submit(request),
            Command::Cancel(op) => self.cancel(op),
        }
    }

    fn cancel(&mut self, op: OpId) {
        self.gate.cancel(op);
        if let (_, Some(cancel)) = self.ops.abandon(op) {
            let cancel_op = self.shared.next_op();
            self.start(cancel_op, cancel, None);
        }
    }

    fn accept_queued(&mut self) {
        for _ in 0..COMMANDS_PER_TURN {
            match self.commands.try_recv() {
                Ok(command) => self.accept(command),
                Err(mpsc::error::TryRecvError::Empty) => return,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    self.disconnected = true;
                    return;
                }
            }
        }
    }

    fn abandon_job(&mut self, id: WorkId) {
        if let Some(stop) = self.jobs.remove(&id) {
            stop.store(true, Ordering::Release);
        }
    }

    fn spawn_job(&mut self, id: WorkId, job: Job) {
        let stop = self
            .jobs
            .entry(id)
            .or_insert_with(|| Arc::new(AtomicBool::new(false)))
            .clone();
        let reports = self.report_sender.clone();
        drop(tokio::task::spawn_blocking(move || {
            run_job(id, job, &stop, &reports);
        }));
    }
}

/// Sends an answer. A waker of the caller that panics does not reach the database.
fn answer<T>(waiter: oneshot::Sender<T>, value: T) -> std::result::Result<(), T> {
    catch_unwind(AssertUnwindSafe(|| waiter.send(value))).unwrap_or(Ok(()))
}

fn run_job(id: WorkId, mut job: Job, stop: &AtomicBool, reports: &mpsc::Sender<JobEvent>) {
    while !stop.load(Ordering::Acquire) {
        let report = match job.step() {
            JobStep::More => continue,
            JobStep::Wait => {
                let _ = reports.blocking_send(JobEvent {
                    id,
                    report: JobReport::Wait(job),
                });
                return;
            }
            JobStep::Report(report) => report,
        };
        let done = report.is_done();
        if reports.blocking_send(JobEvent { id, report }).is_err() || done {
            return;
        }
    }
}

async fn wait_until(clock: Clock, at: Option<Time>) {
    let due = at.and_then(|at| clock.instant_of(at));
    match due {
        Some(due) => sleep_until(TokioInstant::from_std(due)).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests;
