use crate::exec::Executor;
use crate::files::Files;
use leveldb::engine::{
    Engine, Input, Job, JobReport, JobStep, OpId, Ops, Output, Request, Response, Routed, Status,
    Time, WorkId, WriteGate,
};
use leveldb::{Error, ErrorKind, Options, Result};

use crate::pool::IoPool;
use leveldb_files::Clock;
use rustc_hash::FxHashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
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

struct RunningJob {
    stop: Arc<AtomicBool>,
}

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
    ids: Arc<AtomicU64>,
    opened: Option<oneshot::Sender<Result<()>>>,
    jobs: FxHashMap<WorkId, RunningJob>,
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
    ids: Arc<AtomicU64>,
) -> Result<()> {
    let runtime = Handle::try_current().map_err(|_| {
        Error::new(
            ErrorKind::InvalidArgument,
            "a database must be opened within a tokio runtime",
        )
    })?;
    let task = Task::new(files, options, commands, opened, pool, ids)?;
    drop(runtime.spawn(task.run()));
    Ok(())
}

impl<F: Files> Drop for Task<F> {
    fn drop(&mut self) {
        for running in self.jobs.values() {
            running.stop.store(true, Ordering::Release);
        }
    }
}

impl<F: Files> Task<F> {
    fn new(
        files: F,
        options: Options,
        commands: mpsc::UnboundedReceiver<Command>,
        opened: oneshot::Sender<Result<()>>,
        pool: Arc<IoPool>,
        ids: Arc<AtomicU64>,
    ) -> Result<Task<F>> {
        let gate = WriteGate::new(options.max_queued_write_bytes_limit());
        let engine = Engine::open(options, Time::ZERO)?;
        let (report_sender, reports) = mpsc::channel(JOB_REPORTS_IN_FLIGHT);
        Ok(Task {
            engine,
            exec: Executor::new(files, pool),
            commands,
            reports,
            report_sender,
            ops: Ops::new(),
            ids,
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

    fn handle(&mut self, input: Input) {
        self.engine.handle(self.clock.now(), input);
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
            let _ = opened.send(result);
        }
    }

    fn route(&mut self, op: OpId, result: Result<Response>) {
        self.gate.complete(op);
        self.admit_held();
        let release = match self.ops.route(op, result) {
            Routed::Deliver(waiter, result) => match waiter.send(result) {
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

    fn next_op(&self) -> OpId {
        OpId(self.ids.fetch_add(1, Ordering::Relaxed))
    }

    fn submit(&mut self, request: Request) {
        let op = self.next_op();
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
            let cancel_op = self.next_op();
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
        if let Some(running) = self.jobs.remove(&id) {
            running.stop.store(true, Ordering::Release);
        }
    }

    fn spawn_job(&mut self, id: WorkId, job: Job) {
        let stop = self
            .jobs
            .entry(id)
            .or_insert_with(|| RunningJob {
                stop: Arc::new(AtomicBool::new(false)),
            })
            .stop
            .clone();
        let reports = self.report_sender.clone();
        drop(tokio::task::spawn_blocking(move || {
            run_job(id, job, &stop, &reports);
        }));
    }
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
mod tests {
    use super::*;
    use crate::files::MemFiles;
    use leveldb::ReadOptions;
    use tokio::sync::oneshot::error::TryRecvError;

    fn task() -> Task<MemFiles> {
        let (_, received) = mpsc::unbounded_channel();
        let (opened, _) = oneshot::channel();
        let options = Options::default().create_if_missing(true);
        let pool = Arc::new(IoPool::new(1).unwrap());
        Task::new(
            MemFiles::new(),
            options,
            received,
            opened,
            pool,
            Arc::new(AtomicU64::new(0)),
        )
        .unwrap()
    }

    fn read(task: &mut Task<MemFiles>, op: u64) -> oneshot::Receiver<Result<Response>> {
        let (reply, answer) = oneshot::channel();
        task.accept(Command::Submit {
            op: OpId(op),
            request: Request::get(b"k", None, ReadOptions::default()),
            reply: Some(reply),
        });
        answer
    }

    #[test]
    fn a_cancel_command_abandons_only_the_read_it_names() {
        let mut task = task();
        let mut first = read(&mut task, 1000);
        let mut second = read(&mut task, 1001);
        task.accept(Command::Cancel(OpId(1000)));
        assert_eq!(first.try_recv().unwrap_err(), TryRecvError::Closed);
        assert_eq!(second.try_recv().unwrap_err(), TryRecvError::Empty);
        task.accept(Command::Cancel(OpId(1000)));
        assert_eq!(second.try_recv().unwrap_err(), TryRecvError::Empty);
    }

    #[test]
    fn an_answered_read_is_delivered_under_its_caller_assigned_id() {
        let mut task = task();
        let mut answer = read(&mut task, 1007);
        task.route(OpId(1007), Ok(Response::Value(None)));
        assert!(matches!(answer.try_recv(), Ok(Ok(Response::Value(None)))));
        task.accept(Command::Cancel(OpId(1007)));
        assert!(task.ops.is_empty());
    }

    #[test]
    fn ids_the_task_picks_do_not_collide_with_the_handles() {
        let task = task();
        let first = task.next_op();
        let second = task.next_op();
        assert_ne!(first, second);
    }
}
