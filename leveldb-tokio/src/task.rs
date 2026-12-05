use crate::exec::Executor;
use crate::files::Files;
use leveldb::engine::{
    Engine, Input, Job, JobReport, JobStep, OpId, Ops, Output, Request, Response, Routed, Time,
    WorkId,
};
use leveldb::{Error, ErrorKind, Options, Result};

use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant as TokioInstant, sleep_until};

static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);

pub(crate) type Reply = oneshot::Sender<Result<Response>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Tag(pub(crate) u64);

pub(crate) enum Command {
    Submit {
        request: Request,
        reply: Option<Reply>,
        cancel: Option<Tag>,
    },
    Cancel(Tag),
}

struct Waiter {
    reply: Reply,
    cancel: Option<Tag>,
}

struct Held {
    request: Request,
    reply: Option<Reply>,
    cancel: Option<Tag>,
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
    ops: Ops<Waiter>,
    cancellable: FxHashMap<Tag, OpId>,
    opened: Option<oneshot::Sender<Result<()>>>,
    jobs: FxHashMap<WorkId, RunningJob>,
    disconnected: bool,
    continuing: bool,
    epoch: Instant,
    max_write_bytes: usize,
    write_bytes: usize,
    write_ops: FxHashMap<OpId, usize>,
    held: VecDeque<Held>,
}

pub(crate) fn spawn<F: Files>(
    files: F,
    options: Options,
    commands: mpsc::UnboundedReceiver<Command>,
    opened: oneshot::Sender<Result<()>>,
    io_threads: usize,
) -> Result<()> {
    let runtime = Handle::try_current().map_err(|_| {
        Error::new(
            ErrorKind::InvalidArgument,
            "a database must be opened within a tokio runtime",
        )
    })?;
    let task = Task::new(files, options, commands, opened, io_threads)?;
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
        io_threads: usize,
    ) -> Result<Task<F>> {
        let tag = NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed);
        let max_write_bytes = options.max_queued_write_bytes_limit();
        let epoch = Instant::now();
        let engine = Engine::open(options.default_instance_tag(tag), Time::ZERO)?;
        let (report_sender, reports) = mpsc::channel(JOB_REPORTS_IN_FLIGHT);
        Ok(Task {
            engine,
            exec: Executor::new(files, io_threads)?,
            commands,
            reports,
            report_sender,
            ops: Ops::new(),
            cancellable: FxHashMap::default(),
            opened: Some(opened),
            jobs: FxHashMap::default(),
            disconnected: false,
            continuing: false,
            epoch,
            max_write_bytes,
            write_bytes: 0,
            write_ops: FxHashMap::default(),
            held: VecDeque::new(),
        })
    }

    async fn run(mut self) {
        loop {
            self.pump();
            if self.finished() {
                break;
            }
            let deadline = self.engine.deadline();
            let epoch = self.epoch;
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
                    if matches!(event.report, JobReport::Done(_)) {
                        self.jobs.remove(&event.id);
                    }
                    self.handle(Input::Work(event.id, event.report));
                }
                () = wait_until(epoch, deadline) => self.handle(Input::Tick),
                () = tokio::task::yield_now(), if self.continuing => {
                    self.continuing = false;
                    self.handle(Input::Continue);
                }
            }
            if self.disconnected && self.engine.needs_close() {
                self.submit(Request::Close { flush: false }, None);
            }
        }
    }

    fn finished(&self) -> bool {
        !self.engine.is_opening() && !self.engine.is_ready() && self.exec.is_idle()
    }

    fn handle(&mut self, input: Input) {
        self.engine
            .handle(Time::from_duration(self.epoch.elapsed()), input);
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
        if let Some(bytes) = self.write_ops.remove(&op) {
            self.write_bytes = self.write_bytes.saturating_sub(bytes);
            self.admit_held();
        }
        let release = match self.ops.route(op, result) {
            Routed::Deliver(waiter, result) => {
                if let Some(tag) = waiter.cancel {
                    self.cancellable.remove(&tag);
                }
                match waiter.reply.send(result) {
                    Err(Ok(response)) => response.release(),
                    _ => None,
                }
            }
            Routed::Release(request) => Some(request),
            Routed::Dropped => None,
        };
        if let Some(request) = release {
            self.submit(request, None);
        }
    }

    fn submit(&mut self, request: Request, reply: Option<Reply>) {
        self.submit_tagged(request, reply, None);
    }

    fn write_admissible(&self) -> bool {
        self.write_bytes <= self.max_write_bytes
    }

    fn admit_held(&mut self) {
        while let Some(front) = self.held.front() {
            if matches!(front.request, Request::Write { .. }) && !self.write_admissible() {
                return;
            }
            let Some(held) = self.held.pop_front() else {
                return;
            };
            self.start(held.request, held.reply, held.cancel);
        }
    }

    fn submit_tagged(&mut self, request: Request, reply: Option<Reply>, cancel: Option<Tag>) {
        let over_cap = matches!(request, Request::Write { .. }) && !self.write_admissible();
        if !self.held.is_empty() || over_cap {
            self.held.push_back(Held {
                request,
                reply,
                cancel,
            });
            return;
        }
        self.start(request, reply, cancel);
    }

    fn start(&mut self, request: Request, reply: Option<Reply>, cancel: Option<Tag>) {
        let write_bytes = match &request {
            Request::Write { batch, .. } => Some(batch.approximate_size()),
            _ => None,
        };
        let op = match reply {
            Some(reply) => self.ops.track(&request, Waiter { reply, cancel }),
            None => self.ops.untracked(),
        };
        if let Some(tag) = cancel {
            self.cancellable.insert(tag, op);
        }
        if let Some(bytes) = write_bytes {
            self.write_bytes = self.write_bytes.saturating_add(bytes);
            self.write_ops.insert(op, bytes);
        }
        self.handle(Input::Request(op, request));
    }

    fn accept(&mut self, command: Command) {
        match command {
            Command::Submit {
                request,
                reply,
                cancel,
            } => self.submit_tagged(request, reply, cancel),
            Command::Cancel(tag) => self.cancel(tag),
        }
    }

    fn cancel(&mut self, tag: Tag) {
        let Some(op) = self.cancellable.remove(&tag) else {
            self.held.retain(|held| held.cancel != Some(tag));
            return;
        };
        if let (_, Some(cancel)) = self.ops.abandon(op) {
            self.start(cancel, None, None);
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
    loop {
        if stop.load(Ordering::Acquire) {
            return;
        }
        let report = match job.step() {
            JobStep::More => continue,
            JobStep::Wait => {
                let report = JobReport::Wait(job);
                let _ = reports.blocking_send(JobEvent { id, report });
                return;
            }
            JobStep::ReadAhead(ahead) => JobReport::ReadAhead(ahead),
            JobStep::Output(table) => JobReport::Output(table),
            JobStep::Done(output) => JobReport::Done(output),
        };
        let done = matches!(report, JobReport::Done(_));
        if reports.blocking_send(JobEvent { id, report }).is_err() || done {
            return;
        }
    }
}

async fn wait_until(epoch: Instant, at: Option<Time>) {
    let due = at.and_then(|at| epoch.checked_add(Duration::from_nanos(at.as_nanos())));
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
        Task::new(MemFiles::new(), options, received, opened, 1).unwrap()
    }

    fn read(task: &mut Task<MemFiles>, tag: u64) -> oneshot::Receiver<Result<Response>> {
        let (reply, answer) = oneshot::channel();
        task.accept(Command::Submit {
            request: Request::get(b"k", None, ReadOptions::default()),
            reply: Some(reply),
            cancel: Some(Tag(tag)),
        });
        answer
    }

    #[test]
    fn test_a_cancel_command_abandons_only_the_read_it_names() {
        let mut task = task();
        let mut first = read(&mut task, 1);
        let mut second = read(&mut task, 2);
        assert_eq!(task.cancellable.len(), 2);
        task.accept(Command::Cancel(Tag(1)));
        assert_eq!(task.cancellable.len(), 1);
        assert_eq!(first.try_recv().unwrap_err(), TryRecvError::Closed);
        assert_eq!(second.try_recv().unwrap_err(), TryRecvError::Empty);
        task.accept(Command::Cancel(Tag(1)));
        assert_eq!(task.cancellable.len(), 1);
    }

    #[test]
    fn test_an_answered_read_forgets_its_cancel_tag() {
        let mut task = task();
        let mut answer = read(&mut task, 7);
        let op = task.cancellable[&Tag(7)];
        task.route(op, Ok(Response::Value(None)));
        assert!(task.cancellable.is_empty());
        assert!(matches!(answer.try_recv(), Ok(Ok(Response::Value(None)))));
        task.accept(Command::Cancel(Tag(7)));
        assert!(task.cancellable.is_empty());
    }
}
