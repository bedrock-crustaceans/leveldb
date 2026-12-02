use crate::exec::Executor;
use crate::files::Files;
use leveldb::engine::{
    Engine, Input, Job, JobReport, JobStep, OpId, Ops, Output, Request, Response, Routed, WorkId,
};
use leveldb::{Error, ErrorKind, Options, Result};

use rustc_hash::FxHashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc as std_mpsc};
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant as TokioInstant, sleep_until};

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

pub(crate) fn closed() -> Error {
    Error::new(ErrorKind::Closed, "the database is closed")
}

const JOB_REPORTS_IN_FLIGHT: usize = 8;
const COMMANDS_PER_TURN: usize = 1024;

struct RunningJob {
    stop: Arc<AtomicBool>,
    resume: std_mpsc::Sender<Job>,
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
}

pub(crate) fn spawn<F: Files>(
    files: F,
    options: Options,
    commands: mpsc::UnboundedReceiver<Command>,
    opened: oneshot::Sender<Result<()>>,
) -> Result<()> {
    let task = Task::new(files, options, commands, opened)?;
    drop(tokio::spawn(task.run()));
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
    ) -> Result<Task<F>> {
        let engine = Engine::open(options, Instant::now())?;
        let (report_sender, reports) = mpsc::channel(JOB_REPORTS_IN_FLIGHT);
        Ok(Task {
            engine,
            exec: Executor::new(files),
            commands,
            reports,
            report_sender,
            ops: Ops::new(),
            cancellable: FxHashMap::default(),
            opened: Some(opened),
            jobs: FxHashMap::default(),
            disconnected: false,
        })
    }

    async fn run(mut self) {
        loop {
            self.pump();
            if self.finished() {
                break;
            }
            let deadline = self.engine.deadline();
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
                () = wait_until(deadline) => self.handle(Input::Tick),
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
        self.engine.handle(Instant::now(), input);
    }

    fn pump(&mut self) {
        while let Some(output) = self.engine.poll() {
            match output {
                Output::Io(id, request) => self.exec.submit(id, request),
                Output::Work(id, job) => self.spawn_job(id, job),
                Output::Abandon(id) => self.abandon_job(id),
                Output::Ready(result) => self.ready(result),
                Output::Done(op, result) => self.route(op, result),
            }
        }
    }

    fn ready(&mut self, result: Result<()>) {
        if let Some(opened) = self.opened.take() {
            let _ = opened.send(result);
        }
    }

    fn route(&mut self, op: OpId, result: Result<Response>) {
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

    fn submit_tagged(&mut self, request: Request, reply: Option<Reply>, cancel: Option<Tag>) {
        let op = match reply {
            Some(reply) => self.ops.track(&request, Waiter { reply, cancel }),
            None => self.ops.untracked(),
        };
        if let Some(tag) = cancel {
            self.cancellable.insert(tag, op);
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
            return;
        };
        if let (_, Some(cancel)) = self.ops.abandon(op) {
            self.submit(cancel, None);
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
        let job = match self.jobs.get(&id) {
            Some(running) => match running.resume.send(job) {
                Ok(()) => return,
                Err(std_mpsc::SendError(job)) => job,
            },
            None => job,
        };
        let reports = self.report_sender.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let (resume, resumed) = std_mpsc::channel();
        self.jobs.insert(
            id,
            RunningJob {
                stop: stop.clone(),
                resume,
            },
        );
        drop(tokio::task::spawn_blocking(move || {
            run_job(id, job, &stop, &reports, &resumed);
        }));
    }
}

fn run_job(
    id: WorkId,
    mut job: Job,
    stop: &AtomicBool,
    reports: &mpsc::Sender<JobEvent>,
    resumed: &std_mpsc::Receiver<Job>,
) {
    loop {
        if stop.load(Ordering::Acquire) {
            return;
        }
        let report = match job.step() {
            JobStep::More => continue,
            JobStep::Wait => {
                let report = JobReport::Wait(job);
                if reports.blocking_send(JobEvent { id, report }).is_err() {
                    return;
                }
                match resumed.recv() {
                    Ok(next) => {
                        job = next;
                        continue;
                    }
                    Err(_) => return,
                }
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

async fn wait_until(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(TokioInstant::from_std(at)).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mem::MemFiles;
    use leveldb::ReadOptions;
    use tokio::sync::oneshot::error::TryRecvError;

    fn task() -> Task<MemFiles> {
        let (_, received) = mpsc::unbounded_channel();
        let (opened, _) = oneshot::channel();
        let options = Options::default().create_if_missing(true);
        Task::new(MemFiles::new(), options, received, opened).unwrap()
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
