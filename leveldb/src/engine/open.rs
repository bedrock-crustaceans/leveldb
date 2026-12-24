mod install;
mod recover;

use crate::engine::Time;
use crate::engine::close::closed_status;
use crate::engine::core::{Core, OpId, Output, Request, Response};
use crate::engine::io::{FileId, FileScript, IoDone, IoRequest, IoResult};
use crate::engine::machine::{Engine, State};
use crate::engine::memtable::MemTable;
use crate::engine::outbox::{Outbox, Waiting};
use crate::engine::work::{JobOutput, WorkId};
use crate::options::Options;
use crate::table::table_options::TableOptions;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::types::{FileNum, SequenceNumber};
use std::sync::Arc;

use self::install::Installing;
use self::recover::{LogRead, ManifestRead, Recovered, Resume};

use std::time::Duration;

pub(super) const LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(1);

pub(super) struct Open {
    shared: Shared,
    step: OpenStep,
}

struct Shared {
    locked: bool,
    lock_started: Time,
    lock_retry_at: Option<Time>,
    listing: Vec<FileId>,
    mem: MemTable,
    max_seq: SequenceNumber,
    closing: Option<OpId>,
}

enum OpenStep {
    Lock,
    List,
    ReadCurrent,
    OpenManifest(Box<ManifestRead>),
    ReadManifest(Box<ManifestRead>),
    CloseManifest(Recovered),
    OpenLog(Recovered, LogRead),
    ReadLog(Recovered, LogRead),
    CloseLog(Recovered, LogRead),
    Spilling {
        rec: Recovered,
        id: WorkId,
        resume: Resume,
    },
    WriteTable(Recovered, FileScript),
    CreateLog(Recovered, FileNum),
    OpenAppendLog(Recovered, FileNum),
    OpenAppendManifest(Recovered, FileNum),
    WriteManifest(Box<Installing>, FileScript),
    WriteCurrent(Box<Installing>, FileScript),
    Cleaning {
        core: Box<Core>,
        remaining: usize,
    },
    Ready(Box<Core>),
    Unlocking(Error),
}

struct Cx<'a> {
    opt: &'a Arc<Options>,
    table_opt: &'a Arc<TableOptions>,
    ox: &'a mut Outbox,
}

impl Cx<'_> {
    fn issue(&mut self, request: IoRequest) {
        self.ox.issue(Waiting::Open, request);
    }

    fn issue_next(&mut self, mut script: FileScript) -> Option<FileScript> {
        let request = script.next_request()?;
        self.issue(request);
        Some(script)
    }
}

impl Open {
    pub(super) fn new(mem: MemTable, now: Time) -> Open {
        Open {
            shared: Shared {
                locked: false,
                lock_started: now,
                lock_retry_at: None,
                listing: Vec::new(),
                mem,
                max_seq: SequenceNumber::ZERO,
                closing: None,
            },
            step: OpenStep::Lock,
        }
    }

    pub(super) fn lock_retry_at(&self) -> Option<Time> {
        self.shared.lock_retry_at
    }

    fn building(&self) -> Option<WorkId> {
        match &self.step {
            OpenStep::Spilling { id, .. } => Some(*id),
            _ => None,
        }
    }

    fn waits_without_io(&self) -> bool {
        self.shared.lock_retry_at.is_some() || self.building().is_some()
    }
}

impl OpenStep {
    fn missing_reason(&self) -> Option<&'static str> {
        match self {
            OpenStep::ReadCurrent => Some("CURRENT was listed but could not be found"),
            OpenStep::OpenManifest(_) => Some("CURRENT names a MANIFEST that does not exist"),
            OpenStep::OpenLog(..) => Some("a listed log could not be found"),
            _ => None,
        }
    }

    fn reuses_a_file(&self) -> bool {
        matches!(
            self,
            OpenStep::OpenAppendLog(..) | OpenStep::OpenAppendManifest(..)
        )
    }

    fn start_a_new_file(self, sh: &mut Shared, cx: &mut Cx<'_>) -> Result<OpenStep> {
        match self {
            OpenStep::OpenAppendLog(mut rec, _) => {
                rec.reuse_log = None;
                recover::next_log(rec, sh, cx)
            }
            OpenStep::OpenAppendManifest(mut rec, log) => {
                rec.manifest = recover::ManifestPlan::Fresh;
                install::begin_manifest(rec, log, sh, cx)
            }
            other => Ok(other),
        }
    }

    fn advance(self, sh: &mut Shared, cx: &mut Cx<'_>, done: IoDone) -> Result<OpenStep> {
        match self {
            OpenStep::Lock => {
                sh.locked = true;
                cx.issue(IoRequest::List);
                Ok(OpenStep::List)
            }
            OpenStep::List => recover::listed(sh, cx, done.into_listing()?),
            OpenStep::ReadCurrent => recover::read_current(cx, &done.into_data()?),
            OpenStep::OpenManifest(read) => Ok(recover::manifest_opened(read, cx)),
            OpenStep::ReadManifest(read) => {
                recover::manifest_chunk(read, sh, cx, &done.into_data()?)
            }
            OpenStep::CloseManifest(rec) => recover::next_log(rec, sh, cx),
            OpenStep::OpenLog(rec, log) => Ok(recover::log_opened(rec, log, cx)),
            OpenStep::ReadLog(rec, log) => recover::log_chunk(rec, log, sh, cx, &done.into_data()?),
            OpenStep::CloseLog(rec, log) => recover::log_closed(rec, log, sh, cx),
            OpenStep::WriteTable(rec, script) => recover::write_table(rec, script, sh, cx),
            OpenStep::CreateLog(rec, log) | OpenStep::OpenAppendLog(rec, log) => {
                install::open_manifest(rec, log, sh, cx)
            }
            OpenStep::OpenAppendManifest(rec, log) => install::begin_manifest(rec, log, sh, cx),
            OpenStep::WriteManifest(inst, script) => {
                Ok(install::write_manifest(inst, script, sh, cx))
            }
            OpenStep::WriteCurrent(inst, script) => {
                Ok(install::write_current(inst, script, sh, cx))
            }
            waiting @ (OpenStep::Spilling { .. }
            | OpenStep::Cleaning { .. }
            | OpenStep::Ready(_)
            | OpenStep::Unlocking(_)) => Ok(waiting),
        }
    }

    fn spilled(self, sh: &mut Shared, cx: &mut Cx<'_>, output: JobOutput) -> Result<OpenStep> {
        match self {
            OpenStep::Spilling { rec, resume, .. } => {
                recover::spill_done(rec, resume, sh, cx, output)
            }
            other => Ok(other),
        }
    }

    fn removed(self) -> OpenStep {
        match self {
            OpenStep::Cleaning { core, remaining } if remaining > 1 => OpenStep::Cleaning {
                core,
                remaining: remaining - 1,
            },
            OpenStep::Cleaning { core, .. } => OpenStep::Ready(core),
            other => other,
        }
    }
}

impl Engine {
    fn take_open(&mut self) -> Option<Box<Open>> {
        match std::mem::replace(&mut self.state, State::Closed) {
            State::Opening(open) => Some(open),
            other => {
                self.state = other;
                None
            }
        }
    }

    fn run(
        &mut self,
        mut slot: Box<Open>,
        step: impl FnOnce(OpenStep, &mut Shared, &mut Cx<'_>) -> Result<OpenStep>,
    ) {
        let Open {
            mut shared,
            step: current,
        } = *slot;
        let mut cx = Cx {
            opt: &self.opt,
            table_opt: &self.table_opt,
            ox: &mut self.ox,
        };
        match step(current, &mut shared, &mut cx) {
            Ok(OpenStep::Ready(core)) => self.become_ready(core),
            Ok(next) => {
                *slot = Open { shared, step: next };
                self.state = State::Opening(slot);
            }
            Err(e) => self.fail_open(shared, e),
        }
    }

    pub(super) fn request_while_opening(&mut self, op: OpId, request: Request) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        if open.shared.closing.is_some() {
            self.ox.respond(op, Err(closed_status()));
            return;
        }
        match request {
            Request::Close { .. } => {
                open.shared.closing = Some(op);
                if open.waits_without_io()
                    && let Some(open) = self.take_open()
                {
                    self.abort_open(open, true);
                }
            }
            other => self.queue_backlog(op, other),
        }
    }

    fn abort_open(&mut self, open: Box<Open>, abandon: bool) {
        let Some(op) = open.shared.closing else {
            self.state = State::Opening(open);
            return;
        };
        if let Some(id) = open.building().filter(|_| abandon) {
            self.ox.out.push_back(Output::Abandon(id));
        }
        self.ox.out.push_back(Output::Ready(Err(closed_status())));
        self.fail_backlog(&closed_status());
        if open.shared.locked {
            self.state = State::Failed(closed_status());
            self.ox.close_open_handles();
            self.ox.issue(Waiting::Close(op), IoRequest::Unlock);
        } else {
            self.state = State::Closed;
            self.ox.respond(op, Ok(Response::Closed));
        }
    }

    fn fail_open(&mut self, shared: Shared, e: Error) {
        if !shared.locked {
            self.open_failed(shared.closing, e);
            return;
        }
        self.ox.close_open_handles();
        self.ox.issue(Waiting::Open, IoRequest::Unlock);
        let step = OpenStep::Unlocking(e);
        self.state = State::Opening(Box::new(Open { shared, step }));
    }

    fn open_failed(&mut self, closing: Option<OpId>, e: Error) {
        self.ox.out.push_back(Output::Ready(Err(e.clone())));
        self.fail_backlog(&e);
        if let Some(op) = closing {
            self.ox.respond(op, Err(e.clone()));
        }
        self.state = State::Failed(e);
    }

    pub(super) fn retry_lock(&mut self) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        if open
            .shared
            .lock_retry_at
            .is_some_and(|at| self.ox.now().ends_wait(at, LOCK_RETRY_INTERVAL))
        {
            open.shared.lock_retry_at = None;
            open.shared.lock_started = open.shared.lock_started.min(self.ox.now());
            self.ox.issue(Waiting::Open, IoRequest::Lock);
        }
    }

    pub(super) fn open_progress(&mut self, result: IoResult) {
        let Some(mut open) = self.take_open() else {
            return;
        };
        if let OpenStep::Unlocking(e) = open.step {
            if let Err(unlock) = result {
                tracing::warn!("Could not release the lock after a failed open: {}", unlock);
            }
            self.open_failed(open.shared.closing, e);
            return;
        }
        if open.shared.closing.is_some() {
            open.shared.locked |= matches!(open.step, OpenStep::Lock) && result.is_ok();
            self.abort_open(open, true);
            return;
        }
        let done = match result {
            Ok(done) => done,
            Err(e)
                if matches!(open.step, OpenStep::Lock)
                    && e.kind() == ErrorKind::Locked
                    && self.ox.now().saturating_since(open.shared.lock_started)
                        < self.opt.lock_retry =>
            {
                open.shared.lock_retry_at = Some(self.ox.now().saturating_add(LOCK_RETRY_INTERVAL));
                self.state = State::Opening(open);
                return;
            }
            Err(e) if open.step.reuses_a_file() => {
                tracing::warn!("Could not reuse a file, so a new one is started: {}", e);
                self.run(open, OpenStep::start_a_new_file);
                return;
            }
            Err(e) => {
                let e = match open.step.missing_reason() {
                    Some(why) if e.kind() == ErrorKind::NotFound => {
                        Error::new(ErrorKind::Corruption, why)
                    }
                    _ => e,
                };
                self.fail_open(open.shared, e);
                return;
            }
        };
        self.run(open, |step, sh, cx| step.advance(sh, cx, done));
    }

    pub(super) fn open_work_done(&mut self, id: WorkId, output: JobOutput) {
        let State::Opening(open) = &self.state else {
            return;
        };
        if open.building() != Some(id) {
            tracing::warn!("Ignored a report for {id:?}, which is not the recovery job");
            return;
        }
        let Some(open) = self.take_open() else {
            return;
        };
        if open.shared.closing.is_some() {
            self.abort_open(open, false);
            return;
        }
        self.run(open, |step, sh, cx| step.spilled(sh, cx, output));
    }

    pub(super) fn cleanup_done(&mut self, result: &IoResult) {
        if let Err(e) = result {
            tracing::warn!("Could not remove an obsolete file while opening: {}", e);
        }
        let Some(open) = self.take_open() else {
            return;
        };
        if open.shared.closing.is_some() {
            self.abort_open(open, true);
            return;
        }
        self.run(open, |step, _, _| Ok(step.removed()));
    }

    fn become_ready(&mut self, mut core: Box<Core>) {
        let manifest_number = core.versions.manifest_number();
        let wal_number = core.write.wal_number;
        core.maybe_compact(&mut self.ox);
        tracing::info!(
            "Opened the database: manifest {}, log {}, last sequence {}",
            manifest_number,
            wal_number,
            core.versions.last_sequence().get()
        );
        self.ox.out.push_back(Output::Ready(Ok(())));
        self.state = State::Ready(core);
        self.serve_backlog();
    }
}
