use crate::engine::Time;
use crate::engine::close::closed_status;
use crate::engine::core::{
    Background, Cont, Core, Engine, FlushState, OpId, Outbox, Output, ParkedQueue, Request,
    Response, State, Waiting, WriteState,
};
use crate::engine::io::{
    BufferPool, FileId, FileScript, IO_CHUNK, IoDone, IoRequest, IoResult, Syncs,
};
use crate::engine::manifest::ManifestCommit;
use crate::engine::memtable::MemTable;
use crate::engine::memtables::Memtables;
use crate::engine::needs::Reads;
use crate::engine::snapshot::SnapshotList;
use crate::engine::work::{Job, JobOutput, WorkId};
use crate::engine::write_batch::WriteBatch;
use crate::log::{LogDecoder, LogWriter, Next};
use crate::options::{Durability, Options};
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::key_types::InternalKeyBuf;
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::edit::VersionEdit;
use crate::versions::filename::{ParsedName, parse_file_name};
use crate::versions::files::NewFile;
use crate::versions::level::{Level, PerLevel};
use crate::versions::{Recovery, Versions};

const MAX_BACKLOG: usize = 1 << 16;
const BACKLOG_SLICE: usize = 64;

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

pub(super) const LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(1);

#[derive(Clone, Copy)]
pub(super) enum OpenStep {
    Lock,
    List,
    ReadCurrent,
    OpenManifest,
    ReadManifest,
    CloseManifest,
    OpenLog(FileNum),
    ReadLog(FileNum),
    CloseLog(FileNum),
    OpenAppendLog,
    CreateLog,
    WriteTable,
    WriteManifest,
    WriteCurrent,
}

pub(super) struct Open {
    step: OpenStep,
    locked: bool,
    lock_started: Time,
    pub(super) lock_retry_at: Option<Time>,
    listing: Vec<FileId>,
    versions: Option<Versions>,
    mem: MemTable,
    logs: VecDeque<FileNum>,
    max_seq: SequenceNumber,
    log_number: Option<FileNum>,
    manifest_number: Option<FileNum>,
    manifest_bytes: Vec<u8>,
    manifest_writer: Option<LogWriter>,
    pending_edit: Option<crate::versions::Staged>,
    reuse_log: Option<(FileNum, usize)>,
    reuse_manifest: Option<usize>,
    recovered_pending: VecDeque<RecoveredTable>,
    recovered_files: Vec<NewFile>,
    writing: Option<FileScript>,
    replay: Option<Replay>,
    building: Option<(WorkId, Resume)>,
    cleaning: Option<Cleaning>,
    closing: Option<OpId>,
}

pub(super) struct Cleaning {
    core: Box<Core>,
    remaining: usize,
}

pub(super) enum Resume {
    Log {
        number: FileNum,
        replay: Box<Replay>,
        ended: bool,
    },
    NextLog,
}

pub(super) struct Replay {
    decoder: LogDecoder,
    offset: usize,
    recovery: Option<Recovery>,
    stashed: usize,
}

impl Replay {
    fn new(recovery: Option<Recovery>, stashed: usize) -> Replay {
        Replay {
            decoder: LogDecoder::new(true),
            offset: 0,
            recovery,
            stashed,
        }
    }

    fn feed(&mut self, chunk: &[u8]) -> bool {
        self.offset += chunk.len();
        self.decoder.feed(chunk);
        let ended = chunk.len() < IO_CHUNK;
        if ended {
            self.decoder.finish();
        }
        ended
    }

    fn next_read(&self, file: FileId) -> IoRequest {
        IoRequest::Read {
            file,
            offset: self.offset as u64,
            len: IO_CHUNK,
        }
    }
}

pub(super) type RecoveredTable = (InternalKeyBuf, InternalKeyBuf, crate::engine::io::Chunks);

impl Open {
    pub(super) fn new(mem: MemTable, now: Time) -> Open {
        Open {
            step: OpenStep::Lock,
            locked: false,
            lock_started: now,
            lock_retry_at: None,
            listing: Vec::new(),
            versions: None,
            mem,
            logs: VecDeque::new(),
            max_seq: SequenceNumber::ZERO,
            log_number: None,
            manifest_number: None,
            manifest_bytes: Vec::new(),
            manifest_writer: None,
            pending_edit: None,
            reuse_log: None,
            reuse_manifest: None,
            recovered_pending: VecDeque::new(),
            recovered_files: Vec::new(),
            writing: None,
            replay: None,
            building: None,
            cleaning: None,
            closing: None,
        }
    }
}

fn internal(what: &str) -> Error {
    Error::new(ErrorKind::Internal, what)
}

fn stage_open_edit(open: &mut Open, opt: &Options) -> Result<FileNum> {
    let versions = open
        .versions
        .as_mut()
        .ok_or_else(|| internal("the versions are not recovered"))?;
    let manifest = match (open.reuse_manifest, open.manifest_number) {
        (Some(_), Some(existing)) => {
            versions.set_manifest_number(existing);
            existing
        }
        _ => versions.reserve_manifest_number()?,
    };
    open.manifest_number = Some(manifest);
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.id());
    edit.set_log_num(open.log_number);
    edit.set_prev_log_num(None);
    for meta in &open.recovered_files {
        edit.add_file(Level::ZERO, meta.clone());
    }
    let staged = versions.stage(edit)?;
    let mut writer = if let Some(size) = open.reuse_manifest {
        LogWriter::new_with_off(size)
    } else {
        let mut writer = LogWriter::new();
        writer.add_record(&versions.snapshot_record());
        writer
    };
    writer.add_record(staged.record());
    open.manifest_bytes = writer.take_buffered();
    open.manifest_writer = Some(writer);
    open.pending_edit = Some(staged);
    Ok(manifest)
}

fn replay_manifest_records(replay: &mut Replay) -> Result<()> {
    let recovery = replay
        .recovery
        .as_mut()
        .ok_or_else(|| internal("a manifest replay is not recovering"))?;
    while let Next::Record(record) = replay.decoder.next_record() {
        recovery.feed(record)?;
    }
    Ok(())
}

fn recover_manifest(open: &mut Open, mut replay: Replay) -> Result<bool> {
    if let Some(dropped) = replay.decoder.take_dropped().into_iter().next() {
        return Err(dropped.reason.annotate("MANIFEST"));
    }
    let recovery = replay
        .recovery
        .take()
        .ok_or_else(|| internal("a manifest replay is not recovering"))?;
    let clean = replay.decoder.last_record_end() == replay.offset;
    let versions = recovery.finish()?;
    let listed: rustc_hash::FxHashSet<FileNum> = open
        .listing
        .iter()
        .filter_map(|file| match file {
            ParsedName::Table(n) => Some(*n),
            _ => None,
        })
        .collect();
    let missing = versions
        .current()
        .files
        .iter()
        .flat_map(|level| level.iter().map(|f| f.num))
        .filter(|n| !listed.contains(n))
        .count();
    if missing > 0 {
        return err(
            ErrorKind::Corruption,
            &format!("{missing} missing files in the MANIFEST"),
        );
    }
    let log_number = versions.log_number();
    let prev = versions.prev_log_number();
    let mut logs: Vec<FileNum> = open
        .listing
        .iter()
        .filter_map(|file| match file {
            ParsedName::Log(n) if Some(*n) >= log_number || Some(*n) == prev => Some(*n),
            _ => None,
        })
        .collect();
    logs.sort();
    open.logs = logs.into();
    open.versions = Some(versions);
    Ok(clean)
}

fn create_from_logs(open: &mut Open, opt: &Options) -> Result<()> {
    let mut versions = Versions::new(opt);
    let mut logs: Vec<FileNum> = open
        .listing
        .iter()
        .filter_map(|file| match file {
            ParsedName::Log(n) => Some(*n),
            _ => None,
        })
        .collect();
    logs.sort_unstable();
    for &number in &logs {
        versions.mark_file_number_used(number)?;
    }
    open.logs = logs.into();
    open.versions = Some(versions);
    Ok(())
}

fn spill_replayed(open: &mut Open, opt: &Options, ox: &mut Outbox, resume: Resume) {
    let mem = std::mem::replace(&mut open.mem, MemTable::new(opt.cmp.clone()));
    let id = WorkId(ox.next_work);
    ox.next_work += 1;
    open.building = Some((id, resume));
    ox.out
        .push_back(Output::Work(id, Job::flush(opt.clone(), Arc::new(mem))));
}

fn replay_log_records(open: &mut Open, opt: &Options, replay: &mut Replay) -> Result<bool> {
    let mut batch = WriteBatch::new();
    while let Next::Record(record) = replay.decoder.next_record() {
        if let Err(e) = batch.set_contents(record) {
            if opt.paranoid_checks {
                return Err(e.annotate("log record"));
            }
            continue;
        }
        let first = match batch.sequence() {
            Ok(first) => first,
            Err(e) => {
                if opt.paranoid_checks {
                    return Err(e.annotate("log record"));
                }
                continue;
            }
        };
        if let Err(e) = batch.insert_into_memtable(first, &mut open.mem)
            && opt.paranoid_checks
        {
            return Err(e.annotate("log record"));
        }
        let last = first
            .checked_add(u64::from(batch.count()).saturating_sub(1))
            .unwrap_or(SequenceNumber::MAX);
        open.max_seq = open.max_seq.max(last);
        batch.clear();
        if open.mem.approx_mem_usage() > opt.write_buffer_size {
            return Ok(true);
        }
    }
    Ok(false)
}

impl Engine {
    pub(super) fn request_while_opening(&mut self, op: OpId, request: Request) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        if open.closing.is_some() {
            self.ox.respond(op, Err(closed_status()));
            return;
        }
        match request {
            Request::Close { .. } => {
                open.closing = Some(op);
                if open.lock_retry_at.is_some() || open.building.is_some() {
                    self.abort_open();
                }
            }
            other => self.queue_backlog(op, other),
        }
    }

    pub(super) fn queue_backlog(&mut self, op: OpId, request: Request) {
        if let Request::Cancel(target) = request {
            self.cancel_backlogged(target);
            match &mut self.state {
                State::Ready(core) => core.serve(&mut self.ox, op, Request::Cancel(target)),
                _ => self.ox.respond(op, Ok(Response::Cancelled)),
            }
            return;
        }
        let control = matches!(
            request,
            Request::Close { .. } | Request::CloseIterator(_) | Request::ReleaseSnapshot(_)
        );
        if !control && self.backlog.len() >= MAX_BACKLOG {
            let busy = Error::new(ErrorKind::Busy, "too many requests are queued");
            self.ox.respond(op, Err(busy));
            return;
        }
        if let Request::Write { batch, .. } = &request {
            if self.backlog_bytes > self.opt.max_queued_write_bytes {
                let busy = Error::new(ErrorKind::Busy, "too many writes are queued");
                self.ox.respond(op, Err(busy));
                return;
            }
            self.backlog_bytes += batch.approximate_size();
        }
        self.backlog.push_back((op, request));
    }

    fn cancel_backlogged(&mut self, target: OpId) {
        let Some(at) = self
            .backlog
            .iter()
            .position(|(op, request)| *op == target && request.is_cancellable())
        else {
            return;
        };
        if self.backlog.remove(at).is_some() {
            let cancelled = Error::new(ErrorKind::Cancelled, "the operation was cancelled");
            self.ox.respond(target, Err(cancelled));
        }
    }

    pub(super) fn fail_stranded_backlog(&mut self) {
        if self.backlog.is_empty() {
            return;
        }
        let e = match &self.state {
            State::Failed(e) => e.clone(),
            State::Closed => closed_status(),
            State::Opening(_) | State::Ready(_) => return,
        };
        self.fail_backlog(&e);
    }

    pub(super) fn serve_backlog(&mut self) {
        let State::Ready(core) = &mut self.state else {
            return;
        };
        for _ in 0..BACKLOG_SLICE {
            let Some((op, request)) = self.backlog.pop_front() else {
                return;
            };
            if let Request::Write { batch, .. } = &request {
                self.backlog_bytes = self.backlog_bytes.saturating_sub(batch.approximate_size());
            }
            core.serve(&mut self.ox, op, request);
        }
        if !self.backlog.is_empty() {
            self.ox.defer(Cont::Backlog);
        }
    }

    pub(super) fn abort_open(&mut self) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        let Some(op) = open.closing else {
            return;
        };
        let locked = open.locked;
        if let Some((id, _)) = open.building.take() {
            self.ox.out.push_back(Output::Abandon(id));
        }
        self.ox.out.push_back(Output::Ready(Err(closed_status())));
        self.fail_backlog(&closed_status());
        if locked {
            self.state = State::Failed(closed_status());
            self.ox.close_open_handles();
            self.ox.issue(Waiting::Close(op), IoRequest::Unlock);
        } else {
            self.state = State::Closed;
            self.ox.respond(op, Ok(Response::Closed));
        }
    }

    pub(super) fn fail_backlog(&mut self, e: &Error) {
        self.backlog_bytes = 0;
        for (op, _) in std::mem::take(&mut self.backlog) {
            self.ox.out.push_back(Output::Done(op, Err(e.clone())));
        }
    }

    pub(super) fn retry_lock(&mut self) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        if open.lock_retry_at.is_some_and(|at| self.ox.now() >= at) {
            open.lock_retry_at = None;
            self.ox.issue(Waiting::Open, IoRequest::Lock);
        }
    }

    pub(super) fn fail_open(&mut self, e: &Error) {
        let locked = matches!(&self.state, State::Opening(open) if open.locked);
        if let State::Opening(open) = &mut self.state
            && let Some((id, _)) = open.building.take()
        {
            self.ox.out.push_back(Output::Abandon(id));
        }
        self.state = State::Failed(e.clone());
        if locked {
            self.ox.close_open_handles();
            self.ox.issue(Waiting::Ignore, IoRequest::Unlock);
        }
        self.ox.out.push_back(Output::Ready(Err(e.clone())));
        self.fail_backlog(e);
    }

    pub(super) fn open_progress(&mut self, result: IoResult) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        if open.closing.is_some() {
            open.locked |= matches!(open.step, OpenStep::Lock) && result.is_ok();
            self.abort_open();
            return;
        }
        let done = match result {
            Ok(done) => done,
            Err(e)
                if matches!(open.step, OpenStep::Lock)
                    && e.kind() == ErrorKind::Locked
                    && self.ox.now().saturating_since(open.lock_started) < self.opt.lock_retry =>
            {
                open.lock_retry_at = Some(self.ox.now().saturating_add(LOCK_RETRY_INTERVAL));
                return;
            }
            Err(e) => {
                let missing = match open.step {
                    _ if e.kind() != ErrorKind::NotFound => None,
                    OpenStep::ReadCurrent => Some("CURRENT was listed but could not be found"),
                    OpenStep::OpenManifest => Some("CURRENT names a MANIFEST that does not exist"),
                    OpenStep::OpenLog(_) => Some("a listed log could not be found"),
                    _ => None,
                };
                let e = match missing {
                    Some(why) => Error::new(ErrorKind::Corruption, why),
                    None => e,
                };
                self.fail_open(&e);
                return;
            }
        };
        if let Err(e) = self.open_step(done) {
            self.fail_open(&e);
        }
    }

    pub(super) fn begin_open_write(&mut self, step: OpenStep, script: FileScript) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        open.writing = Some(script);
        open.step = step;
        self.open_step(IoDone::Done)
    }

    pub(super) fn issue_open_write(&mut self) -> bool {
        let State::Opening(open) = &mut self.state else {
            return true;
        };
        let request = open.writing.as_mut().and_then(FileScript::next_request);
        if let Some(request) = request {
            self.ox.issue(Waiting::Open, request);
            return true;
        }
        open.writing = None;
        false
    }

    pub(super) fn manifest_written(&mut self) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        if open.reuse_manifest.is_some() {
            self.finish_open();
            return Ok(());
        }
        let Some(manifest) = open.manifest_number else {
            return err(ErrorKind::Internal, "a manifest number is not reserved");
        };
        let durable = self.opt.durability == Durability::Full;
        self.begin_open_write(
            OpenStep::WriteCurrent,
            FileScript::current(manifest, durable),
        )
    }

    pub(super) fn opened(&mut self) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        match open.step {
            OpenStep::OpenManifest => {
                let (Some(number), Some(replay)) = (open.manifest_number, open.replay.as_ref())
                else {
                    self.fail_open(&internal("a manifest replay is not running"));
                    return;
                };
                let request = replay.next_read(ParsedName::Descriptor(number));
                open.step = OpenStep::ReadManifest;
                self.ox.issue(Waiting::Open, request);
            }
            OpenStep::OpenLog(number) => {
                let Some(replay) = open.replay.as_ref() else {
                    self.fail_open(&internal("a log replay is not running"));
                    return;
                };
                let request = replay.next_read(ParsedName::Log(number));
                open.step = OpenStep::ReadLog(number);
                self.ox.issue(Waiting::Open, request);
            }
            _ => {}
        }
    }

    pub(super) fn open_step(&mut self, done: IoDone) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        match open.step {
            OpenStep::Lock => {
                open.locked = true;
                open.step = OpenStep::List;
                self.ox.issue(Waiting::Open, IoRequest::List);
            }
            OpenStep::List => {
                let IoDone::Listing(listing) = done else {
                    return err(ErrorKind::Corruption, "the driver did not return a listing");
                };
                let has_current = listing.contains(&ParsedName::Current);
                open.listing = listing;
                if has_current {
                    if self.opt.error_if_exists {
                        return err(ErrorKind::AlreadyExists, "database already exists");
                    }
                    open.step = OpenStep::ReadCurrent;
                    self.ox
                        .issue(Waiting::Open, IoRequest::ReadAll(ParsedName::Current));
                } else if self.opt.create_if_missing {
                    create_from_logs(open, &self.opt)?;
                    return self.next_log();
                } else {
                    return err(
                        ErrorKind::InvalidArgument,
                        "database does not exist and create_if_missing is false",
                    );
                }
            }
            OpenStep::ReadCurrent => {
                let IoDone::Data(data) = done else {
                    return err(ErrorKind::Corruption, "the driver did not return data");
                };
                let text = String::from_utf8_lossy(&data);
                let Some(name) = text.strip_suffix('\n') else {
                    return err(
                        ErrorKind::Corruption,
                        "CURRENT file does not end with newline",
                    );
                };
                let Ok(ParsedName::Descriptor(number)) = parse_file_name(name) else {
                    return err(ErrorKind::Corruption, "CURRENT does not name a MANIFEST");
                };
                open.manifest_number = Some(number);
                open.step = OpenStep::OpenManifest;
                open.replay = Some(Replay::new(Some(Recovery::new(&self.opt)), 0));
                self.ox.issue(
                    Waiting::Open,
                    IoRequest::Open(ParsedName::Descriptor(number)),
                );
            }
            OpenStep::OpenManifest | OpenStep::OpenLog(_) => {
                self.opened();
            }
            OpenStep::CloseManifest => return self.next_log(),
            OpenStep::CloseLog(number) => return self.finish_log(number),
            OpenStep::ReadManifest => {
                let IoDone::Data(chunk) = done else {
                    return err(ErrorKind::Corruption, "the driver did not return data");
                };
                return self.replay_manifest_chunk(&chunk);
            }
            OpenStep::ReadLog(number) => {
                let IoDone::Data(chunk) = done else {
                    return err(ErrorKind::Corruption, "the driver did not return data");
                };
                return self.replay_log_chunk(number, &chunk);
            }
            OpenStep::CreateLog | OpenStep::OpenAppendLog => return self.begin_manifest(),
            OpenStep::WriteTable => {
                if !self.issue_open_write() {
                    return self.next_log();
                }
            }
            OpenStep::WriteManifest => {
                if !self.issue_open_write() {
                    return self.manifest_written();
                }
            }
            OpenStep::WriteCurrent => {
                if !self.issue_open_write() {
                    self.finish_open();
                }
            }
        }
        Ok(())
    }

    pub(super) fn replay_manifest_chunk(&mut self, chunk: &[u8]) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        let Some(mut replay) = open.replay.take() else {
            return err(ErrorKind::Internal, "a manifest replay is not running");
        };
        let ended = replay.feed(chunk);
        replay_manifest_records(&mut replay)?;
        if !ended {
            let Some(number) = open.manifest_number else {
                return err(ErrorKind::Internal, "the manifest is not named");
            };
            let request = replay.next_read(ParsedName::Descriptor(number));
            open.replay = Some(replay);
            self.ox.issue(Waiting::Open, request);
            return Ok(());
        }
        let size = replay.offset;
        let clean = recover_manifest(open, replay)?;
        if self.opt.reuse_manifest && clean && size < self.opt.max_file_size {
            open.reuse_manifest = Some(size);
        }
        let Some(number) = open.manifest_number else {
            return err(ErrorKind::Internal, "the manifest is not named");
        };
        open.step = OpenStep::CloseManifest;
        self.ox.issue(
            Waiting::Open,
            IoRequest::Close(ParsedName::Descriptor(number)),
        );
        Ok(())
    }

    pub(super) fn open_work_done(&mut self, id: WorkId, output: JobOutput) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        if open.building.as_ref().is_none_or(|(work, _)| *work != id) {
            tracing::warn!("Ignored a report for {id:?}, which is not the recovery job");
            return;
        }
        if open.closing.is_some() {
            open.building = None;
            self.abort_open();
            return;
        }
        let Some((_, resume)) = open.building.take() else {
            return;
        };
        let table = match output.into_flush() {
            Ok(table) => table,
            Err(e) => {
                self.fail_open(&e);
                return;
            }
        };
        if let Some(table) = table {
            open.recovered_pending
                .push_back((table.smallest, table.largest, table.bytes));
        }
        let result = match resume {
            Resume::Log {
                number,
                replay,
                ended,
            } => self.resume_log(number, *replay, ended),
            Resume::NextLog => self.next_log(),
        };
        if let Err(e) = result {
            self.fail_open(&e);
        }
    }

    pub(super) fn replay_log_chunk(&mut self, number: FileNum, chunk: &[u8]) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        let Some(mut replay) = open.replay.take() else {
            return err(ErrorKind::Internal, "a log replay is not running");
        };
        let ended = replay.feed(chunk);
        self.resume_log(number, replay, ended)
    }

    pub(super) fn resume_log(
        &mut self,
        number: FileNum,
        mut replay: Replay,
        ended: bool,
    ) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        if replay_log_records(open, &self.opt, &mut replay)? {
            let resume = Resume::Log {
                number,
                replay: Box::new(replay),
                ended,
            };
            spill_replayed(open, &self.opt, &mut self.ox, resume);
            return Ok(());
        }
        if !ended {
            let request = replay.next_read(ParsedName::Log(number));
            open.replay = Some(replay);
            self.ox.issue(Waiting::Open, request);
            return Ok(());
        }
        open.replay = Some(replay);
        open.step = OpenStep::CloseLog(number);
        self.ox
            .issue(Waiting::Open, IoRequest::Close(ParsedName::Log(number)));
        Ok(())
    }

    pub(super) fn finish_log(&mut self, number: FileNum) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        let Some(mut replay) = open.replay.take() else {
            return err(ErrorKind::Internal, "a log replay is not running");
        };
        let dropped = replay.decoder.take_dropped();
        let clean = dropped.is_empty() && replay.decoder.last_record_end() == replay.offset;
        if self.opt.paranoid_checks
            && let Some(dropped) = dropped.into_iter().next()
        {
            return Err(dropped.reason.annotate("log"));
        }
        let last = open.logs.is_empty();
        let versions = open
            .versions
            .as_mut()
            .ok_or_else(|| internal("the versions are not recovered"))?;
        versions.mark_file_number_used(number)?;
        let current = versions.log_number().is_none_or(|log| number >= log);
        if self.opt.reuse_logs {
            if last && clean && current && open.recovered_pending.len() == replay.stashed {
                open.reuse_log = Some((number, replay.offset));
            } else if !last {
                spill_replayed(open, &self.opt, &mut self.ox, Resume::NextLog);
                return Ok(());
            }
        }
        self.next_log()
    }

    pub(super) fn begin_manifest(&mut self) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        let manifest = stage_open_edit(open, &self.opt)?;
        let bytes = std::mem::take(&mut open.manifest_bytes);
        let durable = self.opt.durability == Durability::Full;
        let script = FileScript::new(ParsedName::Descriptor(manifest), bytes)
            .syncing(Syncs::at_end(durable));
        let script = if open.reuse_manifest.is_some() {
            script.appending().syncing_dir_first(durable)
        } else {
            script.creating()
        };
        self.begin_open_write(OpenStep::WriteManifest, script)
    }

    pub(super) fn next_log(&mut self) -> Result<()> {
        let State::Opening(open) = &mut self.state else {
            return Ok(());
        };
        if let Some(number) = open.logs.pop_front() {
            open.step = OpenStep::OpenLog(number);
            open.replay = Some(Replay::new(None, open.recovered_pending.len()));
            self.ox
                .issue(Waiting::Open, IoRequest::Open(ParsedName::Log(number)));
            return Ok(());
        }
        let versions = open
            .versions
            .as_mut()
            .ok_or_else(|| internal("the versions are not recovered"))?;
        versions.raise_last_sequence_to(open.max_seq);
        if open.mem.len() > 0 && open.reuse_log.is_none() {
            spill_replayed(open, &self.opt, &mut self.ox, Resume::NextLog);
            return Ok(());
        }
        let versions = open
            .versions
            .as_mut()
            .ok_or_else(|| internal("the versions are not recovered"))?;
        if let Some((smallest, largest, bytes)) = open.recovered_pending.pop_front() {
            let number = versions.new_file_number()?;
            open.recovered_files.push(NewFile {
                num: number,
                size: bytes.len(),
                smallest,
                largest,
            });
            let script = FileScript::table(number, bytes, &self.opt);
            return self.begin_open_write(OpenStep::WriteTable, script);
        }
        if let Some((number, _)) = open.reuse_log {
            open.log_number = Some(number);
            open.step = OpenStep::OpenAppendLog;
            self.ox.issue(
                Waiting::Open,
                IoRequest::OpenAppend(ParsedName::Log(number)),
            );
            return Ok(());
        }
        let log_number = versions.new_file_number()?;
        open.log_number = Some(log_number);
        open.step = OpenStep::CreateLog;
        self.ox.issue(
            Waiting::Open,
            IoRequest::Create(ParsedName::Log(log_number)),
        );
        Ok(())
    }

    pub(super) fn finish_open(&mut self) {
        let State::Opening(open) = &mut self.state else {
            return;
        };
        let (Some(mut versions), Some(staged), Some(wal_number), Some(manifest)) = (
            open.versions.take(),
            open.pending_edit.take(),
            open.log_number,
            open.manifest_writer.take(),
        ) else {
            self.fail_open(&internal("the open is not ready to finish"));
            return;
        };
        versions.install(staged);
        let manifest_number = versions.manifest_number();
        let live: rustc_hash::FxHashSet<FileNum> = versions
            .current()
            .files
            .iter()
            .flat_map(|level| level.iter().map(|f| f.num))
            .collect();
        let garbage: Vec<FileId> = open
            .listing
            .iter()
            .copied()
            .filter(|file| match file {
                ParsedName::Log(n) => *n < wal_number,
                ParsedName::Descriptor(n) => *n != manifest_number,
                ParsedName::Temp(_) => true,
                ParsedName::Table(n) => !live.contains(n),
                ParsedName::Current | ParsedName::Lock | ParsedName::InfoLog => false,
            })
            .collect();
        let mem = std::mem::replace(&mut open.mem, MemTable::new(self.opt.cmp.clone()));
        let buffer_size = self.opt.write_buffer_size;
        let core = Box::new(Core {
            opt: self.opt.clone(),
            versions,
            memtables: Memtables::new(mem),
            write: WriteState {
                wal: match open.reuse_log {
                    Some((_, size)) => LogWriter::new_with_off(size),
                    None => LogWriter::new(),
                },
                wal_number,
                buffers: BufferPool::default(),
                queue: VecDeque::new(),
                queued_bytes: 0,
                accepted_writes: 0,
                applied_writes: 0,
                group: None,
                spare_ops: Vec::new(),
                delay_until: None,
                head_slowed: false,
                wal_dirty: false,
                wal_dir_synced: true,
                old_wal: None,
                retired_wal: None,
            },
            flush: FlushState {
                active: None,
                frozen: 0,
                flushed: 0,
                force_flush: false,
                flush_waiters: Vec::new(),
            },
            background: Background {
                compaction: None,
                manual: None,
                manual_queue: VecDeque::new(),
                obsolete: std::collections::BTreeSet::new(),
                removing: 0,
            },
            commit: ManifestCommit::new(manifest),
            buffer_size,
            parked: ParkedQueue::default(),
            failed: None,
            closing: None,
            reads: Reads::new(&self.opt),
            snapshots: SnapshotList::new(self.opt.instance_tag),
            stats: PerLevel::default(),
            idle_waiters: Vec::new(),
        });
        let State::Opening(open) = &mut self.state else {
            return;
        };
        if garbage.is_empty() {
            self.become_ready(core);
            return;
        }
        let remaining = garbage.len();
        for file in garbage {
            self.ox.issue(Waiting::Cleanup, IoRequest::Remove(file));
        }
        open.cleaning = Some(Cleaning { core, remaining });
    }

    pub(super) fn cleanup_done(&mut self, result: &IoResult) {
        if let Err(e) = result {
            tracing::warn!("Could not remove an obsolete file while opening: {}", e);
        }
        let State::Opening(open) = &mut self.state else {
            return;
        };
        if open.closing.is_some() {
            open.cleaning = None;
            self.abort_open();
            return;
        }
        let Some(cleaning) = &mut open.cleaning else {
            return;
        };
        cleaning.remaining -= 1;
        if cleaning.remaining > 0 {
            return;
        }
        let Some(core) = open.cleaning.take().map(|cleaning| cleaning.core) else {
            return;
        };
        self.become_ready(core);
    }

    pub(super) fn become_ready(&mut self, mut core: Box<Core>) {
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
