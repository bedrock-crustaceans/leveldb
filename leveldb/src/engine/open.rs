use crate::engine::close::closed_status;
use crate::engine::core::{
    Background, Core, Engine, FlushState, OpId, Outbox, Output, Request, Response, State, Waiting,
    WriteState,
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

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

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
    lock_started: Instant,
    pub(super) lock_retry_at: Option<Instant>,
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
    pub(super) fn new(mem: MemTable, now: Instant) -> Open {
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

fn stage_open_edit(open: &mut Open, opt: &Options) -> Result<FileNum> {
    let versions = open.versions.as_mut().expect("the versions are recovered");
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
        .expect("a manifest replay recovers");
    while let Next::Record(record) = replay.decoder.next_record() {
        recovery.feed(record)?;
    }
    Ok(())
}

fn recover_manifest(open: &mut Open, mut replay: Replay) -> Result<bool> {
    if let Some(dropped) = replay.decoder.take_dropped().into_iter().next() {
        return Err(dropped.reason.annotate("MANIFEST"));
    }
    let recovery = replay.recovery.take().expect("a manifest replay recovers");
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
            Request::Write { batch, sync } => {
                if self.backlog_bytes > self.opt.max_queued_write_bytes {
                    let busy = Error::new(ErrorKind::Busy, "too many writes are queued");
                    self.ox.respond(op, Err(busy));
                    return;
                }
                self.backlog_bytes += batch.approximate_size();
                self.backlog.push_back((op, Request::Write { batch, sync }));
            }
            other => self.backlog.push_back((op, other)),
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
                    && self.ox.now().saturating_duration_since(open.lock_started)
                        < self.opt.lock_retry =>
            {
                open.lock_retry_at = Some(self.ox.now() + LOCK_RETRY_INTERVAL);
                return;
            }
            Err(e) => {
                let missing_current =
                    matches!(open.step, OpenStep::ReadCurrent) && e.kind() == ErrorKind::NotFound;
                let e = if missing_current {
                    Error::new(
                        ErrorKind::Corruption,
                        "CURRENT was listed but could not be found",
                    )
                } else {
                    e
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
        let manifest = open.manifest_number.expect("a manifest number is reserved");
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
                let number = open.manifest_number.expect("the manifest is named");
                let replay = open.replay.as_ref().expect("a manifest replay is running");
                let request = replay.next_read(ParsedName::Descriptor(number));
                open.step = OpenStep::ReadManifest;
                self.ox.issue(Waiting::Open, request);
            }
            OpenStep::OpenLog(number) => {
                let replay = open.replay.as_ref().expect("a log replay is running");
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
                    open.versions = Some(Versions::new(&self.opt));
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
        let mut replay = open.replay.take().expect("a manifest replay is running");
        let ended = replay.feed(chunk);
        replay_manifest_records(&mut replay)?;
        if !ended {
            let number = open.manifest_number.expect("the manifest is named");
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
        let number = open.manifest_number.expect("the manifest is named");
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
        let (_, resume) = open.building.take().expect("a recovery table is building");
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
        let mut replay = open.replay.take().expect("a log replay is running");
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
        let mut replay = open.replay.take().expect("a log replay is running");
        let dropped = replay.decoder.take_dropped();
        let clean = dropped.is_empty() && replay.decoder.last_record_end() == replay.offset;
        if self.opt.paranoid_checks
            && let Some(dropped) = dropped.into_iter().next()
        {
            return Err(dropped.reason.annotate("log"));
        }
        let last = open.logs.is_empty();
        let versions = open.versions.as_mut().expect("the versions are recovered");
        versions.mark_file_number_used(number)?;
        if self.opt.reuse_logs {
            if last && clean && open.recovered_pending.len() == replay.stashed {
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
        let script = FileScript::new(ParsedName::Descriptor(manifest), bytes)
            .syncing(Syncs::at_end(self.opt.durability == Durability::Full));
        let script = if open.reuse_manifest.is_some() {
            script.appending()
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
        let versions = open.versions.as_mut().expect("the versions are recovered");
        versions.raise_last_sequence_to(open.max_seq);
        if open.mem.len() > 0 && open.reuse_log.is_none() {
            spill_replayed(open, &self.opt, &mut self.ox, Resume::NextLog);
            return Ok(());
        }
        let versions = open.versions.as_mut().expect("the versions are recovered");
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
        let mut versions = open.versions.take().expect("the versions are recovered");
        let staged = open.pending_edit.take().expect("an edit is staged");
        versions.install(staged);
        let wal_number = open.log_number.expect("a log number is allocated");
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
        let manifest = open
            .manifest_writer
            .take()
            .expect("the manifest was written");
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
            parked: VecDeque::new(),
            failed: None,
            closing: None,
            reads: Reads::new(&self.opt),
            snapshots: SnapshotList::new(),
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
        let core = open.cleaning.take().expect("cleaning is under way").core;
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
        self.backlog_bytes = 0;
        for (op, request) in std::mem::take(&mut self.backlog) {
            core.serve(&mut self.ox, op, request);
        }
        self.state = State::Ready(core);
    }
}
