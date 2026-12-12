use super::{Cx, OpenStep, Shared};
use crate::engine::core::Output;
use crate::engine::io::{Chunks, FileId, FileScript, IO_CHUNK, IoRequest, parse_file_name};
use crate::engine::memtable::MemTable;
use crate::engine::work::{Job, JobOutput};
use crate::engine::write_batch::WriteBatch;
use crate::log::{LogDecoder, Next};
use crate::options::Options;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::InternalKeyBuf;
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::NewFile;
use crate::versions::{Recovery, Versions};

use rustc_hash::FxHashSet;
use std::collections::VecDeque;
use std::sync::Arc;

pub(super) type RecoveredTable = (InternalKeyBuf, InternalKeyBuf, Chunks);

pub(super) enum ManifestPlan {
    Fresh,
    Reuse { number: FileNum, size: usize },
}

pub(super) struct Recovered {
    pub(super) versions: Box<Versions>,
    pub(super) manifest: ManifestPlan,
    logs: VecDeque<FileNum>,
    pending: VecDeque<RecoveredTable>,
    pub(super) files: Vec<NewFile>,
    pub(super) reuse_log: Option<(FileNum, usize)>,
}

pub(super) struct Replay {
    decoder: LogDecoder,
    offset: usize,
}

pub(super) struct ManifestRead {
    number: FileNum,
    replay: Replay,
    recovery: Recovery,
}

pub(super) struct LogRead {
    number: FileNum,
    replay: Replay,
    stashed: usize,
}

pub(super) enum Resume {
    Log { log: LogRead, ended: bool },
    NextLog,
}

impl Replay {
    fn new() -> Replay {
        Replay {
            decoder: LogDecoder::new(true),
            offset: 0,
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

fn logs_matching(listing: &[FileId], keep: impl Fn(FileNum) -> bool) -> VecDeque<FileNum> {
    let mut logs: Vec<FileNum> = listing
        .iter()
        .filter_map(|file| match file {
            FileId::Log(n) if keep(*n) => Some(*n),
            _ => None,
        })
        .collect();
    logs.sort_unstable();
    logs.into()
}

pub(super) fn listed(sh: &mut Shared, cx: &mut Cx<'_>, listing: Vec<FileId>) -> Result<OpenStep> {
    let has_current = listing.contains(&FileId::Current);
    sh.listing = listing;
    if has_current {
        if cx.opt.error_if_exists {
            return err(ErrorKind::AlreadyExists, "database already exists");
        }
        cx.issue(IoRequest::ReadAll(FileId::Current));
        Ok(OpenStep::ReadCurrent)
    } else if cx.opt.create_if_missing {
        let rec = create_from_logs(sh, cx.opt)?;
        next_log(rec, sh, cx)
    } else {
        err(
            ErrorKind::InvalidArgument,
            "database does not exist and create_if_missing is false",
        )
    }
}

fn create_from_logs(sh: &Shared, opt: &Options) -> Result<Recovered> {
    let mut versions = Box::new(Versions::new(opt.level_options()));
    let logs = logs_matching(&sh.listing, |_| true);
    for &number in &logs {
        versions.mark_file_number_used(number)?;
    }
    Ok(Recovered::new(versions, ManifestPlan::Fresh, logs))
}

pub(super) fn read_current(cx: &mut Cx<'_>, data: &[u8]) -> Result<OpenStep> {
    let text = String::from_utf8_lossy(data);
    let Some(name) = text.strip_suffix('\n') else {
        return err(
            ErrorKind::Corruption,
            "CURRENT file does not end with newline",
        );
    };
    let Ok(FileId::Manifest(number)) = parse_file_name(name) else {
        return err(ErrorKind::Corruption, "CURRENT does not name a MANIFEST");
    };
    cx.issue(IoRequest::Open(FileId::Manifest(number)));
    Ok(OpenStep::OpenManifest(Box::new(ManifestRead {
        number,
        replay: Replay::new(),
        recovery: Recovery::new(cx.opt.level_options()),
    })))
}

pub(super) fn manifest_opened(read: Box<ManifestRead>, cx: &mut Cx<'_>) -> OpenStep {
    cx.issue(read.replay.next_read(FileId::Manifest(read.number)));
    OpenStep::ReadManifest(read)
}

pub(super) fn manifest_chunk(
    mut read: Box<ManifestRead>,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
    chunk: &[u8],
) -> Result<OpenStep> {
    let ended = read.replay.feed(chunk);
    while let Next::Record(record) = read.replay.decoder.next_record() {
        read.recovery.feed(record)?;
    }
    if !ended {
        cx.issue(read.replay.next_read(FileId::Manifest(read.number)));
        return Ok(OpenStep::ReadManifest(read));
    }
    let number = read.number;
    let rec = recover_manifest(sh, cx.opt, read)?;
    cx.issue(IoRequest::Close(FileId::Manifest(number)));
    Ok(OpenStep::CloseManifest(rec))
}

fn recover_manifest(sh: &Shared, opt: &Options, read: Box<ManifestRead>) -> Result<Recovered> {
    let ManifestRead {
        number,
        mut replay,
        recovery,
    } = *read;
    if let Some(dropped) = replay.decoder.take_dropped().into_iter().next() {
        return Err(dropped.reason.annotate("MANIFEST"));
    }
    let size = replay.offset;
    let clean = replay.decoder.last_record_end() == size;
    let versions = Box::new(recovery.finish()?);
    let listed: FxHashSet<FileNum> = sh
        .listing
        .iter()
        .filter_map(|file| match file {
            FileId::Table(n) => Some(*n),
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
            format!("{missing} missing files in the MANIFEST"),
        );
    }
    let log_number = versions.log_number();
    let prev = versions.prev_log_number();
    let logs = logs_matching(&sh.listing, |n| Some(n) >= log_number || Some(n) == prev);
    let manifest = if opt.reuse_manifest && clean && size < opt.max_file_size {
        ManifestPlan::Reuse { number, size }
    } else {
        ManifestPlan::Fresh
    };
    Ok(Recovered::new(versions, manifest, logs))
}

impl Recovered {
    fn new(versions: Box<Versions>, manifest: ManifestPlan, logs: VecDeque<FileNum>) -> Recovered {
        Recovered {
            versions,
            manifest,
            logs,
            pending: VecDeque::new(),
            files: Vec::new(),
            reuse_log: None,
        }
    }
}

pub(super) fn next_log(mut rec: Recovered, sh: &mut Shared, cx: &mut Cx<'_>) -> Result<OpenStep> {
    if let Some(number) = rec.logs.pop_front() {
        cx.issue(IoRequest::Open(FileId::Log(number)));
        let log = LogRead {
            number,
            replay: Replay::new(),
            stashed: rec.pending.len(),
        };
        return Ok(OpenStep::OpenLog(rec, log));
    }
    rec.versions.raise_last_sequence_to(sh.max_seq);
    if sh.mem.len() > 0 && rec.reuse_log.is_none() {
        return Ok(spill(rec, sh, cx, Resume::NextLog));
    }
    if let Some((smallest, largest, bytes)) = rec.pending.pop_front() {
        let number = rec.versions.new_file_number()?;
        rec.files.push(NewFile {
            num: number,
            size: bytes.len(),
            smallest,
            largest,
        });
        let script = FileScript::table(number, bytes, cx.opt);
        return write_table(rec, script, sh, cx);
    }
    if let Some((number, _)) = rec.reuse_log {
        cx.issue(IoRequest::OpenAppend(FileId::Log(number)));
        return Ok(OpenStep::OpenAppendLog(rec, number));
    }
    let log = rec.versions.new_file_number()?;
    cx.issue(IoRequest::Create(FileId::Log(log)));
    Ok(OpenStep::CreateLog(rec, log))
}

pub(super) fn write_table(
    rec: Recovered,
    script: FileScript,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
) -> Result<OpenStep> {
    match cx.issue_next(script) {
        Some(script) => Ok(OpenStep::WriteTable(rec, script)),
        None => next_log(rec, sh, cx),
    }
}

pub(super) fn log_opened(rec: Recovered, log: LogRead, cx: &mut Cx<'_>) -> OpenStep {
    cx.issue(log.replay.next_read(FileId::Log(log.number)));
    OpenStep::ReadLog(rec, log)
}

pub(super) fn log_chunk(
    rec: Recovered,
    mut log: LogRead,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
    chunk: &[u8],
) -> Result<OpenStep> {
    let ended = log.replay.feed(chunk);
    resume_log(rec, log, ended, sh, cx)
}

fn resume_log(
    rec: Recovered,
    mut log: LogRead,
    ended: bool,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
) -> Result<OpenStep> {
    if replay_log_records(sh, cx.opt, &mut log.replay)? {
        return Ok(spill(rec, sh, cx, Resume::Log { log, ended }));
    }
    if !ended {
        cx.issue(log.replay.next_read(FileId::Log(log.number)));
        return Ok(OpenStep::ReadLog(rec, log));
    }
    cx.issue(IoRequest::Close(FileId::Log(log.number)));
    Ok(OpenStep::CloseLog(rec, log))
}

fn replay_log_records(sh: &mut Shared, opt: &Options, replay: &mut Replay) -> Result<bool> {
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
        if let Err(e) = batch.insert_into_memtable(first, &mut sh.mem)
            && opt.paranoid_checks
        {
            return Err(e.annotate("log record"));
        }
        let last = first
            .checked_add(u64::from(batch.count()).saturating_sub(1))
            .unwrap_or(SequenceNumber::MAX);
        sh.max_seq = sh.max_seq.max(last);
        batch.clear();
        if sh.mem.approx_mem_usage() > opt.write_buffer_size {
            return Ok(true);
        }
    }
    Ok(false)
}

fn spill(rec: Recovered, sh: &mut Shared, cx: &mut Cx<'_>, resume: Resume) -> OpenStep {
    let mem = std::mem::replace(&mut sh.mem, MemTable::new(cx.opt.cmp.clone()));
    let id = cx.ox.next_work_id();
    cx.ox.out.push_back(Output::Work(
        id,
        Job::flush(cx.table_opt.clone(), Arc::new(mem)),
    ));
    OpenStep::Spilling { rec, id, resume }
}

pub(super) fn spill_done(
    mut rec: Recovered,
    resume: Resume,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
    output: JobOutput,
) -> Result<OpenStep> {
    if let Some(table) = output.into_flush()? {
        rec.pending
            .push_back((table.smallest, table.largest, table.bytes));
    }
    match resume {
        Resume::Log { log, ended } => resume_log(rec, log, ended, sh, cx),
        Resume::NextLog => next_log(rec, sh, cx),
    }
}

pub(super) fn log_closed(
    mut rec: Recovered,
    mut log: LogRead,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
) -> Result<OpenStep> {
    let number = log.number;
    let dropped = log.replay.decoder.take_dropped();
    let clean = dropped.is_empty() && log.replay.decoder.last_record_end() == log.replay.offset;
    if cx.opt.paranoid_checks
        && let Some(dropped) = dropped.into_iter().next()
    {
        return Err(dropped.reason.annotate("log"));
    }
    let last = rec.logs.is_empty();
    rec.versions.mark_file_number_used(number)?;
    let current = rec.versions.log_number().is_none_or(|n| number >= n);
    if cx.opt.reuse_logs {
        if last && clean && current && rec.pending.len() == log.stashed {
            rec.reuse_log = Some((number, log.replay.offset));
        } else if !last {
            return Ok(spill(rec, sh, cx, Resume::NextLog));
        }
    }
    next_log(rec, sh, cx)
}
