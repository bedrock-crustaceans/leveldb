use super::recover::{ManifestPlan, Recovered};
use super::{Cx, OpenStep, Shared};
use crate::engine::core::{Background, Core, FlushState, WriteState};
use crate::engine::io::{FileId, FileScript, IoRequest, Syncs};
use crate::engine::manifest::ManifestCommit;
use crate::engine::memtable::MemTable;
use crate::engine::memtables::Memtables;
use crate::engine::needs::Reads;
use crate::engine::outbox::Waiting;
use crate::engine::parked::ParkedQueue;
use crate::engine::snapshot::SnapshotList;
use crate::log::LogWriter;
use crate::options::Durability;
use crate::util::error::Result;
use crate::util::types::FileNum;
use crate::versions::edit::VersionEdit;
use crate::versions::level::{Level, PerLevel};
use crate::versions::{Staged, Versions};

use rustc_hash::FxHashSet;

pub(super) struct Installing {
    versions: Box<Versions>,
    staged: Staged,
    manifest_writer: LogWriter,
    manifest_number: FileNum,
    reuse_manifest: bool,
    log_number: FileNum,
    reuse_log: Option<(FileNum, usize)>,
}

pub(super) fn begin_manifest(
    rec: Recovered,
    log: FileNum,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
) -> Result<OpenStep> {
    let Recovered {
        mut versions,
        manifest,
        files,
        reuse_log,
        ..
    } = rec;
    let (manifest_number, reuse_size) = match manifest {
        ManifestPlan::Reuse { number, size } => {
            versions.set_manifest_number(number);
            (number, Some(size))
        }
        ManifestPlan::Fresh => (versions.reserve_manifest_number()?, None),
    };
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(cx.opt.cmp.name());
    edit.set_log_num(Some(log));
    edit.set_prev_log_num(None);
    for meta in &files {
        edit.add_file(Level::ZERO, meta.clone());
    }
    let staged = versions.stage(edit)?;
    let mut writer = if let Some(size) = reuse_size {
        LogWriter::new_with_off(size)
    } else {
        let mut writer = LogWriter::new();
        writer.add_record(&versions.snapshot_record());
        writer
    };
    writer.add_record(staged.record());
    let bytes = writer.take_buffered();
    let durable = cx.opt.durability == Durability::Full;
    let script =
        FileScript::new(FileId::Manifest(manifest_number), bytes).syncing(Syncs::at_end(durable));
    let script = if reuse_size.is_some() {
        script.appending().syncing_dir_first(durable)
    } else {
        script.creating()
    };
    let inst = Box::new(Installing {
        versions,
        staged,
        manifest_writer: writer,
        manifest_number,
        reuse_manifest: reuse_size.is_some(),
        log_number: log,
        reuse_log,
    });
    Ok(write_manifest(inst, script, sh, cx))
}

pub(super) fn write_manifest(
    inst: Box<Installing>,
    script: FileScript,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
) -> OpenStep {
    if let Some(script) = cx.issue_next(script) {
        return OpenStep::WriteManifest(inst, script);
    }
    if inst.reuse_manifest {
        return finish_open(*inst, sh, cx);
    }
    let durable = cx.opt.durability == Durability::Full;
    let script = FileScript::current(inst.manifest_number, durable);
    write_current(inst, script, sh, cx)
}

pub(super) fn write_current(
    inst: Box<Installing>,
    script: FileScript,
    sh: &mut Shared,
    cx: &mut Cx<'_>,
) -> OpenStep {
    match cx.issue_next(script) {
        Some(script) => OpenStep::WriteCurrent(inst, script),
        None => finish_open(*inst, sh, cx),
    }
}

fn finish_open(inst: Installing, sh: &mut Shared, cx: &mut Cx<'_>) -> OpenStep {
    let Installing {
        mut versions,
        staged,
        manifest_writer,
        log_number,
        reuse_log,
        ..
    } = inst;
    versions.install(staged);
    let manifest_number = versions.manifest_number();
    let live: FxHashSet<FileNum> = versions
        .current()
        .files
        .iter()
        .flat_map(|level| level.iter().map(|f| f.num))
        .collect();
    let garbage: Vec<FileId> = sh
        .listing
        .iter()
        .copied()
        .filter(|file| match file {
            FileId::Log(n) => *n < log_number,
            FileId::Manifest(n) => *n != manifest_number,
            FileId::Temp(_) => true,
            FileId::Table(n) => !live.contains(n),
            FileId::Current | FileId::Lock | FileId::InfoLog => false,
        })
        .collect();
    let mem = std::mem::replace(&mut sh.mem, MemTable::new(cx.opt.cmp.clone()));
    let core = Box::new(Core {
        opt: cx.opt.clone(),
        versions: *versions,
        memtables: Memtables::new(mem),
        write: WriteState::new(
            match reuse_log {
                Some((_, size)) => LogWriter::new_with_off(size),
                None => LogWriter::new(),
            },
            log_number,
        ),
        flush: FlushState::default(),
        background: Background::default(),
        commit: ManifestCommit::new(manifest_writer),
        parked: ParkedQueue::default(),
        failed: None,
        closing: None,
        reads: Reads::new(cx.opt, cx.table_opt.clone()),
        snapshots: SnapshotList::new(cx.opt.instance_tag),
        stats: PerLevel::default(),
        idle_waiters: Vec::new(),
    });
    if garbage.is_empty() {
        return OpenStep::Ready(core);
    }
    let remaining = garbage.len();
    for file in garbage {
        cx.ox.issue(Waiting::Cleanup, IoRequest::Remove(file));
    }
    OpenStep::Cleaning { core, remaining }
}
