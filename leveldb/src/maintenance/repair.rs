use crate::engine::io::{Chunks, FileId, FileScript, IoDone, IoId, IoRequest, IoResult};
use crate::log::LogWriter;
use crate::options::Options;
use crate::table::table_options::TableOptions;
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::builder::FIRST_MANIFEST;
use crate::versions::edit::VersionEdit;
use crate::versions::level::Level;

use rustc_hash::FxHashSet;
use std::collections::VecDeque;
use std::sync::Arc;

use super::block_walk::{BlockWalk, Codecs};
use super::salvage::{
    LogJob, RebuildJob, Rebuilt, Recovered, ScanJob, TableScan, recorded_comparator, synced_script,
};
use super::{Emitter, Maintenance, MaintenanceInput, MaintenanceOutput};

/// Hands out file numbers above every number seen so far.
pub(super) struct Numbers {
    pub(super) next: FileNum,
}

impl Numbers {
    pub(super) fn mark_used(&mut self, num: FileNum) -> Result<()> {
        self.next = self.next.max(num.next()?);
        Ok(())
    }

    pub(super) fn allocate(&mut self) -> Result<FileNum> {
        let num = self.next;
        self.next = num.next()?;
        Ok(num)
    }
}

enum RepairStage {
    Locking,
    Listing,
    ReadingManifest(FileId),
    ReadingTable(FileId, FileNum),
    Scanning(Box<ScanJob>),
    Adopting,
    ReadingLog(FileNum),
    Decoding(Box<LogJob>),
    WritingLog,
    ReadingDamaged(FileNum),
    Rebuilding(Box<RebuildJob>),
    WritingRebuild {
        recovered: Recovered,
        entries: usize,
    },
    SyncingKept(FileNum),
    WritingManifest(FileNum),
    WritingCurrent,
    Cleaning,
    Aborting(Error),
    Unlocking(Result<()>),
    Done,
}

/// The files a repair still has to process, and the tables recovered so far.
///
/// The queues are worked off in the order of the fields, so everything that can refuse the repair
/// is read before anything is changed.
#[derive(Default)]
struct RepairPlan {
    manifests: VecDeque<FileId>,
    tables: VecDeque<(FileId, FileNum)>,
    adopted: VecDeque<FileNum>,
    kept: VecDeque<FileNum>,
    logs: VecDeque<FileNum>,
    damaged: VecDeque<FileNum>,
    comparator_confirmed: bool,
    codecs: Codecs,
    rebuilt: Vec<FileNum>,
    /// Tables stored under both of their file names, which the storage lists twice.
    repeated: Vec<FileId>,
    cleanup: VecDeque<FileId>,
    max_log: Option<FileNum>,
    recovered: Vec<Recovered>,
}

impl RepairPlan {
    fn copies(&self, file: FileId) -> impl Iterator<Item = FileId> + use<> {
        let count = if self.repeated.contains(&file) { 2 } else { 1 };
        std::iter::repeat_n(file, count)
    }
}

/// Repairs a database, recovering as much data as possible.
///
/// Every log is converted into a table. Every table is recovered with checksums verified, and
/// rebuilt from its readable entries if some blocks, its index and filter included, are damaged. A
/// new MANIFEST then lists all recovered tables at level 0. The tables that are kept are synced,
/// because the session that wrote them may have crashed before it did. A table that may not be
/// written to, such as a read-only file, is kept as it is. A rebuilt table replaces
/// the damaged one under the same number, because level 0 reads take the highest file number as
/// the newest. Then the MANIFEST is installed as CURRENT, and the logs, unreadable tables and old
/// MANIFESTs are moved aside.
///
/// If C++ LevelDB will read the database, compact all of it after the repair. A lookup of C++
/// LevelDB can otherwise return an older value of a key, because it does not compare the entries of
/// all level 0 tables.
///
/// Damaged files are moved aside, never deleted. A crash before CURRENT is installed leaves the
/// old database as it was, except that damaged tables may be moved aside or replaced already. A
/// second repair picks up from any crash. Data in irrecoverably damaged files is lost.
///
/// After an I/O error, restart the machine before repairing again: the operating system can keep
/// returning bytes that never reached the disk, and the second repair would trust them.
///
/// After a crash or an error, finish the repair before opening the database. If the new CURRENT
/// was installed already, opening succeeds and deletes the damaged files that were not moved aside
/// yet.
///
/// The options must have the comparator the database was created with, and every codec its tables
/// use registered. A wrong comparator fails the repair before any file is changed:
/// if an old MANIFEST names another one, or if no MANIFEST names one and a table is in another
/// order. It goes unnoticed if no MANIFEST is readable and no table contradicts it, for example if
/// only logs are left.
///
/// Take messages with [`poll`](Maintenance::poll), report results with
/// [`handle`](Maintenance::handle), and stop at [`MaintenanceOutput::Finished`]. CPU work runs in
/// units of 64 entries, one per `poll` that answers [`MaintenanceOutput::Working`].
///
/// The result fails with `Io` if the storage holds no files, `ComparatorMismatch` for a wrong
/// comparator, `Corruption` if a file is numbered `u64::MAX`, or the error of listing, reading or
/// archiving files or of installing the new MANIFEST. Logs and tables that fail with `Corruption`
/// are skipped or archived. Any other error aborts the repair, such as `NotSupported` for a block
/// whose compressor is not registered in the options.
///
/// Compressors are told apart by their id only, and two databases can use one id for different
/// ones. If the registered compressor decodes none of the blocks with its id whose checksums are
/// valid, the repair fails with `NotSupported` before any file is changed.
pub struct Repair {
    opt: Options,
    tables: Arc<TableOptions>,
    span: tracing::Span,
    emit: Emitter,
    stage: RepairStage,
    script: Option<FileScript>,
    inflight: Option<IoId>,
    plan: RepairPlan,
    numbers: Numbers,
}

impl std::fmt::Debug for Repair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Repair").finish_non_exhaustive()
    }
}

impl Repair {
    /// Starts repairing the database described by `options`, which must have its comparator and
    /// codecs.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `options` names a compressor that is not
    /// registered.
    pub fn new(options: Options) -> Result<Repair> {
        let opt = options.sanitized()?;
        let tables = opt.internal_table_options();
        let span = crate::options::database_span(&opt);
        let mut repair = Repair {
            opt,
            tables,
            span,
            emit: Emitter::new(),
            stage: RepairStage::Locking,
            script: None,
            inflight: None,
            plan: RepairPlan::default(),
            numbers: Numbers {
                next: FIRST_MANIFEST,
            },
        };
        repair.issue(IoRequest::Lock);
        Ok(repair)
    }

    fn issue(&mut self, request: IoRequest) {
        self.inflight = Some(self.emit.issue(request));
    }
}

impl Maintenance for Repair {
    fn poll(&mut self) -> Option<MaintenanceOutput> {
        let span = self.span.clone();
        let _entered = span.enter();
        if let Some(output) = self.emit.out.pop_front() {
            return Some(output);
        }
        if !matches!(
            self.stage,
            RepairStage::Decoding(_) | RepairStage::Scanning(_) | RepairStage::Rebuilding(_)
        ) {
            return None;
        }
        self.step();
        Some(
            self.emit
                .out
                .pop_front()
                .unwrap_or(MaintenanceOutput::Working),
        )
    }

    fn handle(&mut self, input: MaintenanceInput) {
        let span = self.span.clone();
        let _entered = span.enter();
        let MaintenanceInput::Completed(id, result) = input;
        if self.inflight != Some(id) {
            tracing::warn!("Ignored a completion for {id:?}, which is not the request in flight");
            return;
        }
        self.inflight = None;
        self.completed(result);
    }
}

impl Repair {
    fn finish(&mut self, result: Result<()>) {
        self.stage = RepairStage::Done;
        self.emit.finished(result);
    }

    fn finish_unlocking(&mut self, result: Result<()>) {
        self.stage = RepairStage::Unlocking(result);
        self.issue(IoRequest::Unlock);
    }

    fn write(&mut self, stage: RepairStage, script: FileScript) {
        self.script = Some(script);
        self.stage = stage;
        self.next_scripted();
    }

    fn archive(&mut self, stage: RepairStage, file: FileId) {
        self.stage = stage;
        self.issue(IoRequest::Archive(file));
    }

    fn next_scripted(&mut self) {
        if let Some(request) = self.script.as_mut().and_then(FileScript::next_request) {
            self.issue(request);
        } else {
            self.script = None;
            self.script_drained();
        }
    }

    fn sync_failed(&mut self, number: FileNum, e: Error) {
        let close = self.abort_script();
        if close.is_none() && e.kind() == ErrorKind::PermissionDenied {
            tracing::warn!("Table #{number}: kept without a sync: {e}");
            self.advance();
        } else {
            self.finish_aborting(close, e.annotate(format!("table #{number}")));
        }
    }

    fn abort_write(&mut self, e: Error) {
        let close = self.abort_script();
        self.finish_aborting(close, e);
    }

    fn abort_script(&mut self) -> Option<IoRequest> {
        self.script.take().and_then(|mut script| script.abort())
    }

    fn finish_aborting(&mut self, close: Option<IoRequest>, e: Error) {
        match close {
            Some(close) => {
                self.stage = RepairStage::Aborting(e);
                self.issue(close);
            }
            None => self.finish_unlocking(Err(e)),
        }
    }

    fn script_drained(&mut self) {
        match std::mem::replace(&mut self.stage, RepairStage::Done) {
            RepairStage::WritingLog | RepairStage::SyncingKept(_) => self.advance(),
            RepairStage::WritingRebuild { recovered, entries } => {
                let number = recovered.meta.num;
                tracing::info!("Table #{}: {} entries repaired", number, entries);
                self.plan.rebuilt.push(number);
                self.plan.recovered.push(recovered);
                self.advance();
            }
            RepairStage::WritingManifest(manifest) => {
                let script = FileScript::current(manifest, true);
                self.write(RepairStage::WritingCurrent, script);
            }
            RepairStage::WritingCurrent => self.next_cleanup(),
            other => self.stage = other,
        }
    }

    fn completed(&mut self, result: IoResult) {
        match std::mem::replace(&mut self.stage, RepairStage::Done) {
            RepairStage::Locking => match result {
                Ok(_) => {
                    self.stage = RepairStage::Listing;
                    self.issue(IoRequest::List);
                }
                Err(e) => self.finish(Err(e)),
            },
            RepairStage::Listing => match result.and_then(IoDone::into_listing) {
                Ok(listing) => self.plan_listing(&listing),
                Err(e) => self.finish_unlocking(Err(e)),
            },
            RepairStage::ReadingManifest(file) => self.manifest_read(file, result),
            RepairStage::ReadingTable(file, number) => self.table_read(file, number, result),
            RepairStage::Adopting => match result {
                Ok(_) => self.advance(),
                Err(e) => self.finish_unlocking(Err(e)),
            },
            RepairStage::ReadingLog(number) => self.log_read(number, result),
            RepairStage::ReadingDamaged(number) => self.damaged_read(number, result),
            stage @ (RepairStage::WritingLog
            | RepairStage::WritingRebuild { .. }
            | RepairStage::WritingManifest(_)
            | RepairStage::WritingCurrent) => match result {
                Ok(_) => {
                    self.stage = stage;
                    self.next_scripted();
                }
                Err(e) => self.abort_write(e),
            },
            RepairStage::SyncingKept(number) => match result {
                Ok(_) => {
                    self.stage = RepairStage::SyncingKept(number);
                    self.next_scripted();
                }
                Err(e) => self.sync_failed(number, e),
            },
            RepairStage::Cleaning => match result {
                Ok(_) => self.next_cleanup(),
                Err(e) => self.finish_unlocking(Err(e)),
            },
            RepairStage::Aborting(e) => self.finish_unlocking(Err(e)),
            RepairStage::Unlocking(outcome) => self.finish(outcome),
            other => self.stage = other,
        }
    }

    fn plan_listing(&mut self, listing: &[FileId]) {
        if listing.is_empty() {
            self.finish_unlocking(err(ErrorKind::Io, "repair found no files"));
            return;
        }
        let mut logs = Vec::new();
        let mut seen = FxHashSet::default();
        for file in listing {
            if !seen.insert(*file) {
                self.plan.repeated.push(*file);
                continue;
            }
            if let Some(num) = file.number()
                && let Err(e) = self.numbers.mark_used(num)
            {
                self.finish_unlocking(Err(e));
                return;
            }
            match file {
                FileId::Log(num) => logs.push(*num),
                FileId::Table(num) => self.plan.tables.push_back((*file, *num)),
                FileId::Temp(num) if !listing.contains(&FileId::Table(*num)) => {
                    self.plan.tables.push_back((*file, *num));
                }
                FileId::Manifest(_) => {
                    self.plan.manifests.push_back(*file);
                    self.plan.cleanup.push_back(*file);
                }
                _ => {}
            }
        }
        logs.sort_unstable();
        self.plan
            .cleanup
            .extend(logs.iter().copied().map(FileId::Log));
        self.plan.max_log = logs.last().copied();
        self.plan.logs = logs.into();
        self.advance();
    }

    fn advance(&mut self) {
        if let Some(file) = self.plan.manifests.pop_front() {
            self.stage = RepairStage::ReadingManifest(file);
            self.issue(IoRequest::ReadAll(file));
        } else if let Some((file, number)) = self.plan.tables.pop_front() {
            self.stage = RepairStage::ReadingTable(file, number);
            self.issue(IoRequest::ReadAll(file));
        } else if let Err(e) = self.plan.codecs.check() {
            self.finish_unlocking(Err(e));
        } else if let Some(number) = self.plan.adopted.pop_front() {
            self.stage = RepairStage::Adopting;
            self.issue(IoRequest::Rename {
                from: FileId::Temp(number),
                to: FileId::Table(number),
            });
        } else if let Some(number) = self.plan.kept.pop_front() {
            let script = FileScript::sync_existing(FileId::Table(number));
            self.write(RepairStage::SyncingKept(number), script);
        } else if let Some(number) = self.plan.logs.pop_front() {
            self.stage = RepairStage::ReadingLog(number);
            self.issue(IoRequest::ReadAll(FileId::Log(number)));
        } else if let Some(number) = self.plan.damaged.pop_front() {
            self.stage = RepairStage::ReadingDamaged(number);
            self.issue(IoRequest::ReadAll(FileId::Table(number)));
        } else {
            self.write_descriptor();
        }
    }

    fn manifest_read(&mut self, file: FileId, result: IoResult) {
        let name = result
            .and_then(IoDone::into_data)
            .map(|data| recorded_comparator(&data));
        match name {
            Ok(Some(name)) if name != self.opt.cmp.name() => {
                return self.finish_unlocking(err(
                    ErrorKind::ComparatorMismatch,
                    format!(
                        "{file:?} was written with comparator '{name}', not with '{}'",
                        self.opt.cmp.name()
                    ),
                ));
            }
            Ok(Some(_)) => self.plan.comparator_confirmed = true,
            Ok(None) => tracing::warn!("{file:?}: no readable record names a comparator"),
            Err(e) => tracing::warn!("{file:?}: could not be read: {e}"),
        }
        self.advance();
    }

    fn next_cleanup(&mut self) {
        match self.plan.cleanup.pop_front() {
            Some(file) => self.archive(RepairStage::Cleaning, file),
            None => self.finish_unlocking(Ok(())),
        }
    }

    fn log_read(&mut self, number: FileNum, result: IoResult) {
        match result.and_then(IoDone::into_data) {
            Ok(data) => {
                self.stage = RepairStage::Decoding(Box::new(LogJob::new(&self.opt, number, &data)));
            }
            Err(e) if e.kind() != ErrorKind::Corruption => self.finish_unlocking(Err(e)),
            Err(_) => {
                tracing::warn!("Log #{}: ignoring conversion error", number);
                self.advance();
            }
        }
    }

    fn log_decoded(&mut self, number: FileNum, built: Result<Option<Chunks>>) {
        let bytes = match built {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == ErrorKind::Corruption => {
                tracing::warn!("Log #{}: ignoring conversion error: {}", number, e);
                None
            }
            Err(e) => return self.finish_unlocking(Err(e)),
        };
        let Some(bytes) = bytes else {
            return self.advance();
        };
        let table = match self.numbers.allocate() {
            Ok(table) => table,
            Err(e) => return self.finish_unlocking(Err(e)),
        };
        let file = FileId::Table(table);
        self.plan.tables.push_back((file, table));
        let script = synced_script(file, bytes);
        self.write(RepairStage::WritingLog, script);
    }

    fn table_failed(&mut self, file: FileId, e: Error) {
        if e.kind() != ErrorKind::Corruption {
            return self.finish_unlocking(Err(e));
        }
        tracing::warn!("{:?}: dropped: {}", file, e);
        let copies = self.plan.copies(file);
        self.plan.cleanup.extend(copies);
        self.advance();
    }

    fn open_table(&self, result: IoResult) -> Result<BlockWalk> {
        let bytes = result.and_then(IoDone::into_data)?;
        BlockWalk::open(bytes, self.tables.clone())
    }

    fn table_read(&mut self, file: FileId, number: FileNum, result: IoResult) {
        match self.open_table(result) {
            Ok(walk) => {
                let job = ScanJob::new(file, number, walk, self.tables.cmp.clone());
                self.stage = RepairStage::Scanning(Box::new(job));
            }
            Err(e) => self.table_failed(file, e),
        }
    }

    fn table_scanned(&mut self, mut job: ScanJob) {
        let (file, number) = (job.file, job.number);
        self.plan.codecs.merge(job.take_codecs());
        let adopted = file == FileId::Temp(number);
        match job.finish() {
            Ok(TableScan::Whole(recovered)) => {
                self.plan.recovered.push(recovered);
                self.plan.kept.push_back(number);
            }
            Ok(TableScan::Disordered) if !self.plan.comparator_confirmed => {
                return self.finish_unlocking(err(
                    ErrorKind::ComparatorMismatch,
                    format!(
                        "the keys of {file:?} are not in the order of comparator '{}'",
                        self.opt.cmp.name()
                    ),
                ));
            }
            Ok(TableScan::Damaged | TableScan::Disordered) => self.plan.damaged.push_back(number),
            Err(e) => return self.table_failed(file, e),
        }
        if adopted {
            self.plan.adopted.push_back(number);
        }
        self.advance();
    }

    fn damaged_read(&mut self, number: FileNum, result: IoResult) {
        match self.open_table(result) {
            Ok(walk) => {
                let job = RebuildJob::new(number, walk, &self.tables, self.opt.cmp.clone());
                self.stage = RepairStage::Rebuilding(Box::new(job));
            }
            Err(e) => self.table_failed(FileId::Table(number), e),
        }
    }

    fn step(&mut self) {
        match std::mem::replace(&mut self.stage, RepairStage::Done) {
            RepairStage::Decoding(mut job) => match job.step(&self.tables) {
                Some(built) => self.log_decoded(job.number, built),
                None => self.stage = RepairStage::Decoding(job),
            },
            RepairStage::Scanning(mut job) => match job.step() {
                Ok(true) => self.table_scanned(*job),
                Ok(false) => self.stage = RepairStage::Scanning(job),
                Err(e) => self.table_failed(job.file, e),
            },
            RepairStage::Rebuilding(mut job) => match job.step() {
                Ok(Some(built)) => self.rebuilt(job.number, built),
                Ok(None) => self.stage = RepairStage::Rebuilding(job),
                Err(e) => self.table_failed(FileId::Table(job.number), e),
            },
            other => self.stage = other,
        }
    }

    fn rebuilt(&mut self, number: FileNum, built: Rebuilt) {
        let script = synced_script(FileId::Temp(number), built.bytes);
        self.write(
            RepairStage::WritingRebuild {
                recovered: built.recovered,
                entries: built.entries,
            },
            script,
        );
    }

    fn write_descriptor(&mut self) {
        let manifest = match self.numbers.allocate() {
            Ok(manifest) => manifest,
            Err(e) => return self.finish_unlocking(Err(e)),
        };
        let log_number = match self.plan.max_log.map(FileNum::next).transpose() {
            Ok(log_number) => log_number,
            Err(e) => return self.finish_unlocking(Err(e)),
        };
        let max_sequence = self
            .plan
            .recovered
            .iter()
            .map(|t| t.max_sequence)
            .max()
            .unwrap_or(SequenceNumber::ZERO);
        let mut edit = VersionEdit::new();
        edit.set_comparator_name(self.opt.cmp.name());
        edit.set_log_num(log_number);
        edit.set_next_file(self.numbers.next);
        edit.set_last_seq(max_sequence);
        for table in &self.plan.recovered {
            edit.add_file(Level::ZERO, table.meta.clone());
        }

        let mut writer = LogWriter::new();
        writer.add_record(&edit.encode());
        let temp = FileId::Temp(manifest);
        let mut script = synced_script(temp, writer.take_buffered())
            .then(IoRequest::Rename {
                from: temp,
                to: FileId::Manifest(manifest),
            })
            .then(IoRequest::SyncDir);
        for number in std::mem::take(&mut self.plan.rebuilt) {
            for copy in self.plan.copies(FileId::Table(number)) {
                script = script.then(IoRequest::Archive(copy));
            }
            script = script.then(IoRequest::Rename {
                from: FileId::Temp(number),
                to: FileId::Table(number),
            });
        }
        self.write(RepairStage::WritingManifest(manifest), script);
    }
}

#[cfg(test)]
mod tests;
