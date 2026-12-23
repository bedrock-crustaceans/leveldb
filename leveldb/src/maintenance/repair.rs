use crate::engine::io::{Chunks, FileId, FileScript, IoDone, IoId, IoRequest, IoResult};
use crate::log::LogWriter;
use crate::options::Options;
use crate::table::table_options::TableOptions;
use crate::table::table_reader::Table;
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::builder::FIRST_MANIFEST;
use crate::versions::edit::VersionEdit;
use crate::versions::level::Level;

use std::collections::VecDeque;
use std::sync::Arc;

use super::salvage::{LogJob, RebuildJob, Rebuilt, Recovered, ScanJob, TableScan, synced_script};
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
    Adopting,
    ReadingLog(FileNum),
    Decoding(Box<LogJob>),
    WritingLog,
    ReadingTable(FileNum),
    Scanning(Box<ScanJob>),
    Rebuilding(Box<RebuildJob>),
    WritingRebuild {
        recovered: Recovered,
        entries: usize,
    },
    WritingManifest(FileNum),
    WritingCurrent,
    Cleaning,
    Aborting(Error),
    Unlocking(Result<()>),
    Done,
}

/// The files a repair still has to process, and the tables recovered so far.
#[derive(Default)]
struct RepairPlan {
    logs: VecDeque<FileNum>,
    tables: VecDeque<FileNum>,
    adopted: VecDeque<FileNum>,
    rebuilt: Vec<FileNum>,
    cleanup: VecDeque<FileId>,
    max_log: Option<FileNum>,
    recovered: Vec<Recovered>,
}

/// Repairs a database, recovering as much data as possible.
///
/// Every log is converted into a table. Every table is recovered with checksums verified, and
/// rebuilt from its readable entries if some blocks are damaged. A new MANIFEST then lists all
/// recovered tables at level 0. A rebuilt table replaces the damaged one under the same number,
/// because level 0 reads take the highest file number as the newest. Then the MANIFEST is
/// installed as CURRENT, and the logs, unreadable tables and old MANIFESTs are moved aside.
///
/// Damaged files are moved aside, never deleted. A crash before CURRENT is installed leaves the
/// old database as it was, except that damaged tables may be moved aside or replaced already. A
/// second repair picks up from any crash. Data in irrecoverably damaged files is lost.
///
/// Take messages with [`poll`](Maintenance::poll), report results with
/// [`handle`](Maintenance::handle), and stop at [`MaintenanceOutput::Finished`]. CPU work runs in
/// units of 64 entries, one per `poll` that answers [`MaintenanceOutput::Working`].
///
/// The result fails with `Io` if the storage holds no files, `Corruption` if a file is numbered
/// `u64::MAX`, or the error of listing, reading or archiving files or of installing the new
/// MANIFEST. Logs and tables that fail with `Corruption` are skipped or archived. Any other
/// error aborts the repair.
pub struct Repair {
    opt: Options,
    tables: Arc<TableOptions>,
    scan_tables: Arc<TableOptions>,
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
    /// Starts repairing the database described by `options`.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `options` names a compressor missing from its
    /// `compressor_list`.
    pub fn new(options: Options) -> Result<Repair> {
        let opt = options.sanitized()?;
        let tables = opt.internal_table_options();
        let scan_tables = Arc::new(TableOptions {
            verify_checksums: true,
            ..(*tables).clone()
        });
        let span = crate::options::database_span(&opt);
        let mut repair = Repair {
            opt,
            tables,
            scan_tables,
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

    fn abort_write(&mut self, e: Error) {
        match self.script.take().and_then(|mut script| script.abort()) {
            Some(close) => {
                self.stage = RepairStage::Aborting(e);
                self.issue(close);
            }
            None => self.finish_unlocking(Err(e)),
        }
    }

    fn script_drained(&mut self) {
        match std::mem::replace(&mut self.stage, RepairStage::Done) {
            RepairStage::WritingLog => self.next_log(),
            RepairStage::WritingRebuild { recovered, entries } => {
                let number = recovered.meta.num;
                tracing::info!("Table #{}: {} entries repaired", number, entries);
                self.plan.rebuilt.push(number);
                self.plan.recovered.push(recovered);
                self.next_table();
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
            RepairStage::Adopting => match result {
                Ok(_) => self.next_adopted(),
                Err(e) => self.finish_unlocking(Err(e)),
            },
            RepairStage::ReadingLog(number) => self.log_read(number, result),
            RepairStage::ReadingTable(number) => self.table_read(number, result),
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
        for file in listing {
            if let Some(num) = file.number()
                && let Err(e) = self.numbers.mark_used(num)
            {
                self.finish_unlocking(Err(e));
                return;
            }
            match file {
                FileId::Log(num) => logs.push(*num),
                FileId::Table(num) => self.plan.tables.push_back(*num),
                FileId::Temp(num) if !listing.contains(&FileId::Table(*num)) => {
                    self.plan.adopted.push_back(*num);
                }
                FileId::Manifest(_) => self.plan.cleanup.push_back(*file),
                _ => {}
            }
        }
        logs.sort_unstable();
        self.plan
            .cleanup
            .extend(logs.iter().copied().map(FileId::Log));
        self.plan.max_log = logs.last().copied();
        self.plan.logs = logs.into();
        self.next_adopted();
    }

    fn next_adopted(&mut self) {
        match self.plan.adopted.pop_front() {
            Some(number) => {
                self.plan.tables.push_back(number);
                self.stage = RepairStage::Adopting;
                self.issue(IoRequest::Rename {
                    from: FileId::Temp(number),
                    to: FileId::Table(number),
                });
            }
            None => self.next_log(),
        }
    }

    fn next_log(&mut self) {
        match self.plan.logs.pop_front() {
            Some(number) => {
                self.stage = RepairStage::ReadingLog(number);
                self.issue(IoRequest::ReadAll(FileId::Log(number)));
            }
            None => self.next_table(),
        }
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
                self.next_log();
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
            return self.next_log();
        };
        let table = match self.numbers.allocate() {
            Ok(table) => table,
            Err(e) => return self.finish_unlocking(Err(e)),
        };
        self.plan.tables.push_back(table);
        let script = synced_script(FileId::Table(table), bytes);
        self.write(RepairStage::WritingLog, script);
    }

    fn next_table(&mut self) {
        match self.plan.tables.pop_front() {
            Some(number) => {
                self.stage = RepairStage::ReadingTable(number);
                self.issue(IoRequest::ReadAll(FileId::Table(number)));
            }
            None => self.write_descriptor(),
        }
    }

    fn table_failed(&mut self, number: FileNum, e: Error) {
        if e.kind() != ErrorKind::Corruption {
            return self.finish_unlocking(Err(e));
        }
        tracing::warn!("Table #{}: dropped: {}", number, e);
        self.plan.cleanup.push_back(FileId::Table(number));
        self.next_table();
    }

    fn table_read(&mut self, number: FileNum, result: IoResult) {
        let bytes = match result.and_then(IoDone::into_data) {
            Ok(bytes) => bytes,
            Err(e) => return self.table_failed(number, e),
        };
        let size = bytes.len();
        match Table::new(number, self.scan_tables.clone(), bytes, size) {
            Ok(table) => {
                self.stage = RepairStage::Scanning(Box::new(ScanJob::new(number, size, table)));
            }
            Err(e) => self.table_failed(number, e),
        }
    }

    fn step(&mut self) {
        match std::mem::replace(&mut self.stage, RepairStage::Done) {
            RepairStage::Decoding(mut job) => match job.step(&self.tables) {
                Some(built) => self.log_decoded(job.number, built),
                None => self.stage = RepairStage::Decoding(job),
            },
            RepairStage::Scanning(mut job) => {
                if job.step() {
                    let number = job.number;
                    match job.finish() {
                        Ok(TableScan::Whole(recovered)) => {
                            self.plan.recovered.push(recovered);
                            self.next_table();
                        }
                        Ok(TableScan::Damaged(table)) => {
                            let job = RebuildJob::new(number, &table, &self.tables);
                            self.stage = RepairStage::Rebuilding(Box::new(job));
                        }
                        Err(e) => self.table_failed(number, e),
                    }
                } else {
                    self.stage = RepairStage::Scanning(job);
                }
            }
            RepairStage::Rebuilding(mut job) => match job.step() {
                Some(built) => self.rebuilt(&job, built),
                None => self.stage = RepairStage::Rebuilding(job),
            },
            other => self.stage = other,
        }
    }

    fn rebuilt(&mut self, job: &RebuildJob, built: Result<Rebuilt>) {
        let number = job.number;
        let built = match built {
            Ok(built) => built,
            Err(e) => return self.table_failed(number, e),
        };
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
            script =
                script
                    .then(IoRequest::Archive(FileId::Table(number)))
                    .then(IoRequest::Rename {
                        from: FileId::Temp(number),
                        to: FileId::Table(number),
                    });
        }
        self.write(RepairStage::WritingManifest(manifest), script);
    }
}

#[cfg(test)]
mod tests;
