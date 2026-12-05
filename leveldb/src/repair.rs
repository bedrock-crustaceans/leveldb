#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::engine::io::{
    ChunkSink, Chunks, FileId, FileScript, IO_CHUNK, IoDone, IoGate, IoId, IoRequest, IoResult,
    Syncs,
};
use crate::engine::memtable::MemTable;
use crate::engine::write_batch::WriteBatch;
use crate::log::{LogDecoder, LogWriter, Next};
use crate::options::Options;
use crate::table::table_builder::TableBuilder;
use crate::table::table_reader::{Table, TableIterator};
use crate::util::cmp::Comparator;
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::iterator::LdbIterator;
use crate::util::key_types::{InternalKey, InternalKeyBuf};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::builder::FIRST_MANIFEST;
use crate::versions::edit::VersionEdit;
use crate::versions::filename::ParsedName;
use crate::versions::files::NewFile;
use crate::versions::level::Level;
use rustc_hash::FxHashSet;

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

const STEP_ENTRIES: usize = 64;

/// What the caller reports to a [`Repair`] or [`Destroy`].
#[derive(Debug)]
pub enum MaintenanceInput {
    /// The result of the [`MaintenanceOutput::Io`] that carried the same I/O id.
    Completed(IoId, IoResult),
}

/// A message from a [`Repair`] or [`Destroy`], taken with `poll`.
#[derive(Debug)]
pub enum MaintenanceOutput {
    /// Asks the caller to carry out a file operation and report it with
    /// [`MaintenanceInput::Completed`]. Like the engine, the machine only emits a request that
    /// may run at the same time as all it emitted earlier and has not seen completed, so the
    /// requests may be carried out in any order.
    Io(IoId, IoRequest),
    /// One bounded unit of CPU work was done and more remains. The caller polls again whenever
    /// it has time, and may yield to other work in between.
    Working,
    /// The machine is done with this result. Nothing follows.
    Finished(Result<()>),
}

/// A maintenance state machine, [`Repair`] or [`Destroy`], so a host drives both with one loop.
pub trait Maintenance {
    /// Takes the next message, or `None` if the machine waits for a completion.
    fn poll(&mut self) -> Option<MaintenanceOutput>;

    /// Reports a result. A result for a request that is not outstanding is ignored and logged
    /// as a warning.
    fn handle(&mut self, input: MaintenanceInput);
}

struct Emitter {
    next: u64,
    out: VecDeque<MaintenanceOutput>,
}

impl Emitter {
    fn new() -> Emitter {
        Emitter {
            next: 0,
            out: VecDeque::new(),
        }
    }

    fn next_id(&mut self) -> IoId {
        let id = IoId(self.next);
        self.next = self.next.saturating_add(1);
        id
    }

    fn issue(&mut self, request: IoRequest) -> IoId {
        let id = self.next_id();
        self.out.push_back(MaintenanceOutput::Io(id, request));
        id
    }

    fn finished(&mut self, result: Result<()>) {
        self.out.push_back(MaintenanceOutput::Finished(result));
    }
}

/// Holds back requests so that only one is outstanding at a time.
struct SerialIo {
    emit: Emitter,
    gate: IoGate<()>,
}

impl SerialIo {
    fn new() -> SerialIo {
        SerialIo {
            emit: Emitter::new(),
            gate: IoGate::new(1),
        }
    }

    fn release(&mut self) {
        let out = &mut self.emit.out;
        self.gate
            .release_with(|id, request, _| out.push_back(MaintenanceOutput::Io(id, request)));
    }

    fn issue(&mut self, request: IoRequest) -> IoId {
        let id = self.emit.next_id();
        self.gate.submit(id, request, ());
        self.release();
        id
    }

    fn finish(&mut self, id: IoId, succeeded: bool) -> bool {
        let known = self.gate.finish(id, succeeded).is_some();
        self.release();
        known
    }

    fn finished(&mut self, result: Result<()>) {
        self.emit.finished(result);
    }
}

enum DestroyStage {
    Locking(IoId),
    Listing(IoId),
    Removing {
        pending: FxHashSet<IoId>,
        first_error: Option<Error>,
    },
    Unlocking(IoId, Result<()>),
    RemovingLock(IoId, Result<()>),
    Done,
}

/// Deletes every file of a database, leaving other files alone, as a state machine.
///
/// Take the first request with [`poll`](Maintenance::poll), report each result with
/// [`handle`](Maintenance::handle), and stop at [`MaintenanceOutput::Finished`], which carries the
/// lock error if the database is open and otherwise the first error of deleting a file. The
/// machine performs no I/O itself.
pub struct Destroy {
    io: SerialIo,
    stage: DestroyStage,
}

impl std::fmt::Debug for Destroy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Destroy").finish_non_exhaustive()
    }
}

impl Default for Destroy {
    fn default() -> Destroy {
        Destroy::new()
    }
}

impl Destroy {
    /// Starts destroying the database; the first request is ready to be polled.
    #[must_use]
    pub fn new() -> Destroy {
        let mut io = SerialIo::new();
        let lock = io.issue(IoRequest::Lock);
        Destroy {
            io,
            stage: DestroyStage::Locking(lock),
        }
    }
}

impl Maintenance for Destroy {
    fn poll(&mut self) -> Option<MaintenanceOutput> {
        self.io.emit.out.pop_front()
    }

    fn handle(&mut self, input: MaintenanceInput) {
        let MaintenanceInput::Completed(id, result) = input;
        if !self.io.finish(id, result.is_ok()) {
            tracing::warn!("Ignored a completion for {id:?}, which is not an outstanding request");
            return;
        }
        let stage = std::mem::replace(&mut self.stage, DestroyStage::Done);
        self.stage = match stage {
            DestroyStage::Locking(lock) if lock == id => match result {
                Ok(_) => DestroyStage::Listing(self.io.issue(IoRequest::List)),
                Err(e) => {
                    self.io.finished(Err(e));
                    DestroyStage::Done
                }
            },
            DestroyStage::Listing(list) if list == id => match result {
                Ok(IoDone::Listing(files)) => self.remove_all(files),
                Ok(_) => self.remove_all(Vec::new()),
                Err(e) if e.kind() == ErrorKind::NotFound => self.unlock(Ok(())),
                Err(e) => self.unlock(Err(e)),
            },
            DestroyStage::Removing {
                pending,
                first_error,
            } => self.removed(id, result, pending, first_error),
            DestroyStage::Unlocking(unlock, outcome) if unlock == id => match result {
                Ok(_) => DestroyStage::RemovingLock(
                    self.io.issue(IoRequest::Remove(FileId::Lock)),
                    outcome,
                ),
                Err(e) => {
                    self.io.finished(Err(e));
                    DestroyStage::Done
                }
            },
            DestroyStage::RemovingLock(remove, outcome) if remove == id => {
                self.io.finished(outcome);
                DestroyStage::Done
            }
            other => other,
        };
    }
}

impl Destroy {
    fn removed(
        &mut self,
        id: IoId,
        result: IoResult,
        mut pending: FxHashSet<IoId>,
        mut first_error: Option<Error>,
    ) -> DestroyStage {
        if !pending.remove(&id) {
            return DestroyStage::Removing {
                pending,
                first_error,
            };
        }
        if let Err(e) = result
            && e.kind() != ErrorKind::NotFound
        {
            first_error.get_or_insert(e);
        }
        if pending.is_empty() {
            self.unlock(first_error.map_or(Ok(()), Err))
        } else {
            DestroyStage::Removing {
                pending,
                first_error,
            }
        }
    }

    fn remove_all(&mut self, files: Vec<FileId>) -> DestroyStage {
        let mut pending = FxHashSet::default();
        for file in files {
            if file != FileId::Lock {
                pending.insert(self.io.issue(IoRequest::Remove(file)));
            }
        }
        if pending.is_empty() {
            return self.unlock(Ok(()));
        }
        DestroyStage::Removing {
            pending,
            first_error: None,
        }
    }

    fn unlock(&mut self, outcome: Result<()>) -> DestroyStage {
        DestroyStage::Unlocking(self.io.issue(IoRequest::Unlock), outcome)
    }
}

/// Hands out file numbers above every number seen so far.
struct Numbers {
    next: FileNum,
}

impl Numbers {
    fn mark_used(&mut self, num: FileNum) -> Result<()> {
        self.next = self.next.max(num.next()?);
        Ok(())
    }

    fn allocate(&mut self) -> Result<FileNum> {
        let num = self.next;
        self.next = num.next()?;
        Ok(num)
    }
}

/// A table whose entries were all read: its manifest entry and its highest sequence number.
struct Scanned {
    meta: NewFile,
    max_sequence: SequenceNumber,
}

fn synced_script(file: FileId, bytes: impl Into<Chunks>) -> FileScript {
    FileScript::new(file, bytes)
        .creating()
        .syncing(Syncs::AtEnd)
        .closing()
}

struct LogJob {
    number: FileNum,
    decoder: LogDecoder,
    mem: MemTable,
    batch: WriteBatch,
    builder: Option<TableBuilder<ChunkSink>>,
    last: Option<Vec<u8>>,
}

impl LogJob {
    fn new(opt: &Options, number: FileNum, data: &[u8]) -> LogJob {
        let mut decoder = LogDecoder::new(true);
        decoder.feed(data);
        decoder.finish();
        LogJob {
            number,
            decoder,
            mem: MemTable::new(opt.cmp.clone()),
            batch: WriteBatch::new(),
            builder: None,
            last: None,
        }
    }

    fn step(&mut self, opt: &Options) -> Option<Result<Option<Chunks>>> {
        if self.builder.is_some() {
            return self.build();
        }
        for _ in 0..STEP_ENTRIES {
            let Next::Record(record) = self.decoder.next_record() else {
                for dropped in self.decoder.take_dropped() {
                    tracing::warn!(
                        "Log #{}: dropping {} bytes; {}",
                        self.number,
                        dropped.bytes,
                        dropped.reason
                    );
                }
                self.builder = Some(TableBuilder::new(opt.clone(), ChunkSink::new(IO_CHUNK)));
                return None;
            };
            if let Err(e) = self.batch.set_contents(record) {
                tracing::warn!("Log #{}: skipping record: {}", self.number, e);
                continue;
            }
            let inserted = self
                .batch
                .sequence()
                .and_then(|seq| self.batch.insert_into_memtable(seq, &mut self.mem));
            if let Err(e) = inserted {
                tracing::warn!("Log #{}: ignoring insert error: {}", self.number, e);
            }
            self.batch.clear();
        }
        None
    }

    fn build(&mut self) -> Option<Result<Option<Chunks>>> {
        let builder = self.builder.as_mut()?;
        let mut added = 0usize;
        let mut last = None;
        for (key, value) in self
            .mem
            .entries_after(self.last.as_deref())
            .take(STEP_ENTRIES)
        {
            if let Err(e) = builder.add(key, value) {
                return Some(Err(e));
            }
            added = added.saturating_add(1);
            last = Some(key);
        }
        if added == STEP_ENTRIES {
            self.last = last.map(<[u8]>::to_vec);
            return None;
        }
        let builder = self.builder.take()?;
        if builder.entries() == 0 {
            return Some(Ok(None));
        }
        Some(
            builder
                .finish_with_dst()
                .map(|(_, sink)| Some(sink.into_chunks())),
        )
    }
}

struct ScanJob {
    number: FileNum,
    size: usize,
    table: Arc<Table>,
    iter: TableIterator,
    entries: usize,
    smallest: Option<InternalKeyBuf>,
    largest: Option<InternalKeyBuf>,
    max_sequence: SequenceNumber,
}

enum Scan {
    Whole(Scanned),
    Damaged(Arc<Table>),
}

impl ScanJob {
    fn new(number: FileNum, size: usize, table: Arc<Table>) -> ScanJob {
        let iter = table.salvage_iter();
        ScanJob {
            number,
            size,
            table,
            iter,
            entries: 0,
            smallest: None,
            largest: None,
            max_sequence: SequenceNumber::ZERO,
        }
    }

    fn step(&mut self) -> bool {
        for _ in 0..STEP_ENTRIES {
            if !self.iter.advance() {
                return true;
            }
            let Some((key, _)) = self.iter.current() else {
                continue;
            };
            let key = InternalKeyBuf::from_vec(key);
            let seq = match key.as_key().parse() {
                Ok(parsed) => parsed.seq,
                Err(e) => {
                    tracing::warn!("Table #{}: unparsable key {:?}: {}", self.number, key, e);
                    continue;
                }
            };
            self.entries = self.entries.saturating_add(1);
            if self.smallest.is_none() {
                self.smallest = Some(key.clone());
            }
            self.largest = Some(key);
            self.max_sequence = self.max_sequence.max(seq);
        }
        false
    }

    fn finish(self) -> Result<Scan> {
        let (Some(smallest), Some(largest)) = (self.smallest, self.largest) else {
            return Err(self
                .iter
                .status()
                .err()
                .unwrap_or_else(|| Error::new(ErrorKind::Corruption, "table is empty")));
        };
        let scanned = Scanned {
            meta: NewFile {
                num: self.number,
                size: self.size,
                smallest,
                largest,
            },
            max_sequence: self.max_sequence,
        };
        if let Err(e) = self.iter.status() {
            tracing::warn!(
                "Table #{}: {} entries readable, rebuilding: {}",
                self.number,
                self.entries,
                e
            );
            return Ok(Scan::Damaged(self.table));
        }
        Ok(Scan::Whole(scanned))
    }
}

struct RebuildJob {
    number: FileNum,
    copy: FileNum,
    builder: Option<TableBuilder<ChunkSink>>,
    iter: TableIterator,
    cmp: Comparator,
    smallest: Option<InternalKeyBuf>,
    largest: Option<InternalKeyBuf>,
    max_sequence: SequenceNumber,
}

struct Rebuilt {
    scanned: Scanned,
    bytes: Chunks,
    entries: usize,
}

fn unusable(e: &Error) -> Error {
    tracing::warn!("Rebuilding failed: {}", e);
    Error::new(ErrorKind::Corruption, "the table could not be rebuilt")
}

impl RebuildJob {
    fn step(&mut self) -> Option<Result<Rebuilt>> {
        for _ in 0..STEP_ENTRIES {
            let Some((k, v)) = self.iter.next() else {
                return Some(self.finish().map_err(|e| unusable(&e)));
            };
            if let Err(e) = self.add(&k, &v) {
                return Some(Err(unusable(&e)));
            }
        }
        None
    }

    fn add(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
        let Some(builder) = self.builder.as_mut() else {
            return err(ErrorKind::Corruption, "the table was already rebuilt");
        };
        let key = InternalKey::from_bytes(k);
        let seq = match key.parse() {
            Ok(parsed) => parsed.seq,
            Err(e) => {
                tracing::warn!("Table #{}: skipping unparsable key: {}", self.number, e);
                return Ok(());
            }
        };
        if let Some(last) = &self.largest
            && self.cmp.cmp(last.as_key().as_bytes(), k) != Ordering::Less
        {
            tracing::warn!("Table #{}: skipping an out-of-order key", self.number);
            return Ok(());
        }
        builder.add(k, v)?;
        if self.smallest.is_none() {
            self.smallest = Some(key.to_owned());
        }
        match &mut self.largest {
            Some(largest) => largest.assign(key),
            None => self.largest = Some(key.to_owned()),
        }
        self.max_sequence = self.max_sequence.max(seq);
        Ok(())
    }

    fn finish(&mut self) -> Result<Rebuilt> {
        let Some(builder) = self.builder.take() else {
            return err(ErrorKind::Corruption, "the table was already rebuilt");
        };
        let entries = builder.entries();
        let (Some(smallest), Some(largest)) = (self.smallest.take(), self.largest.take()) else {
            return err(ErrorKind::Corruption, "no entries could be salvaged");
        };
        let (size, sink) = builder.finish_with_dst()?;
        Ok(Rebuilt {
            scanned: Scanned {
                meta: NewFile {
                    num: self.copy,
                    size,
                    smallest,
                    largest,
                },
                max_sequence: self.max_sequence,
            },
            bytes: sink.into_chunks(),
            entries,
        })
    }
}

enum RepairStage {
    Locking,
    Listing,
    ReadingLog(FileNum),
    Decoding(Box<LogJob>),
    WritingLog,
    ReadingTable(FileNum),
    Scanning(Box<ScanJob>),
    Rebuilding(Box<RebuildJob>),
    WritingRebuild(Scanned, usize, FileNum),
    WritingDescriptor(FileNum),
    WritingCurrent,
    Cleaning,
    Aborting(Error),
    Unlocking(Result<()>),
    Done,
}

/// The files a repair still has to convert, scan or archive, and the tables it has recovered.
#[derive(Default)]
struct Plan {
    logs: VecDeque<FileNum>,
    tables: VecDeque<FileNum>,
    cleanup: VecDeque<FileId>,
    max_log: Option<FileNum>,
    scanned: Vec<Scanned>,
}

/// Repairs a database, recovering as much data as possible, as a state machine.
///
/// Every log is converted into a table. Every table is scanned, always verifying checksums, for
/// its key range and rebuilt under a new number from its readable entries if some blocks are
/// damaged. A new MANIFEST with a fresh number then lists all recovered tables at level 0 and is
/// installed as CURRENT. Only afterwards are the logs, damaged tables and old MANIFESTs archived,
/// so a crash before CURRENT leaves the old database intact. Archived files are moved aside,
/// never deleted. Afterwards the database opens normally; data in irrecoverably damaged files is
/// lost.
///
/// Drive it like the engine: take messages with [`poll`](Maintenance::poll), report each completed
/// request with [`handle`](Maintenance::handle), and stop at [`MaintenanceOutput::Finished`]. Scanning
/// logs and tables and rebuilding damaged tables run in bounded units of 64 entries, one per
/// `poll` that answers [`MaintenanceOutput::Working`], so a cooperative host can interleave other
/// work. The machine reads no clock and performs no I/O itself.
///
/// The final result fails with `Io` if the storage holds no files, with `Corruption` if a file
/// is numbered `u64::MAX`, and with the error of listing, reading or archiving the files or of
/// writing and installing the new MANIFEST. Logs and tables that fail with `Corruption` are
/// skipped or archived rather than failing the repair; any other error aborts it.
pub struct Repair {
    opt: Options,
    scan_opt: Options,
    span: tracing::Span,
    emit: Emitter,
    stage: RepairStage,
    script: Option<FileScript>,
    inflight: Option<IoId>,
    plan: Plan,
    numbers: Numbers,
}

impl std::fmt::Debug for Repair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Repair").finish_non_exhaustive()
    }
}

impl Repair {
    /// Starts repairing the database described by `options`; the first request is ready to be
    /// polled.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `options` names a compressor missing from its
    /// `compressor_list`.
    pub fn new(options: Options) -> Result<Repair> {
        let opt = options.sanitized()?;
        let mut scan_opt = opt.clone();
        scan_opt.verify_checksums = true;
        let span = crate::options::database_span(&opt);
        let mut repair = Repair {
            opt,
            scan_opt,
            span,
            emit: Emitter::new(),
            stage: RepairStage::Locking,
            script: None,
            inflight: None,
            plan: Plan::default(),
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
            RepairStage::WritingRebuild(scanned, entries, original) => {
                tracing::info!("Table #{}: {} entries repaired", original, entries);
                self.plan.cleanup.push_back(ParsedName::Table(original));
                self.plan.scanned.push(scanned);
                self.next_table();
            }
            RepairStage::WritingDescriptor(manifest) => {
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
            RepairStage::Listing => match result {
                Ok(IoDone::Listing(listing)) => self.plan_listing(&listing),
                Ok(_) => self.plan_listing(&[]),
                Err(e) => self.finish_unlocking(Err(e)),
            },
            RepairStage::ReadingLog(number) => self.log_read(number, result),
            RepairStage::ReadingTable(number) => self.table_read(number, result),
            stage @ (RepairStage::WritingLog
            | RepairStage::WritingRebuild(..)
            | RepairStage::WritingDescriptor(_)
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
            if matches!(file, ParsedName::Descriptor(_) | ParsedName::Log(_)) {
                self.plan.cleanup.push_back(*file);
            }
            if let Some(num) = file.number()
                && let Err(e) = self.numbers.mark_used(num)
            {
                self.finish_unlocking(Err(e));
                return;
            }
            match file {
                ParsedName::Log(num) => logs.push(*num),
                ParsedName::Table(num) => self.plan.tables.push_back(*num),
                _ => {}
            }
        }
        logs.sort();
        self.plan.max_log = logs.last().copied();
        self.plan.logs = logs.into();
        self.next_log();
    }

    fn next_log(&mut self) {
        match self.plan.logs.pop_front() {
            Some(number) => {
                self.stage = RepairStage::ReadingLog(number);
                self.issue(IoRequest::ReadAll(ParsedName::Log(number)));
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
        match result {
            Ok(IoDone::Data(data)) => {
                self.stage = RepairStage::Decoding(Box::new(LogJob::new(&self.opt, number, &data)));
            }
            Err(e) if e.kind() != ErrorKind::Corruption => self.finish_unlocking(Err(e)),
            Ok(_) | Err(_) => {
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
        let script = synced_script(ParsedName::Table(table), bytes);
        self.write(RepairStage::WritingLog, script);
    }

    fn next_table(&mut self) {
        match self.plan.tables.pop_front() {
            Some(number) => {
                self.stage = RepairStage::ReadingTable(number);
                self.issue(IoRequest::ReadAll(ParsedName::Table(number)));
            }
            None => self.write_descriptor(),
        }
    }

    fn table_failed(&mut self, number: FileNum, e: Error) {
        if e.kind() != ErrorKind::Corruption {
            return self.finish_unlocking(Err(e));
        }
        tracing::warn!("Table #{}: dropped: {}", number, e);
        self.plan.cleanup.push_back(ParsedName::Table(number));
        self.next_table();
    }

    fn table_read(&mut self, number: FileNum, result: IoResult) {
        let bytes = match result {
            Ok(IoDone::Data(bytes)) => bytes,
            Ok(_) => {
                return self.table_failed(
                    number,
                    Error::new(ErrorKind::Corruption, "the storage did not return data"),
                );
            }
            Err(e) => return self.table_failed(number, e),
        };
        let size = bytes.len();
        match Table::new(number, self.scan_opt.clone(), bytes, size) {
            Ok(table) => {
                self.stage = RepairStage::Scanning(Box::new(ScanJob::new(number, size, table)));
            }
            Err(e) => self.table_failed(number, e),
        }
    }

    fn step(&mut self) {
        match std::mem::replace(&mut self.stage, RepairStage::Done) {
            RepairStage::Decoding(mut job) => match job.step(&self.opt) {
                Some(built) => self.log_decoded(job.number, built),
                None => self.stage = RepairStage::Decoding(job),
            },
            RepairStage::Scanning(mut job) => {
                if job.step() {
                    let number = job.number;
                    match job.finish() {
                        Ok(Scan::Whole(scanned)) => {
                            self.plan.scanned.push(scanned);
                            self.next_table();
                        }
                        Ok(Scan::Damaged(table)) => self.start_rebuild(number, &table),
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

    fn start_rebuild(&mut self, number: FileNum, table: &Arc<Table>) {
        match self.numbers.allocate() {
            Ok(copy) => {
                self.stage = RepairStage::Rebuilding(Box::new(RebuildJob {
                    number,
                    copy,
                    builder: Some(TableBuilder::new(
                        self.opt.clone(),
                        ChunkSink::new(IO_CHUNK),
                    )),
                    iter: table.salvage_iter(),
                    cmp: Comparator::internal(self.opt.cmp.clone()),
                    smallest: None,
                    largest: None,
                    max_sequence: SequenceNumber::ZERO,
                }));
            }
            Err(e) => self.finish_unlocking(Err(e)),
        }
    }

    fn rebuilt(&mut self, job: &RebuildJob, built: Result<Rebuilt>) {
        let number = job.number;
        let built = match built {
            Ok(built) => built,
            Err(e) => return self.table_failed(number, e),
        };
        let script = synced_script(ParsedName::Table(job.copy), built.bytes);
        self.write(
            RepairStage::WritingRebuild(built.scanned, built.entries, number),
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
            .scanned
            .iter()
            .map(|t| t.max_sequence)
            .max()
            .unwrap_or(SequenceNumber::ZERO);
        let mut edit = VersionEdit::new();
        edit.set_comparator_name(self.opt.cmp.id());
        edit.set_log_num(log_number);
        edit.set_next_file(self.numbers.next);
        edit.set_last_seq(max_sequence);
        for table in &self.plan.scanned {
            edit.add_file(Level::ZERO, table.meta.clone());
        }

        let mut writer = LogWriter::new();
        writer.add_record(&edit.encode());
        let temp = ParsedName::Temp(manifest);
        let script = synced_script(temp, writer.take_buffered()).then(IoRequest::Rename {
            from: temp,
            to: ParsedName::Descriptor(manifest),
        });
        self.write(RepairStage::WritingDescriptor(manifest), script);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::types::FileNum;

    fn next_io(repair: &mut Repair) -> (IoId, IoRequest) {
        match repair.poll() {
            Some(MaintenanceOutput::Io(id, request)) => (id, request),
            other => panic!("expected a request, got {other:?}"),
        }
    }

    #[test]
    fn test_repair_closes_its_writer_when_an_append_fails() {
        let mut repair = Repair::new(Options::default()).unwrap();
        let (id, request) = next_io(&mut repair);
        assert!(matches!(request, IoRequest::Lock));
        repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
        let (id, request) = next_io(&mut repair);
        assert!(matches!(request, IoRequest::List));
        let listing = vec![ParsedName::Descriptor(FileNum::of(1))];
        repair.handle(MaintenanceInput::Completed(
            id,
            Ok(IoDone::Listing(listing)),
        ));
        let (id, request) = next_io(&mut repair);
        let IoRequest::Create(temp) = request else {
            panic!("expected a create, got {request:?}");
        };
        repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
        let (id, request) = next_io(&mut repair);
        assert!(matches!(request, IoRequest::Append(..)));
        let failure = Err(Error::new(ErrorKind::Io, "disk full"));
        repair.handle(MaintenanceInput::Completed(id, failure));
        let (id, request) = next_io(&mut repair);
        assert!(matches!(request, IoRequest::Close(file) if file == temp));
        repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
        let (id, request) = next_io(&mut repair);
        assert!(matches!(request, IoRequest::Unlock));
        repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
        assert!(matches!(
            repair.poll(),
            Some(MaintenanceOutput::Finished(Err(_)))
        ));
    }

    #[test]
    fn test_repair_does_not_close_a_file_it_failed_to_create() {
        let mut repair = Repair::new(Options::default()).unwrap();
        let (id, _) = next_io(&mut repair);
        repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
        let (id, _) = next_io(&mut repair);
        let listing = vec![ParsedName::Descriptor(FileNum::of(1))];
        repair.handle(MaintenanceInput::Completed(
            id,
            Ok(IoDone::Listing(listing)),
        ));
        let (id, request) = next_io(&mut repair);
        assert!(matches!(request, IoRequest::Create(_)));
        let failure = Err(Error::new(ErrorKind::Io, "disk full"));
        repair.handle(MaintenanceInput::Completed(id, failure));
        let (_, request) = next_io(&mut repair);
        assert!(matches!(request, IoRequest::Unlock));
    }
}
