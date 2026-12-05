use crate::engine::drop_filter::DropFilter;
use crate::engine::io::{ChunkSink, Chunks, IO_CHUNK};
use crate::engine::memtable::MemTable;
use crate::engine::merging_iter::MergingIter;
use crate::engine::sansio::{
    BlockStart, Need, Poll, PollIterator, ReadRequest, Supplied, mismatch,
};
use crate::options::Options;
use crate::table::block::Block;
use crate::table::format::BLOCK_TRAILER_LEN;
use crate::table::table_block;
use crate::table::table_builder::{BlockRun, Run, StoredBlock, TableBuilder};
use crate::table::table_reader::Table;
use crate::util::cmp::Comparator;
use crate::util::compressor::{NO_COMPRESSION, Scratch};
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::iterator::LdbIterator;
use crate::util::key_types::{InternalKey, InternalKeyBuf, LookupKey};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::compaction::{Compaction, OutputCursor};
use crate::versions::level::Level;
use crate::versions::level_iter::new_level_iter;
use bytes::Bytes;
use rustc_hash::FxHashMap;

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fmt;
use std::num::NonZeroU8;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// Identifies a [`Job`] so its result can be matched to it. The engine assigns the ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WorkId(pub u64);

/// What a [`Job`] does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobKind {
    /// Builds a table from a frozen memtable. Writers wait for it once the next memtable is full,
    /// so it is the more urgent kind.
    Flush,
    /// Merges tables into new ones. Nothing waits for it unless level 0 is crowded.
    Compaction,
    /// Verifies and decompresses one table block that gets, iterators or sizes wait for. It
    /// finishes in a single step and is the most urgent kind: requests are parked until it is
    /// done.
    Decode,
}

/// What a slice of a [`Job`] found.
#[derive(Debug)]
pub enum JobStep {
    /// The job has more to do; call [`Job::step`] again.
    More,
    /// A compaction finished one of its output tables and keeps merging. Forward the table with
    /// [`Input::Work`](crate::engine::Input::Work) as [`JobReport::Output`] under the id the job
    /// came with, in the order the job produced it, before the job's [`JobStep::Done`].
    Output(TableOutput),
    /// A compaction needs part of an input table. Hand the job back with
    /// [`Input::Work`](crate::engine::Input::Work) as [`JobReport::Wait`]; the engine
    /// reads the data and hands the job out again with
    /// [`Output::Work`](crate::engine::Output::Work) under the same id.
    Wait,
    /// A compaction would like some input ranges soon but does not need them yet, and keeps
    /// merging. Forward them with [`Input::Work`](crate::engine::Input::Work) as
    /// [`JobReport::ReadAhead`] under the id the job came with and keep stepping the job. The
    /// engine reads the ranges and gives them to the job the next time it waits.
    ReadAhead(ReadAhead),
    /// The job finished. Report the output with [`Input::Work`](crate::engine::Input::Work) as
    /// [`JobReport::Done`].
    Done(JobOutput),
}

impl JobStep {
    /// The report to forward to the engine, or `None` for [`JobStep::More`] and
    /// [`JobStep::Wait`], whose report is the job itself.
    #[must_use]
    pub fn into_report(self) -> Option<JobReport> {
        match self {
            JobStep::More | JobStep::Wait => None,
            JobStep::Output(table) => Some(JobReport::Output(table)),
            JobStep::ReadAhead(ahead) => Some(JobReport::ReadAhead(ahead)),
            JobStep::Done(output) => Some(JobReport::Done(output)),
        }
    }
}

/// What a [`Job`] hands to the engine: a streamed table, the job waiting for data, or the final
/// output. It is the only way a job's result reaches the engine, as
/// [`Input::Work`](crate::engine::Input::Work). Runners that move results across threads or
/// queues carry this together with the job's [`WorkId`].
#[derive(Debug)]
pub enum JobReport {
    /// A finished compaction table, see [`JobStep::Output`].
    Output(TableOutput),
    /// The job waits for data from storage, see [`JobStep::Wait`].
    Wait(Job),
    /// Ranges the job would like soon, see [`JobStep::ReadAhead`].
    ReadAhead(ReadAhead),
    /// The job's final output, see [`JobStep::Done`].
    Done(JobOutput),
}

/// Input ranges a compaction [`Job`] would like to have by the time it next needs them, to be
/// passed to the engine with [`Input::Work`](crate::engine::Input::Work) as
/// [`JobReport::ReadAhead`].
pub struct ReadAhead {
    reads: Vec<JobRead>,
}

impl ReadAhead {
    /// The number of ranges.
    #[must_use]
    pub fn len(&self) -> usize {
        self.reads.len()
    }

    /// Whether there are no ranges, which a job never produces.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.reads.is_empty()
    }

    pub(crate) fn into_reads(self) -> Vec<JobRead> {
        self.reads
    }
}

impl fmt::Debug for ReadAhead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadAhead")
            .field("ranges", &self.reads.len())
            .finish()
    }
}

/// A table a compaction [`Job`] finished while it keeps merging, to be passed to the engine with
/// [`Input::Work`](crate::engine::Input::Work). The engine starts writing it at once,
/// so a compaction holds at most one table of output in memory.
pub struct TableOutput {
    file: TableFile,
}

impl TableOutput {
    /// The size of the table in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.file.bytes.len()
    }

    /// Whether the table has no bytes, which a job never produces.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.file.bytes.is_empty()
    }

    pub(crate) fn into_file(self) -> TableFile {
        self.file
    }
}

impl fmt::Debug for TableOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableOutput")
            .field("bytes", &self.file.bytes.len())
            .finish()
    }
}

/// A piece of CPU-heavy work the engine hands out with [`Output::Work`](crate::engine::Output::Work).
///
/// A job owns everything it needs and touches no engine state, so it may run anywhere: on the
/// calling thread in slices with [`step`](Job::step), or on another thread with
/// [`run`](Job::run). Flushing a memtable and merging tables for a compaction are jobs; building
/// and compressing tables is where the engine spends its processor time. Feed the output back as
/// [`Input::Work`](crate::engine::Input::Work) under the id the job came with.
///
/// A compaction job streams its output tables out as [`JobStep::Output`] and reads its input
/// tables a range at a time: when it needs more it returns [`JobStep::Wait`] and goes back to the
/// engine until the data is in. Once it has used about half of a range it asks for the next one
/// with [`JobStep::ReadAhead`] without stopping, so the data is usually in when it waits. A job
/// holds or has requested at most 8 MiB of input ranges at a time.
///
/// A decode job verifies and decompresses a table block that requests wait for. It is a single
/// step, so [`run`](Job::run) and one [`step`](Job::step) both finish it, and the engine
/// answers the waiting requests when its output arrives.
pub struct Job {
    kind: Kind,
    held: Vec<TableFile>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JobRead {
    Table { file: FileNum, size: usize },
    Range { file: FileNum, request: ReadRequest },
}

pub(crate) struct Wants {
    pub(crate) blocking: Option<JobRead>,
    pub(crate) reads: Vec<JobRead>,
}

pub(crate) enum JobData {
    Table(Arc<Table>),
    Bytes(Bytes),
}

enum Kind {
    Flush(Box<FlushJob>),
    FlushPart(Box<FlushPartJob>),
    Assemble(Box<AssembleJob>),
    Compact(Box<CompactJob>),
    Decode(Box<DecodeJob>),
    Spent(JobKind),
}

impl fmt::Debug for Job {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match &self.kind {
            Kind::Flush(_) => "flush",
            Kind::FlushPart(_) => "flush part",
            Kind::Assemble(_) => "flush assembly",
            Kind::Compact(_) => "compaction",
            Kind::Decode(_) => "decode",
            Kind::Spent(_) => "finished",
        };
        f.debug_struct("Job")
            .field("kind", &kind)
            .field("held", &self.held.len())
            .finish()
    }
}

impl Job {
    #[cfg(test)]
    pub(crate) fn spent(kind: JobKind) -> Job {
        Job {
            kind: Kind::Spent(kind),
            held: Vec::new(),
        }
    }

    pub(crate) fn flush(opt: Options, mem: Arc<MemTable>) -> Job {
        Job {
            kind: Kind::Flush(Box::new(FlushJob {
                opt,
                mem,
                builder: None,
                first: None,
                last: Vec::new(),
            })),
            held: Vec::new(),
        }
    }

    /// The jobs that build one flush's table in `parts` stretches of about equal size, to be run
    /// at the same time, each answering with a [`Run`] for [`Job::assemble`]. Fewer jobs come
    /// back when the memtable holds fewer entries than `parts`.
    pub(crate) fn flush_parts(opt: &Options, mem: &Arc<MemTable>, parts: usize) -> Vec<Job> {
        let total = mem.payload_bytes().max(1);
        let parts = parts.max(1);
        let mut bounds: Vec<Vec<u8>> = Vec::with_capacity(parts);
        let mut seen = 0usize;
        let mut entries = mem.entries_after(None).peekable();
        while let Some((key, value)) = entries.next() {
            seen += key.len() + value.len();
            if bounds.len() + 1 < parts
                && entries.peek().is_some()
                && seen.saturating_mul(parts) >= total.saturating_mul(bounds.len() + 1)
            {
                bounds.push(key.to_vec());
            }
        }
        let mut jobs = Vec::with_capacity(bounds.len() + 1);
        let mut after = None;
        for until in bounds.into_iter().map(Some).chain(std::iter::once(None)) {
            jobs.push(Job {
                kind: Kind::FlushPart(Box::new(FlushPartJob {
                    cmp: Comparator::internal(opt.cmp.clone()),
                    opt: opt.clone(),
                    mem: mem.clone(),
                    run: None,
                    last: after.clone(),
                    until: until.clone(),
                    hint: total / parts / 8,
                })),
                held: Vec::new(),
            });
            after = until;
        }
        jobs
    }

    pub(crate) fn assemble(opt: Options, runs: Vec<Run>) -> Job {
        Job {
            kind: Kind::Assemble(Box::new(AssembleJob::new(opt, runs))),
            held: Vec::new(),
        }
    }

    pub(crate) fn decode(
        opt: Arc<Options>,
        request: ReadRequest,
        bytes: Bytes,
        verify: bool,
    ) -> Job {
        Job {
            kind: Kind::Decode(Box::new(DecodeJob {
                opt,
                request,
                bytes,
                verify,
            })),
            held: Vec::new(),
        }
    }

    /// A job merging the entries of `compaction` whose user keys lie in `range`.
    pub(crate) fn compact(
        opt: Options,
        compaction: Arc<Compaction>,
        smallest_seq: SequenceNumber,
        range: UserKeyRange,
    ) -> Job {
        let input = input_iterator(&opt, &compaction);
        Job {
            kind: Kind::Compact(Box::new(CompactJob {
                compaction,
                range,
                source: Source {
                    opt: opt.clone(),
                    tables: FxHashMap::default(),
                    windows: VecDeque::new(),
                    demand: None,
                    requested: Vec::new(),
                    outgoing: Vec::new(),
                    prefetch: false,
                    pending: None,
                    failed: None,
                    scratch: Scratch::default(),
                },
                input,
                filter: DropFilter::new(smallest_seq, opt.paranoid_checks),
                passing: None,
                resume: Resume::Fresh,
                produced: 0,
                cursor: OutputCursor::default(),
                out: Outputs {
                    opt,
                    open: None,
                    done: VecDeque::new(),
                },
            })),
            held: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn held_tables(&self) -> usize {
        self.held.len()
    }

    pub(crate) fn take_held(&mut self) -> Vec<TableFile> {
        std::mem::take(&mut self.held)
    }

    pub(crate) fn wants(&mut self) -> Wants {
        match &mut self.kind {
            Kind::Compact(job) => Wants {
                blocking: job.source.demand,
                reads: std::mem::take(&mut job.source.outgoing),
            },
            Kind::Flush(_)
            | Kind::FlushPart(_)
            | Kind::Assemble(_)
            | Kind::Decode(_)
            | Kind::Spent(_) => Wants {
                blocking: None,
                reads: Vec::new(),
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn input_ranges(&self) -> usize {
        match &self.kind {
            Kind::Compact(job) => job.source.held(),
            Kind::Flush(_)
            | Kind::FlushPart(_)
            | Kind::Assemble(_)
            | Kind::Decode(_)
            | Kind::Spent(_) => 0,
        }
    }

    pub(crate) fn supply(&mut self, read: JobRead, data: Result<JobData>) {
        if let Kind::Compact(job) = &mut self.kind {
            job.source.supply(read, data);
        }
    }

    /// What the job does.
    #[must_use]
    pub fn kind(&self) -> JobKind {
        match &self.kind {
            Kind::Flush(_) | Kind::FlushPart(_) | Kind::Assemble(_) => JobKind::Flush,
            Kind::Compact(_) => JobKind::Compaction,
            Kind::Decode(_) => JobKind::Decode,
            Kind::Spent(kind) => *kind,
        }
    }

    /// Does one bounded unit of work, at most 64 entries or 64 KiB of keys and values, and
    /// returns [`JobStep::More`] if the job is not done, or [`JobStep::Wait`] if it needs data
    /// first. It never reads the clock; a host that wants a time budget loops over it with its
    /// own.
    ///
    /// Do not step a job again after it returned [`JobStep::Done`]. A spent job answers with
    /// [`JobStep::Done`] again, carrying an `InvalidArgument` failure of its own kind, and
    /// [`kind`](Job::kind) keeps reporting what it was.
    pub fn step(&mut self) -> JobStep {
        self.step_paced(Pace::bounded())
    }

    #[cfg(test)]
    pub(crate) fn step_entries(&mut self, entries: u64) -> JobStep {
        self.step_paced(Pace::entries(entries))
    }

    fn step_paced(&mut self, mut pace: Pace) -> JobStep {
        let kind = self.kind();
        let stepped = catch_unwind(AssertUnwindSafe(|| match &mut self.kind {
            Kind::Flush(job) => job
                .step(&mut pace)
                .map(|result| Stepped::Done(Product::Flush(result))),
            Kind::FlushPart(job) => job
                .step(&mut pace)
                .map(|result| Stepped::Done(Product::FlushPart(result))),
            Kind::Assemble(job) => job
                .step()
                .map(|result| Stepped::Done(Product::Flush(result))),
            Kind::Compact(job) => job.step(&mut pace),
            Kind::Decode(job) => Some(Stepped::Done(Product::Decode(job.run()))),
            Kind::Spent(_) => Some(Stepped::Done(Product::failed(
                kind,
                Error::new(ErrorKind::InvalidArgument, "the job already finished"),
            ))),
        }));
        let stepped = stepped.unwrap_or_else(|_| {
            Some(Stepped::Done(Product::failed(
                kind,
                Error::new(ErrorKind::Internal, "the job panicked"),
            )))
        });
        match stepped {
            None => JobStep::More,
            Some(Stepped::Output(file)) => JobStep::Output(TableOutput { file }),
            Some(Stepped::Wait) => JobStep::Wait,
            Some(Stepped::Ahead(reads)) => JobStep::ReadAhead(ReadAhead { reads }),
            Some(Stepped::Done(product)) => {
                self.kind = Kind::Spent(kind);
                JobStep::Done(JobOutput {
                    product: Box::new(product),
                })
            }
        }
    }

    /// Runs the job until it is done, waits for data or has written a compaction output table.
    /// The table stays with the job, which comes back as [`JobReport::Wait`] so the engine can
    /// write it out and hand the job back at once. Handing the report to the engine with
    /// [`Input::Work`](crate::engine::Input::Work) is all a caller using `run` has to do, and it
    /// may switch between `run` and [`step`](Job::step) on one job.
    #[must_use]
    pub fn run(mut self) -> JobReport {
        loop {
            match self.step_paced(Pace::never()) {
                JobStep::More | JobStep::ReadAhead(_) => {}
                JobStep::Output(table) => {
                    self.held.push(table.into_file());
                    return JobReport::Wait(self);
                }
                JobStep::Wait => return JobReport::Wait(self),
                JobStep::Done(output) => {
                    return JobReport::Done(output.with_tables(std::mem::take(&mut self.held)));
                }
            }
        }
    }
}

/// The result of a finished [`Job`], to be passed to the engine with
/// [`Input::Work`](crate::engine::Input::Work). Failures travel inside it: the engine
/// reports them like any storage error.
pub struct JobOutput {
    product: Box<Product>,
}

impl fmt::Debug for JobOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let outcome = match &*self.product {
            Product::Flush(Ok(_))
            | Product::FlushPart(Ok(_))
            | Product::Compact(Ok(_))
            | Product::Decode(Ok(_)) => "ok",
            Product::Flush(Err(_))
            | Product::FlushPart(Err(_))
            | Product::Compact(Err(_))
            | Product::Decode(Err(_)) => "failed",
        };
        f.debug_struct("JobOutput")
            .field("outcome", &outcome)
            .finish()
    }
}

enum Stepped {
    Output(TableFile),
    Wait,
    Ahead(Vec<JobRead>),
    Done(Product),
}

enum Product {
    Flush(Result<Option<TableFile>>),
    FlushPart(Result<Run>),
    Compact(Result<Box<Merged>>),
    Decode(Result<Block>),
}

impl Product {
    fn failed(kind: JobKind, status: Error) -> Product {
        match kind {
            JobKind::Flush => Product::Flush(Err(status)),
            JobKind::Compaction => Product::Compact(Err(status)),
            JobKind::Decode => Product::Decode(Err(status)),
        }
    }
}

pub(crate) struct TableFile {
    pub(crate) smallest: InternalKeyBuf,
    pub(crate) largest: InternalKeyBuf,
    pub(crate) bytes: Chunks,
}

pub(crate) struct Merged {
    pub(crate) tables: Vec<TableFile>,
    pub(crate) produced: usize,
}

impl JobOutput {
    #[cfg(test)]
    pub(crate) fn failing(kind: JobKind, status: Error) -> JobOutput {
        JobOutput {
            product: Box::new(Product::failed(kind, status)),
        }
    }

    pub(crate) fn into_flush(self) -> Result<Option<TableFile>> {
        match *self.product {
            Product::Flush(result) => result,
            Product::FlushPart(_) | Product::Compact(_) | Product::Decode(_) => Err(mismatch()),
        }
    }

    pub(crate) fn into_flush_part(self) -> Result<Run> {
        match *self.product {
            Product::FlushPart(result) => result,
            Product::Flush(Err(e)) => Err(e),
            Product::Flush(Ok(_)) | Product::Compact(_) | Product::Decode(_) => Err(mismatch()),
        }
    }

    pub(crate) fn into_block(self) -> Result<Block> {
        match *self.product {
            Product::Decode(result) => result,
            Product::Flush(_) | Product::FlushPart(_) | Product::Compact(_) => Err(mismatch()),
        }
    }

    #[cfg(test)]
    pub(crate) fn flush_bytes(&self) -> Option<Vec<u8>> {
        match &*self.product {
            Product::Flush(Ok(Some(table))) => Some(table.bytes.concat()),
            _ => None,
        }
    }

    fn with_tables(mut self, mut streamed: Vec<TableFile>) -> JobOutput {
        if let Product::Compact(Ok(merged)) = &mut *self.product {
            streamed.append(&mut merged.tables);
            merged.tables = streamed;
        }
        self
    }

    pub(crate) fn into_merged(self) -> Result<Merged> {
        match *self.product {
            Product::Compact(result) => result.map(|merged| *merged),
            Product::Flush(_) | Product::FlushPart(_) | Product::Decode(_) => Err(mismatch()),
        }
    }
}

const STEP_ENTRIES: u64 = 64;
const STEP_BYTES: usize = 64 * 1024;

enum Limit {
    Bounded,
    #[cfg(test)]
    Entries(u64),
    Never,
}

struct Pace {
    limit: Limit,
    entries: u64,
    bytes: usize,
}

impl Pace {
    fn new(limit: Limit) -> Pace {
        Pace {
            limit,
            entries: 0,
            bytes: 0,
        }
    }

    fn bounded() -> Pace {
        Pace::new(Limit::Bounded)
    }

    #[cfg(test)]
    fn entries(entries: u64) -> Pace {
        Pace::new(Limit::Entries(entries.max(1)))
    }

    fn never() -> Pace {
        Pace::new(Limit::Never)
    }

    fn reads_ahead(&self) -> bool {
        !matches!(self.limit, Limit::Never)
    }

    fn spent(&mut self, bytes: usize) -> bool {
        self.entries += 1;
        self.bytes += bytes;
        match self.limit {
            Limit::Never => false,
            #[cfg(test)]
            Limit::Entries(max) => self.entries >= max,
            Limit::Bounded => self.entries >= STEP_ENTRIES || self.bytes >= STEP_BYTES,
        }
    }
}

struct DecodeJob {
    opt: Arc<Options>,
    request: ReadRequest,
    bytes: Bytes,
    verify: bool,
}

impl DecodeJob {
    fn run(&mut self) -> Result<Block> {
        Table::decode_block_with(
            &self.opt,
            self.request,
            std::mem::take(&mut self.bytes),
            self.verify,
            &mut Scratch::default(),
        )
    }
}

struct FlushJob {
    opt: Options,
    mem: Arc<MemTable>,
    builder: Option<TableBuilder<ChunkSink>>,
    first: Option<Vec<u8>>,
    last: Vec<u8>,
}

impl FlushJob {
    fn step(&mut self, pace: &mut Pace) -> Option<Result<Option<TableFile>>> {
        let builder = self.builder.get_or_insert_with(|| {
            TableBuilder::new(self.opt.clone(), ChunkSink::new(self.mem.payload_bytes()))
        });
        let after = (!self.last.is_empty()).then(|| self.last.clone());
        for (key, value) in self.mem.entries_after(after.as_deref()) {
            if self.first.is_none() {
                self.first = Some(key.to_vec());
            }
            self.last.clear();
            self.last.extend_from_slice(key);
            if let Err(e) = builder.add(key, value) {
                return Some(Err(e));
            }
            if pace.spent(key.len() + value.len()) {
                return None;
            }
        }
        let Some(builder) = self.builder.take() else {
            return Some(err(ErrorKind::Internal, "a table builder is not running"));
        };
        let Some(first) = self.first.take() else {
            return Some(Ok(None));
        };
        Some(builder.finish_with_dst().map(|(_, sink)| {
            Some(TableFile {
                smallest: InternalKeyBuf::from_vec(first),
                largest: InternalKeyBuf::from_vec(std::mem::take(&mut self.last)),
                bytes: sink.into_chunks(),
            })
        }))
    }
}

struct FlushPartJob {
    opt: Options,
    cmp: Comparator,
    mem: Arc<MemTable>,
    run: Option<BlockRun>,
    last: Option<Vec<u8>>,
    until: Option<Vec<u8>>,
    hint: usize,
}

impl FlushPartJob {
    fn step(&mut self, pace: &mut Pace) -> Option<Result<Run>> {
        let run = self
            .run
            .get_or_insert_with(|| BlockRun::new(self.opt.clone(), self.hint));
        let mut stopped = false;
        let mut last = None;
        for (key, value) in self.mem.entries_after(self.last.as_deref()) {
            if self
                .until
                .as_deref()
                .is_some_and(|until| self.cmp.cmp(key, until) == Ordering::Greater)
            {
                break;
            }
            last = Some(key);
            if let Err(e) = run.add(key, value) {
                return Some(Err(e));
            }
            if pace.spent(key.len() + value.len()) {
                stopped = true;
                break;
            }
        }
        if let Some(key) = last {
            let held = self.last.get_or_insert_with(Vec::new);
            held.clear();
            held.extend_from_slice(key);
        }
        if stopped {
            return None;
        }
        let run = self.run.take()?;
        Some(run.finish())
    }
}

struct AssembleJob {
    opt: Options,
    size: usize,
    runs: std::vec::IntoIter<Run>,
    table: Option<Assembled>,
}

struct Assembled {
    builder: TableBuilder<ChunkSink>,
    smallest: Vec<u8>,
    largest: Vec<u8>,
}

impl AssembleJob {
    fn new(opt: Options, runs: Vec<Run>) -> AssembleJob {
        AssembleJob {
            opt,
            size: runs.iter().map(Run::size).sum(),
            runs: runs.into_iter(),
            table: None,
        }
    }

    fn step(&mut self) -> Option<Result<Option<TableFile>>> {
        let Some(run) = self.runs.find(|run| run.entries() > 0) else {
            return Some(self.finish());
        };
        let table = self.table.get_or_insert_with(|| Assembled {
            builder: TableBuilder::new(self.opt.clone(), ChunkSink::new(self.size + IO_CHUNK)),
            smallest: run.first_key().to_vec(),
            largest: Vec::new(),
        });
        table.largest.clear();
        table.largest.extend_from_slice(run.last_key());
        table.builder.append_run(run).err().map(Err)
    }

    fn finish(&mut self) -> Result<Option<TableFile>> {
        let Some(table) = self.table.take() else {
            return Ok(None);
        };
        let (_, sink) = table.builder.finish_with_dst()?;
        Ok(Some(TableFile {
            smallest: InternalKeyBuf::from_vec(table.smallest),
            largest: InternalKeyBuf::from_vec(table.largest),
            bytes: sink.into_chunks(),
        }))
    }
}

const READAHEAD: usize = 256 * 1024;
pub(crate) const WINDOWS: usize = 32;

struct Window {
    file: FileNum,
    offset: u64,
    bytes: Bytes,
}

impl Window {
    fn end(&self) -> u64 {
        self.offset + self.bytes.len() as u64
    }

    fn start_of(&self, request: ReadRequest) -> Option<usize> {
        let start = usize::try_from(request.offset.checked_sub(self.offset)?).ok()?;
        (start.checked_add(request.len)? <= self.bytes.len()).then_some(start)
    }
}

fn covers(read: &JobRead, file: FileNum, request: ReadRequest) -> bool {
    match read {
        JobRead::Range {
            file: held,
            request: range,
        } => {
            *held == file
                && range.offset <= request.offset
                && request.offset + request.len as u64 <= range.offset + range.len as u64
        }
        JobRead::Table { .. } => false,
    }
}

fn starts_at(read: &JobRead, file: FileNum, offset: u64) -> bool {
    matches!(read, JobRead::Range { file: held, request } if *held == file && request.offset == offset)
}

struct Source {
    opt: Options,
    tables: FxHashMap<FileNum, Arc<Table>>,
    windows: VecDeque<Window>,
    demand: Option<JobRead>,
    requested: Vec<JobRead>,
    outgoing: Vec<JobRead>,
    prefetch: bool,
    pending: Option<Need>,
    failed: Option<Error>,
    scratch: Scratch,
}

impl Source {
    fn ask(&mut self, read: JobRead) {
        if let JobRead::Range { .. } = read {
            self.requested.push(read);
        }
        self.outgoing.push(read);
    }

    fn held(&self) -> usize {
        self.windows.len() + self.requested.len()
    }

    fn make_room(&mut self) {
        while self.held() >= WINDOWS && !self.windows.is_empty() {
            self.windows.pop_front();
        }
    }

    fn resolve(&mut self, need: &Need) -> Result<Option<Supplied>> {
        match *need {
            Need::Table { file, size } => {
                if let Some(table) = self.tables.get(&file) {
                    return Ok(Some(Supplied::Table(table.clone())));
                }
                let read = JobRead::Table { file, size };
                self.demand = Some(read);
                self.ask(read);
                Ok(None)
            }
            Need::Block {
                file,
                request,
                verify,
            } => {
                let Some(table) = self.tables.get(&file).cloned() else {
                    return Err(mismatch());
                };
                let found = self.windows.iter().find_map(|window| {
                    let start = window.start_of(request)?;
                    (window.file == file).then(|| (window.bytes.clone(), window.offset, start))
                });
                if let Some((bytes, window_offset, start)) = found {
                    let block = table.decode_block_from(
                        request,
                        &bytes,
                        start,
                        verify,
                        &mut self.scratch,
                    )?;
                    self.served(file, request, window_offset, bytes.len(), table.size());
                    return Ok(Some(Supplied::Block(block)));
                }
                if let Some(spliced) = self.splice(file, request) {
                    let block = table.decode_block(request, spliced, verify, &mut self.scratch)?;
                    return Ok(Some(Supplied::Block(block)));
                }
                if let Some(read) = self
                    .requested
                    .iter()
                    .find(|read| covers(read, file, request))
                {
                    self.demand = Some(*read);
                    return Ok(None);
                }
                if let Some(read) = self.tail_request(file, request) {
                    self.demand = Some(read);
                    return Ok(None);
                }
                let start = usize::try_from(request.offset).unwrap_or(usize::MAX);
                let len = READAHEAD
                    .min(table.size().saturating_sub(start))
                    .max(request.len);
                self.make_room();
                let read = JobRead::Range {
                    file,
                    request: ReadRequest {
                        offset: request.offset,
                        len,
                    },
                };
                self.demand = Some(read);
                self.ask(read);
                Ok(None)
            }
        }
    }

    fn stored_block(&self, start: BlockStart) -> Option<StoredBlock> {
        let stored = self.windows.iter().find_map(|window| {
            let from = window
                .start_of(start.request)
                .filter(|_| window.file == start.file)?;
            let to = from.checked_add(start.request.len)?;
            crate::util::coding::slice_within(&window.bytes, from, to)
        })?;
        let kind = *stored.get(stored.len().checked_sub(BLOCK_TRAILER_LEN)?)?;
        let configured = self.opt.compressor.map_or(NO_COMPRESSION, NonZeroU8::get);
        let reusable = kind == configured
            && (self.opt.paranoid_checks || table_block::stored_checksum_matches(&stored));
        reusable.then_some(StoredBlock {
            contents: start.contents,
            stored,
        })
    }

    fn head_window(&self, file: FileNum, request: ReadRequest) -> Option<&Window> {
        self.windows.iter().find(|window| {
            window.file == file && window.offset <= request.offset && request.offset < window.end()
        })
    }

    fn splice(&self, file: FileNum, request: ReadRequest) -> Option<Bytes> {
        let head = self.head_window(file, request)?;
        let tail_start = head.end();
        let end = request.offset.checked_add(request.len as u64)?;
        let tail = self.windows.iter().find(|window| {
            window.file == file && window.offset == tail_start && window.end() >= end
        })?;
        let from = usize::try_from(request.offset - head.offset).ok()?;
        let to = usize::try_from(end - tail.offset).ok()?;
        let mut bytes = Vec::with_capacity(request.len);
        bytes.extend_from_slice(head.bytes.get(from..)?);
        bytes.extend_from_slice(tail.bytes.get(..to)?);
        Some(Bytes::from(bytes))
    }

    fn tail_request(&self, file: FileNum, request: ReadRequest) -> Option<JobRead> {
        let tail_start = self.head_window(file, request)?.end();
        let end = request.offset.checked_add(request.len as u64)?;
        self.requested.iter().copied().find(|read| {
            matches!(read, JobRead::Range { file: held, request: range }
                if *held == file && range.offset == tail_start
                    && range.offset + range.len as u64 >= end)
        })
    }

    fn served(
        &mut self,
        file: FileNum,
        request: ReadRequest,
        window_offset: u64,
        window_len: usize,
        table_size: usize,
    ) {
        self.windows
            .retain(|window| window.file != file || window.end() > request.offset);
        let end = window_offset + window_len as u64;
        let used = request.offset + request.len as u64 - window_offset;
        if !self.prefetch
            || used * 2 < window_len as u64
            || end >= table_size as u64
            || self.held() >= WINDOWS
        {
            return;
        }
        let taken = self
            .windows
            .iter()
            .any(|window| window.file == file && window.offset == end)
            || self.requested.iter().any(|read| starts_at(read, file, end));
        if taken {
            return;
        }
        let remaining = table_size.saturating_sub(usize::try_from(end).unwrap_or(table_size));
        self.ask(JobRead::Range {
            file,
            request: ReadRequest {
                offset: end,
                len: READAHEAD.min(remaining),
            },
        });
    }

    fn supply(&mut self, read: JobRead, data: Result<JobData>) {
        self.requested.retain(|asked| *asked != read);
        let wanted = self.demand == Some(read);
        if wanted {
            self.demand = None;
        }
        match (read, data) {
            (JobRead::Table { file, .. }, Ok(JobData::Table(table)))
                if table.file_num() == file =>
            {
                self.tables.insert(file, table);
            }
            (JobRead::Range { file, request }, Ok(JobData::Bytes(bytes))) => {
                self.windows.push_back(Window {
                    file,
                    offset: request.offset,
                    bytes,
                });
            }
            (_, Err(e)) if wanted => self.failed = Some(e),
            (_, Ok(_)) if wanted => self.failed = Some(mismatch()),
            (_, Err(e)) => tracing::debug!(error = %e, "a compaction read ahead failed"),
            (_, Ok(_)) => {}
        }
    }

    fn drive(&mut self, input: &mut MergingIter, mut poll: Poll) -> bool {
        while let Err(need) = poll {
            let supplied = match self.resolve(&need) {
                Ok(Some(supplied)) => Ok(supplied),
                Ok(None) => {
                    self.pending = Some(need);
                    return false;
                }
                Err(e) => Err(e),
            };
            poll = input.supply(supplied);
        }
        true
    }

    fn resume(&mut self, input: &mut MergingIter) -> bool {
        let Some(need) = self.pending.take() else {
            return true;
        };
        let supplied = match self.failed.take() {
            Some(e) => Err(e),
            None => match self.resolve(&need) {
                Ok(Some(supplied)) => Ok(supplied),
                Ok(None) => {
                    self.demand = None;
                    self.outgoing.clear();
                    Err(Error::new(
                        ErrorKind::Corruption,
                        "a compaction read returned less than was asked for",
                    ))
                }
                Err(e) => Err(e),
            },
        };
        let poll = input.supply(supplied);
        self.drive(input, poll)
    }
}

fn input_iterator(opt: &Options, compaction: &Compaction) -> MergingIter {
    let mut children: Vec<Box<dyn PollIterator + Send + Sync>> = Vec::new();
    let inputs = [
        (compaction.level(), &compaction.inputs().level),
        (compaction.output_level(), &compaction.inputs().next),
    ];
    for (level, files) in inputs {
        if files.is_empty() {
            continue;
        }
        let make = |files| {
            let iter = new_level_iter(files, opt.cmp.clone());
            if opt.paranoid_checks {
                iter.verifying_checksums()
            } else {
                iter
            }
        };
        if level == Level::ZERO {
            for file in files {
                children.push(Box::new(make(vec![file.clone()])));
            }
        } else {
            children.push(Box::new(make(files.clone())));
        }
    }
    let internal = Comparator::internal(opt.cmp.clone());
    MergingIter::new(internal, children)
}

struct OpenOut {
    smallest: InternalKeyBuf,
    largest: InternalKeyBuf,
    builder: TableBuilder<ChunkSink>,
}

struct Outputs {
    opt: Options,
    open: Option<OpenOut>,
    done: VecDeque<TableFile>,
}

impl Outputs {
    fn finish(&mut self) -> Result<()> {
        if let Some(OpenOut {
            smallest,
            largest,
            builder,
        }) = self.open.take()
        {
            let (_, sink) = builder.finish_with_dst()?;
            self.done.push_back(TableFile {
                smallest,
                largest,
                bytes: sink.into_chunks(),
            });
        }
        Ok(())
    }

    fn cut_before(&mut self, key: InternalKey<'_>) -> Result<()> {
        match &mut self.open {
            Some(out) => out.builder.cut_before(key.as_bytes()),
            None => Ok(()),
        }
    }

    fn cut_reusing(&mut self, block: &StoredBlock) -> Result<()> {
        match &mut self.open {
            Some(out) => out.builder.cut_reusing(block),
            None => Ok(()),
        }
    }

    fn add(&mut self, key: InternalKey<'_>, value: &[u8]) -> Result<()> {
        let opt = &self.opt;
        let out = self.open.get_or_insert_with(|| OpenOut {
            smallest: key.to_owned(),
            largest: key.to_owned(),
            builder: TableBuilder::new(opt.clone(), ChunkSink::new(IO_CHUNK)),
        });
        out.largest.assign(key);
        out.builder.add(key.as_bytes(), value)?;
        if out.builder.size_estimate() > self.opt.max_file_size {
            self.finish()?;
        }
        Ok(())
    }
}

enum Merge {
    Paused,
    Waiting,
    Finished,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Resume {
    Fresh,
    Merging,
    Merged,
}

struct Passing {
    block: StoredBlock,
    left: usize,
}

/// The user keys from `start` up to but not including `end`; a missing bound leaves that side
/// open.
#[derive(Clone, Debug, Default)]
pub(crate) struct UserKeyRange {
    pub(crate) start: Option<Vec<u8>>,
    pub(crate) end: Option<Vec<u8>>,
}

struct CompactJob {
    compaction: Arc<Compaction>,
    range: UserKeyRange,
    source: Source,
    input: MergingIter,
    filter: DropFilter,
    passing: Option<Passing>,
    resume: Resume,
    produced: usize,
    cursor: OutputCursor,
    out: Outputs,
}

impl CompactJob {
    fn step(&mut self, pace: &mut Pace) -> Option<Stepped> {
        self.source.prefetch = pace.reads_ahead();
        if self.resume != Resume::Merged {
            match self.merge(pace) {
                Ok(Merge::Finished) => self.resume = Resume::Merged,
                Ok(Merge::Waiting) if self.out.done.is_empty() => return Some(Stepped::Wait),
                Ok(Merge::Paused | Merge::Waiting) => {}
                Err(e) => return Some(Stepped::Done(Product::Compact(Err(e)))),
            }
            if self.source.demand.is_none() && !self.source.outgoing.is_empty() {
                return Some(Stepped::Ahead(std::mem::take(&mut self.source.outgoing)));
            }
        }
        if let Some(table) = self.out.done.pop_front() {
            self.produced += 1;
            return Some(Stepped::Output(table));
        }
        (self.resume == Resume::Merged).then(|| {
            Stepped::Done(Product::Compact(Ok(Box::new(Merged {
                tables: Vec::new(),
                produced: self.produced,
            }))))
        })
    }

    fn merge(&mut self, pace: &mut Pace) -> Result<Merge> {
        if self.source.demand.is_some() {
            return Ok(Merge::Waiting);
        }
        let ready = if self.resume == Resume::Fresh {
            self.resume = Resume::Merging;
            self.input.reset();
            let poll = match &self.range.start {
                Some(start) => {
                    let seek = LookupKey::new(start.as_slice(), SequenceNumber::MAX);
                    self.input.poll_seek(seek.internal_key().as_bytes())
                }
                None => self.input.poll_advance(),
            };
            self.source.drive(&mut self.input, poll)
        } else {
            self.source.resume(&mut self.input)
        };
        if !ready {
            return Ok(Merge::Waiting);
        }
        loop {
            if !self.out.done.is_empty() {
                return Ok(Merge::Paused);
            }
            if !self.input.valid() {
                self.input.status()?;
                self.out.finish()?;
                return Ok(Merge::Finished);
            }
            let Some((key, val)) = self.input.current_entry() else {
                return err(
                    ErrorKind::Internal,
                    "the merging iterator is not on an entry",
                );
            };
            let key = InternalKey::from_bytes(key);
            if let Some(end) = &self.range.end
                && self.source.opt.cmp.cmp(key.user_key().as_bytes(), end) != Ordering::Less
            {
                self.out.finish()?;
                return Ok(Merge::Finished);
            }
            let compaction = &*self.compaction;
            if self.passing.is_none()
                && let Some(start) = self.input.clear_block_start()
            {
                let left = start.entries;
                if let Some(block) = self.source.stored_block(start) {
                    self.out.cut_before(key)?;
                    self.passing = Some(Passing { block, left });
                }
            }
            if self.cursor.should_stop_before(compaction, key) {
                self.out.finish()?;
            }

            let cursor = &mut self.cursor;
            let drop = self.filter.should_drop(&self.source.opt.cmp, key, |ukey| {
                cursor.is_base_level_for(compaction, ukey)
            })?;
            let bytes = key.as_bytes().len() + val.len();
            if !drop {
                self.out.add(key, val)?;
            }
            if let Some(passing) = &mut self.passing {
                passing.left = passing.left.saturating_sub(1);
                if passing.left == 0
                    && let Some(passing) = self.passing.take()
                {
                    self.out.cut_reusing(&passing.block)?;
                }
            }
            let poll = self.input.poll_advance();
            if !self.source.drive(&mut self.input, poll) {
                return Ok(Merge::Waiting);
            }
            if pace.spent(bytes) {
                return Ok(Merge::Paused);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::key_types::ValueType;

    fn mixed_memtable(opt: &Options, count: usize) -> Arc<MemTable> {
        let mut mem = MemTable::new(opt.cmp.clone());
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for i in 0..count {
            let len = 1 + usize::try_from(state % 3000).unwrap();
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let value: Vec<u8> = (0..len)
                .map(|j| {
                    if j % 5 == 0 {
                        state.to_le_bytes()[0]
                    } else {
                        b'v'
                    }
                })
                .collect();
            let kind = if i % 11 == 0 {
                ValueType::TypeDeletion
            } else {
                ValueType::TypeValue
            };
            assert!(mem.add(
                SequenceNumber::of(i as u64 + 1),
                kind,
                format!("key{i:06}").as_bytes(),
                &value,
            ));
        }
        Arc::new(mem)
    }

    fn finished(job: Job) -> JobOutput {
        match job.run() {
            JobReport::Done(output) => output,
            other => panic!("the job did not finish: {other:?}"),
        }
    }

    fn table_of(opt: &Options, file: &TableFile) -> Arc<Table> {
        let bytes = file.bytes.concat();
        let size = bytes.len();
        Table::new(FileNum::of(1), opt.clone(), Bytes::from(bytes), size).unwrap()
    }

    fn contents(table: &Arc<Table>) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut iter = table.iter();
        let mut out = Vec::new();
        while let Some(entry) = iter.next() {
            out.push(entry);
        }
        iter.status().unwrap();
        out
    }

    #[test]
    fn test_a_flush_built_in_parts_reads_back_as_one_built_whole() {
        let opt = Options::default()
            .bloom_filter(10)
            .block_size(4096)
            .flush_parts(4);
        let mem = mixed_memtable(&opt, 3000);
        let whole = finished(Job::flush(opt.clone(), mem.clone()))
            .into_flush()
            .unwrap()
            .unwrap();
        let parts = Job::flush_parts(&opt, &mem, 4);
        assert_eq!(parts.len(), 4);
        let runs: Vec<Run> = parts
            .into_iter()
            .map(|job| finished(job).into_flush_part().unwrap())
            .collect();
        assert!(runs.iter().all(|run| run.entries() > 0));
        let built = finished(Job::assemble(opt.clone(), runs))
            .into_flush()
            .unwrap()
            .unwrap();
        assert_eq!(
            built.smallest.as_key().as_bytes(),
            whole.smallest.as_key().as_bytes()
        );
        assert_eq!(
            built.largest.as_key().as_bytes(),
            whole.largest.as_key().as_bytes()
        );
        let (whole, built) = (table_of(&opt, &whole), table_of(&opt, &built));
        let expected = contents(&whole);
        assert_eq!(expected.len(), 3000);
        assert_eq!(contents(&built), expected);
        for (key, value) in &expected {
            let found = built.get_with(key, |_, v| Some(v.to_vec())).unwrap();
            assert_eq!(found.as_ref(), Some(value));
        }
    }

    #[test]
    fn test_flush_parts_cover_an_empty_or_tiny_memtable() {
        let opt = Options::default();
        let empty = Arc::new(MemTable::new(opt.cmp.clone()));
        let runs: Vec<Run> = Job::flush_parts(&opt, &empty, 4)
            .into_iter()
            .map(|job| finished(job).into_flush_part().unwrap())
            .collect();
        assert!(
            finished(Job::assemble(opt.clone(), runs))
                .into_flush()
                .unwrap()
                .is_none()
        );
        let tiny = mixed_memtable(&opt, 2);
        let jobs = Job::flush_parts(&opt, &tiny, 8);
        assert!(jobs.len() <= 2);
        let runs: Vec<Run> = jobs
            .into_iter()
            .map(|job| finished(job).into_flush_part().unwrap())
            .collect();
        let table = finished(Job::assemble(opt.clone(), runs))
            .into_flush()
            .unwrap()
            .unwrap();
        assert_eq!(contents(&table_of(&opt, &table)).len(), 2);
    }

    fn flush_of_large_values(count: usize) -> Job {
        let opt = Options::default();
        let mut mem = MemTable::new(opt.cmp.clone());
        for i in 0..count {
            assert!(mem.add(
                SequenceNumber::of(i as u64 + 1),
                ValueType::TypeValue,
                format!("key{i:06}").as_bytes(),
                &vec![7u8; 100 * 1024],
            ));
        }
        let mem = Arc::new(mem);
        Job::flush(opt, mem)
    }

    #[test]
    fn test_a_step_stops_after_a_bounded_amount_of_bytes() {
        let mut job = flush_of_large_values(120);
        let mut steps = 0;
        while !matches!(job.step(), JobStep::Done(_)) {
            steps += 1;
            assert!(steps < 1000);
        }
        assert!(steps > 10);
    }

    #[test]
    fn test_jobs_and_their_outputs_can_cross_threads() {
        fn assert_send<T: Send + 'static>() {}
        assert_send::<Job>();
        assert_send::<JobOutput>();
    }

    #[test]
    fn test_stepping_a_spent_job_fails_with_its_own_kind() {
        let opt = Options::default();
        let mem = Arc::new(MemTable::new(opt.cmp.clone()));
        let mut job = Job::flush(opt, mem);
        assert!(matches!(job.step_entries(1), JobStep::Done(_)));
        assert_eq!(job.kind(), JobKind::Flush);
        let JobStep::Done(again) = job.step_entries(1) else {
            panic!("a spent job must answer");
        };
        let Err(status) = again.into_flush() else {
            panic!("a spent job must fail");
        };
        assert_eq!(status.kind(), ErrorKind::InvalidArgument);
    }
}
