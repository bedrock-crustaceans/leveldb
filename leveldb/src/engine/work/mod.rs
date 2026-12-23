use crate::engine::drop_filter::DropFilter;
use crate::engine::io::Chunks;
use crate::engine::memtable::MemTable;
use crate::options::Options;
use crate::table::block::Block;
use crate::table::table_builder::Run;
use crate::table::table_options::TableOptions;
use crate::table::table_reader::Table;
use crate::util::compressor::Scratch;
use crate::util::error::mismatch;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::key_types::InternalKeyBuf;
use crate::util::poll_cursor::ReadRequest;
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::compaction::{Compaction, OutputSplitter};
use bytes::Bytes;
use rustc_hash::FxHashMap;

use std::collections::VecDeque;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

mod compact;
mod decode;
mod flush;
mod source;
#[cfg(test)]
mod tests;

pub(crate) use self::compact::UserKeyRange;
use self::compact::{CompactJob, Outputs, Resume, input_iterator};
use self::decode::DecodeJob;
use self::flush::{AssembleJob, FlushJob, FlushPartJob};
use self::source::Source;
#[cfg(test)]
pub(crate) use self::source::WINDOWS;

/// Identifies a [`Job`] so its result can be matched to it. The engine assigns the ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WorkId(pub u64);

/// What a [`Job`] does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum JobKind {
    /// Builds a table from a frozen memtable. Writers wait for it once the next memtable is full.
    Flush,
    /// Merges tables into new ones. Nothing waits for it unless level 0 is crowded.
    Compaction,
    /// Verifies and decompresses one table block that requests wait for. It finishes in one step
    /// and is the most urgent kind.
    Decode,
}

/// What a slice of a [`Job`] found.
///
/// This enum is exhaustive on purpose: a host has to handle every variant.
#[derive(Debug)]
pub enum JobStep {
    /// The job has more to do; call [`Job::step`] again.
    More,
    /// A compaction needs part of an input table, or gives the engine a chance to write the tables
    /// it streamed. Forward the job as [`JobReport::Wait`] under its id and stop stepping it. The
    /// engine hands the job out again under the same id with
    /// [`Output::Work`](crate::engine::Output::Work) once the data is in and few enough tables wait
    /// to be written.
    Wait,
    /// Forward the report to the engine under the job's id, in production order, and keep stepping
    /// unless it is [`JobReport::Done`]. It is never [`JobReport::Wait`].
    Report(JobReport),
}

/// What a [`Job`] hands to the engine, passed as [`Input::Work`](crate::engine::Input::Work). It is
/// a streamed table, a request for data or the final output. Runners that move results across
/// threads carry it together with the job's [`WorkId`].
#[derive(Debug)]
pub enum JobReport {
    /// A finished compaction table. The job keeps merging.
    Output(TableOutput),
    /// The job waits for the engine, see [`JobStep::Wait`].
    Wait(Job),
    /// Input ranges a compaction wants soon. The engine reads them and gives them to the job the
    /// next time it waits. The job keeps merging.
    ReadAhead(ReadAhead),
    /// The job's final output. It ends the job.
    Done(JobOutput),
}

impl JobReport {
    /// Whether this report ends the job.
    #[must_use]
    pub fn is_done(&self) -> bool {
        matches!(self, JobReport::Done(_))
    }
}

/// Input ranges a compaction [`Job`] wants before it next needs them, passed to the engine as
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

/// A table a compaction [`Job`] finished while it keeps merging, passed to the engine as
/// [`JobReport::Output`]. The engine starts writing it at once.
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

/// CPU-heavy work the engine hands out with [`Output::Work`](crate::engine::Output::Work).
///
/// A job owns everything it needs and touches no engine state, so it can run anywhere: in slices
/// on the calling thread with [`step`](Job::step), or on another thread with [`run`](Job::run).
/// Feed the result back as [`Input::Work`](crate::engine::Input::Work) under the job's id.
///
/// A compaction job streams its output tables as [`JobReport::Output`] and reads its input a range
/// at a time. When it needs more it returns [`JobStep::Wait`] and goes back to the engine until
/// the data is in. It also does so after streaming two tables, so tables are not merged much faster
/// than they are written. After using about half of a range it asks for the next with
/// [`JobReport::ReadAhead`] without stopping. A job holds or has requested at most 8 MiB of input
/// ranges at a time.
///
/// A decode job verifies and decompresses a table block that requests wait for. It finishes in one
/// step.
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

    pub(crate) fn flush(table_opt: Arc<TableOptions>, mem: Arc<MemTable>) -> Job {
        Job {
            kind: Kind::Flush(Box::new(FlushJob {
                table_opt,
                mem,
                builder: None,
                first: None,
                last: Vec::new(),
            })),
            held: Vec::new(),
        }
    }

    /// Jobs that build one flush's table in up to `parts` stretches of about equal size, to run
    /// concurrently. Each answers with a [`Run`] for [`Job::assemble`].
    pub(crate) fn flush_parts(
        table_opt: &Arc<TableOptions>,
        mem: &Arc<MemTable>,
        parts: usize,
    ) -> Vec<Job> {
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
                    table_opt: table_opt.clone(),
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

    pub(crate) fn assemble(table_opt: Arc<TableOptions>, runs: Vec<Run>) -> Job {
        Job {
            kind: Kind::Assemble(Box::new(AssembleJob::new(table_opt, runs))),
            held: Vec::new(),
        }
    }

    pub(crate) fn decode(
        table_opt: Arc<TableOptions>,
        request: ReadRequest,
        bytes: Bytes,
        verify: bool,
    ) -> Job {
        Job {
            kind: Kind::Decode(Box::new(DecodeJob {
                table_opt,
                request,
                bytes,
                verify,
            })),
            held: Vec::new(),
        }
    }

    /// A job merging the entries of `compaction` whose user keys lie in `range`.
    pub(crate) fn compact(
        opt: Arc<Options>,
        table_opt: Arc<TableOptions>,
        compaction: Arc<Compaction>,
        smallest_seq: SequenceNumber,
        range: UserKeyRange,
    ) -> Job {
        let input = input_iterator(&opt, &compaction);
        let (paranoid_checks, max_file_size) = (opt.paranoid_checks, opt.max_file_size);
        Job {
            kind: Kind::Compact(Box::new(CompactJob {
                compaction,
                range,
                source: Source {
                    opt,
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
                filter: DropFilter::new(smallest_seq, paranoid_checks),
                passing: None,
                resume: Resume::Fresh,
                produced: 0,
                streamed: 0,
                cursor: OutputSplitter::default(),
                out: Outputs {
                    max_file_size,
                    table_opt,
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
            Kind::Compact(job) => {
                job.streamed = 0;
                Wants {
                    blocking: job.source.demand,
                    reads: std::mem::take(&mut job.source.outgoing),
                }
            }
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

    /// Does one bounded unit of work, at most 64 entries or 64 KiB of keys and values.
    ///
    /// Returns [`JobStep::More`] if the job is not done, [`JobStep::Wait`] if it needs data, or
    /// [`JobStep::Report`] with something for the engine. A host that wants a time budget loops over
    /// it with its own clock.
    ///
    /// Do not step a job after it reported [`JobReport::Done`]. A spent job answers it again with an
    /// `InvalidArgument` failure.
    pub fn step(&mut self) -> JobStep {
        self.step_paced(Pace::bounded())
    }

    #[cfg(test)]
    pub(crate) fn step_entries(&mut self, entries: u64) -> JobStep {
        self.step_paced(Pace::entries(entries))
    }

    fn step_paced(&mut self, mut pace: Pace) -> JobStep {
        let stepped = catch_unwind(AssertUnwindSafe(|| match &mut self.kind {
            Kind::Flush(job) => job
                .step(&mut pace)
                .map(|result| Stepped::Done(result.map(Product::Flush))),
            Kind::FlushPart(job) => job
                .step(&mut pace)
                .map(|result| Stepped::Done(result.map(Product::FlushPart))),
            Kind::Assemble(job) => job
                .step()
                .map(|result| Stepped::Done(result.map(Product::Flush))),
            Kind::Compact(job) => job.step(&mut pace),
            Kind::Decode(job) => Some(Stepped::Done(job.run().map(Product::Decode))),
            Kind::Spent(_) => Some(Stepped::Done(Err(Error::new(
                ErrorKind::InvalidArgument,
                "the job already finished",
            )))),
        }));
        let stepped = stepped.unwrap_or_else(|_| {
            Some(Stepped::Done(Err(Error::new(
                ErrorKind::Internal,
                "the job panicked",
            ))))
        });
        match stepped {
            None => JobStep::More,
            Some(Stepped::Output(file)) => JobStep::Report(JobReport::Output(TableOutput { file })),
            Some(Stepped::Wait) => JobStep::Wait,
            Some(Stepped::Ahead(reads)) => {
                JobStep::Report(JobReport::ReadAhead(ReadAhead { reads }))
            }
            Some(Stepped::Done(result)) => {
                self.kind = Kind::Spent(self.kind());
                JobStep::Report(JobReport::Done(JobOutput {
                    result: Box::new(result),
                }))
            }
        }
    }

    /// Runs the job until it is done, needs data or has produced a compaction output table.
    ///
    /// After a table the job comes back as [`JobReport::Wait`] so the engine can write the table
    /// and hand the job back. Passing the report to [`Input::Work`](crate::engine::Input::Work) is
    /// all a caller needs to do. It may switch between `run` and [`step`](Job::step) on one job.
    #[must_use]
    pub fn run(mut self) -> JobReport {
        loop {
            match self.step_paced(Pace::never()) {
                JobStep::More | JobStep::Report(JobReport::ReadAhead(_)) => {}
                JobStep::Report(JobReport::Output(table)) => {
                    self.held.push(table.into_file());
                    return JobReport::Wait(self);
                }
                JobStep::Wait | JobStep::Report(JobReport::Wait(_)) => {
                    return JobReport::Wait(self);
                }
                JobStep::Report(JobReport::Done(output)) => {
                    return JobReport::Done(output.with_tables(std::mem::take(&mut self.held)));
                }
            }
        }
    }
}

/// The result of a finished [`Job`], passed to the engine with
/// [`Input::Work`](crate::engine::Input::Work). Failures travel inside it.
pub struct JobOutput {
    result: Box<Result<Product>>,
}

impl fmt::Debug for JobOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let outcome = if self.result.is_ok() { "ok" } else { "failed" };
        f.debug_struct("JobOutput")
            .field("outcome", &outcome)
            .finish()
    }
}

enum Stepped {
    Output(TableFile),
    Wait,
    Ahead(Vec<JobRead>),
    Done(Result<Product>),
}

enum Product {
    Flush(Option<TableFile>),
    FlushPart(Run),
    Compact(Box<Merged>),
    Decode(Block),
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
    pub(crate) fn failing(status: Error) -> JobOutput {
        JobOutput {
            result: Box::new(Err(status)),
        }
    }

    pub(crate) fn into_flush(self) -> Result<Option<TableFile>> {
        match *self.result {
            Ok(Product::Flush(table)) => Ok(table),
            Ok(_) => Err(mismatch()),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn into_flush_part(self) -> Result<Run> {
        match *self.result {
            Ok(Product::FlushPart(run)) => Ok(run),
            Ok(_) => Err(mismatch()),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn into_block(self) -> Result<Block> {
        match *self.result {
            Ok(Product::Decode(block)) => Ok(block),
            Ok(_) => Err(mismatch()),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn into_merged(self) -> Result<Merged> {
        match *self.result {
            Ok(Product::Compact(merged)) => Ok(*merged),
            Ok(_) => Err(mismatch()),
            Err(e) => Err(e),
        }
    }

    #[cfg(test)]
    pub(crate) fn flush_bytes(&self) -> Option<Vec<u8>> {
        match &*self.result {
            Ok(Product::Flush(Some(table))) => Some(table.bytes.concat()),
            _ => None,
        }
    }

    fn with_tables(mut self, mut streamed: Vec<TableFile>) -> JobOutput {
        if let Ok(Product::Compact(merged)) = &mut *self.result {
            streamed.append(&mut merged.tables);
            merged.tables = streamed;
        }
        self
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
