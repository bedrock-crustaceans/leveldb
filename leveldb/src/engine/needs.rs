use crate::engine::core::{Core, IterId, OpId, Output};
use crate::engine::io::FileId;
use crate::engine::io::{IoDone, IoRequest, IoResult};
use crate::engine::iter::EngineIter;
use crate::engine::outbox::{Outbox, Waiting};
use crate::engine::sizes::SizesOp;
use crate::engine::work::{Job, JobData, JobOutput, WorkId};
use crate::options::{NUM_NON_TABLE_CACHE_FILES, Options, ReadOptions};
use crate::table::block::Block;
use crate::table::table_open::{Opening, TableOpen};
use crate::table::table_options::TableOptions;
use crate::table::table_reader::Table;
use crate::util::cache::Cache;
use crate::util::compressor::Scratch;
use crate::util::error::mismatch;
use crate::util::error::{Error, Result};
use crate::util::poll_cursor::{Need, ReadRequest, Supplied};
use crate::util::types::FileNum;
use crate::versions::get::GetOp;
use crate::versions::version::Version;

use rustc_hash::FxHashMap;
use std::sync::Arc;

const MIN_WAITERS_TO_PRUNE: usize = 32;

#[derive(Clone, Copy)]
pub(super) enum Waiter {
    Get(OpId, ReadId),
    Iter(IterId),
    Sizes(OpId, ReadId),
    Work(WorkId, FileNum),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct ReadId(u64);

pub(super) struct PendingGet {
    pub(super) id: ReadId,
    pub(super) get: GetOp,
    pub(super) version: Arc<Version>,
    pub(super) read: ReadOptions,
}

pub(super) enum Awaited {
    Ready(Supplied),
    Parked,
}

/// The requests waiting for one read. Those that ended without it are dropped each time the list
/// doubles, so a read that takes long does not collect them.
#[derive(Default)]
struct Waiters {
    list: Vec<Waiter>,
    prune_at: usize,
}

impl Waiters {
    fn of(waiter: Waiter) -> Waiters {
        Waiters {
            list: vec![waiter],
            prune_at: MIN_WAITERS_TO_PRUNE,
        }
    }

    fn push(&mut self, waiter: Waiter, is_waiting: impl Fn(&Waiter) -> bool) {
        if self.list.len() >= self.prune_at.max(MIN_WAITERS_TO_PRUNE) {
            self.list.retain(is_waiting);
            self.prune_at = self.list.len() * 2;
        }
        self.list.push(waiter);
    }
}

pub(super) struct TableOpening {
    open: TableOpen,
    size: usize,
    waiters: Waiters,
}

pub(super) struct BlockReading {
    request: ReadRequest,
    verify: bool,
    fill: bool,
    waiters: Waiters,
    unverified_waiters: Waiters,
    work: Option<WorkId>,
}

#[derive(Default, Clone, Copy)]
pub(super) struct BlockCacheStats {
    pub(super) hits: u64,
    pub(super) misses: u64,
    pub(super) hit_bytes: u64,
    pub(super) miss_bytes: u64,
}

impl BlockCacheStats {
    fn hit(&mut self, bytes: usize) {
        self.hits += 1;
        self.hit_bytes += bytes as u64;
    }

    fn miss(&mut self, bytes: usize) {
        self.misses += 1;
        self.miss_bytes += bytes as u64;
    }
}

pub(super) struct Reads {
    tables: Cache<FileNum, Option<Arc<Table>>>,
    pub(super) block_stats: BlockCacheStats,
    pub(super) table_opt: Arc<TableOptions>,
    scratch: Scratch,
    blocks: Cache<(FileNum, u64), Block>,
    opening: FxHashMap<FileNum, TableOpening>,
    reading: FxHashMap<(FileNum, u64), BlockReading>,
    decode_jobs: FxHashMap<WorkId, (FileNum, u64)>,
    pub(super) gets: FxHashMap<OpId, PendingGet>,
    pub(super) iters: FxHashMap<IterId, EngineIter>,
    pub(super) sizes: FxHashMap<OpId, SizesOp>,
    pub(super) next_iter: u64,
    next_read: u64,
}

pub(super) fn table_slots(opt: &Options) -> usize {
    opt.max_open_files
        .saturating_sub(NUM_NON_TABLE_CACHE_FILES)
        .max(1)
}

impl Reads {
    pub(super) fn new(opt: &Options, table_opt: Arc<TableOptions>) -> Reads {
        let table_slots = table_slots(opt);
        Reads {
            tables: Cache::new(table_slots),
            block_stats: BlockCacheStats::default(),
            table_opt,
            scratch: Scratch::default(),
            blocks: Cache::segmented(opt.block_cache_capacity),
            opening: FxHashMap::default(),
            reading: FxHashMap::default(),
            decode_jobs: FxHashMap::default(),
            gets: FxHashMap::default(),
            iters: FxHashMap::default(),
            sizes: FxHashMap::default(),
            next_iter: 0,
            next_read: 0,
        }
    }

    pub(super) fn next_read_id(&mut self) -> ReadId {
        self.next_read += 1;
        ReadId(self.next_read)
    }

    pub(super) fn take_get(&mut self, op: OpId, id: ReadId) -> Option<PendingGet> {
        if self.gets.get(&op)?.id == id {
            self.gets.remove(&op)
        } else {
            None
        }
    }

    pub(super) fn is_live(&self, op: OpId) -> bool {
        self.gets.contains_key(&op) || self.sizes.contains_key(&op)
    }

    pub(super) fn has_decode_job(&self, id: WorkId) -> bool {
        self.decode_jobs.contains_key(&id)
    }

    pub(super) fn block_usage(&self) -> usize {
        self.blocks.usage()
    }

    pub(super) fn block_capacity(&self) -> usize {
        self.blocks.cap()
    }

    pub(super) fn forget_table(&mut self, ox: &mut Outbox, file: FileNum) {
        if self.tables.remove(&file).is_some() {
            ox.issue(Waiting::Ignore, IoRequest::Close(FileId::Table(file)));
        }
    }

    pub(super) fn read_table(
        &mut self,
        ox: &mut Outbox,
        waiting: Waiting,
        file: FileNum,
        request: ReadRequest,
        refresh: bool,
    ) {
        let resident = if refresh {
            self.tables.get(&file).is_some()
        } else {
            self.tables.peek(&file).is_some()
        };
        if !resident {
            self.tables.insert_evicting(&file, None, 1, |evicted| {
                ox.issue(Waiting::Ignore, IoRequest::Close(FileId::Table(evicted)));
            });
            ox.issue(
                Waiting::TableOpen(file),
                IoRequest::Open(FileId::Table(file)),
            );
        }
        ox.issue(
            waiting,
            IoRequest::Read {
                file: FileId::Table(file),
                offset: request.offset,
                len: request.len,
            },
        );
    }
}

impl Core {
    pub(super) fn satisfy(&mut self, need: &Need) -> Option<Supplied> {
        match need {
            Need::Table { file, .. } => self.reads.tables.get(file).flatten().map(Supplied::Table),
            Need::Block { file, request, .. } => {
                let key = (*file, request.offset);
                let block = self.reads.blocks.get(&key);
                match &block {
                    Some(block) => self.reads.block_stats.hit(block.len()),
                    None => self.reads.block_stats.miss(request.len),
                }
                block.map(Supplied::Block)
            }
        }
    }

    pub(super) fn await_need(
        &mut self,
        ox: &mut Outbox,
        waiter: Waiter,
        need: &Need,
        read: ReadOptions,
    ) -> Result<Awaited> {
        if let Some(supplied) = self.satisfy(need) {
            return Ok(Awaited::Ready(supplied));
        }
        self.request_need(ox, waiter, need, read)?;
        Ok(Awaited::Parked)
    }

    fn request_need(
        &mut self,
        ox: &mut Outbox,
        waiter: Waiter,
        need: &Need,
        read: ReadOptions,
    ) -> Result<()> {
        let Reads {
            gets,
            iters,
            sizes,
            opening,
            reading,
            ..
        } = &mut self.reads;
        let is_waiting = |waiter: &Waiter| match waiter {
            Waiter::Get(op, id) => gets.get(op).is_some_and(|get| get.id == *id),
            Waiter::Iter(id) => iters.contains_key(id),
            Waiter::Sizes(op, id) => sizes.get(op).is_some_and(|sizes| sizes.id == *id),
            Waiter::Work(..) => true,
        };
        match *need {
            Need::Table { file, size } => {
                if let Some(opening) = opening.get_mut(&file) {
                    opening.waiters.push(waiter, is_waiting);
                    return Ok(());
                }
                let open = TableOpen::start(self.reads.table_opt.clone(), size)?;
                let request = open.request();
                self.reads.opening.insert(
                    file,
                    TableOpening {
                        open,
                        size,
                        waiters: Waiters::of(waiter),
                    },
                );
                self.reads
                    .read_table(ox, Waiting::TableRead(file), file, request, true);
            }
            Need::Block {
                file,
                request,
                verify,
            } => {
                let key = (file, request.offset);
                let verify = verify || read.verify_checksums;
                if let Some(reading) = reading.get_mut(&key) {
                    if verify && !reading.verify && reading.work.is_some() {
                        reading.unverified_waiters.push(waiter, is_waiting);
                    } else {
                        reading.waiters.push(waiter, is_waiting);
                        reading.verify |= verify;
                    }
                    reading.fill |= read.fill_cache;
                    return Ok(());
                }
                self.reads.reading.insert(
                    key,
                    BlockReading {
                        request,
                        verify,
                        fill: read.fill_cache,
                        waiters: Waiters::of(waiter),
                        unverified_waiters: Waiters::default(),
                        work: None,
                    },
                );
                self.reads.read_table(
                    ox,
                    Waiting::BlockRead(file, request.offset),
                    file,
                    request,
                    true,
                );
            }
        }
        Ok(())
    }

    pub(super) fn fail_reads(&mut self, ox: &mut Outbox, e: &Error) {
        let reads = &mut self.reads;
        let mut ops: Vec<OpId> = reads.gets.drain().map(|(op, _)| op).collect();
        ops.extend(reads.sizes.drain().map(|(op, _)| op));
        reads.opening.clear();
        reads.reading.clear();
        for (id, _) in reads.decode_jobs.drain() {
            ox.out.push_back(Output::Abandon(id));
        }
        for op in ops {
            ox.respond(op, Err(e.clone()));
        }
        let iters: Vec<IterId> = self.reads.iters.keys().copied().collect();
        for id in iters {
            self.drop_iterator(ox, id, e);
        }
    }

    fn fail_waiters(
        &mut self,
        ox: &mut Outbox,
        waiters: impl IntoIterator<Item = Waiter>,
        e: &Error,
    ) {
        for waiter in waiters {
            match waiter {
                Waiter::Get(op, id) => {
                    if self.reads.take_get(op, id).is_some() {
                        ox.respond(op, Err(e.clone()));
                    }
                }
                Waiter::Iter(iter) => {
                    self.fail_iter_step(ox, iter, e);
                    self.run_iter_steps(ox, iter);
                }
                Waiter::Sizes(op, id) => self.fail_sizes(ox, op, id, e),
                Waiter::Work(id, file) => self.work_table_done(ox, id, file, Err(e.clone())),
            }
        }
    }

    fn resume(&mut self, ox: &mut Outbox, waiter: Waiter, supplied: Result<Supplied>) {
        match waiter {
            Waiter::Get(op, id) => self.resume_get(ox, op, id, supplied),
            Waiter::Iter(id) => self.resume_iter(ox, id, supplied),
            Waiter::Sizes(op, id) => self.resume_sizes(ox, op, id, supplied),
            Waiter::Work(id, file) => {
                let data = match supplied {
                    Ok(Supplied::Table(table)) => Ok(JobData::Table(table)),
                    Ok(_) => Err(mismatch()),
                    Err(e) => Err(e),
                };
                self.work_table_done(ox, id, file, data);
            }
        }
    }

    pub(super) fn open_failed(&mut self, ox: &mut Outbox, file: FileNum, e: &Error) {
        let (cancelled, reopened) = ox.gate.open_failed(FileId::Table(file));
        if !reopened {
            self.reads.tables.remove(&file);
        }
        for (_, waiting) in cancelled {
            match waiting {
                Waiting::TableRead(file) if self.closing.is_none() => {
                    self.table_read_done(ox, file, Err(e.clone()));
                }
                Waiting::BlockRead(file, offset) if self.closing.is_none() => {
                    self.block_read_done(ox, file, offset, Err(e.clone()));
                }
                Waiting::WorkRead(work, file, offset) => {
                    self.work_read_done(ox, work, file, offset, Err(e.clone()));
                }
                _ => {}
            }
        }
    }

    pub(super) fn table_read_done(&mut self, ox: &mut Outbox, file: FileNum, result: IoResult) {
        let Some(opening) = self.reads.opening.remove(&file) else {
            return;
        };
        let TableOpening {
            open,
            size,
            waiters,
        } = opening;
        let data = result.and_then(IoDone::into_data);
        match open.supply(data) {
            Err(e) => self.fail_waiters(ox, waiters.list, &e),
            Ok(Opening::Pending(next)) => {
                let request = next.request();
                self.reads.opening.insert(
                    file,
                    TableOpening {
                        open: next,
                        size,
                        waiters,
                    },
                );
                self.reads
                    .read_table(ox, Waiting::TableRead(file), file, request, true);
            }
            Ok(Opening::Done(meta)) => {
                let table = Table::from_open(file, self.reads.table_opt.clone(), size, meta, None);
                self.reads.tables.replace(&file, Some(table.clone()));
                for waiter in waiters.list {
                    self.resume(ox, waiter, Ok(Supplied::Table(table.clone())));
                }
            }
        }
    }

    pub(super) fn block_read_done(
        &mut self,
        ox: &mut Outbox,
        file: FileNum,
        offset: u64,
        result: IoResult,
    ) {
        let key = (file, offset);
        let Some(mut reading) = self.reads.reading.remove(&key) else {
            return;
        };
        let bytes = match result.and_then(IoDone::into_data) {
            Ok(bytes) => bytes,
            Err(e) => return self.block_decoded(ox, key, reading, Err(e)),
        };
        let (request, verify) = (reading.request, reading.verify);
        if !self.reads.table_opt.is_costly(request, &bytes, verify) {
            let block =
                self.reads
                    .table_opt
                    .decode(request, bytes, verify, &mut self.reads.scratch);
            return self.block_decoded(ox, key, reading, block);
        }
        let id = ox.next_work_id();
        let job = Job::decode(self.reads.table_opt.clone(), request, bytes, verify);
        ox.out.push_back(Output::Work(id, job));
        reading.work = Some(id);
        self.reads.decode_jobs.insert(id, key);
        self.reads.reading.insert(key, reading);
    }

    pub(super) fn decode_done(
        &mut self,
        ox: &mut Outbox,
        id: WorkId,
        output: JobOutput,
    ) -> Option<JobOutput> {
        let Some(key) = self.reads.decode_jobs.remove(&id) else {
            return Some(output);
        };
        if let Some(reading) = self.reads.reading.remove(&key) {
            self.block_decoded(ox, key, reading, output.into_block());
        }
        None
    }

    fn block_decoded(
        &mut self,
        ox: &mut Outbox,
        key: (FileNum, u64),
        reading: BlockReading,
        block: Result<Block>,
    ) {
        let BlockReading {
            request,
            fill,
            waiters,
            unverified_waiters,
            ..
        } = reading;
        match block {
            Ok(block) => {
                if fill {
                    self.reads.blocks.insert(&key, block.clone(), block.len());
                }
                if !unverified_waiters.list.is_empty() {
                    self.reads.reading.insert(
                        key,
                        BlockReading {
                            request,
                            verify: true,
                            fill,
                            waiters: unverified_waiters,
                            unverified_waiters: Waiters::default(),
                            work: None,
                        },
                    );
                    self.reads.read_table(
                        ox,
                        Waiting::BlockRead(key.0, key.1),
                        key.0,
                        request,
                        true,
                    );
                }
                for waiter in waiters.list {
                    self.resume(ox, waiter, Ok(Supplied::Block(block.clone())));
                }
            }
            Err(e) => {
                let waiters = waiters.list.into_iter().chain(unverified_waiters.list);
                self.fail_waiters(ox, waiters, &e);
            }
        }
    }
}

#[cfg(test)]
mod tests;
