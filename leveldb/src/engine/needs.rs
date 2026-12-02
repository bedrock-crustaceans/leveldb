use crate::engine::core::{Core, IterId, OpId, Outbox, Output, Waiting};
use crate::engine::io::{IoDone, IoRequest, IoResult};
use crate::engine::iter::EngineIter;
use crate::engine::sansio::{Need, ReadRequest, Supplied, mismatch};
use crate::engine::sizes::SizesOp;
use crate::engine::work::{Job, JobData, JobOutput, WorkId};
use crate::options::{NUM_NON_TABLE_CACHE_FILES, Options, ReadOptions};
use crate::table::block::Block;
use crate::table::table_open::{Opening, TableOpen};
use crate::table::table_reader::Table;
use crate::util::cache::Cache;
use crate::util::error::{Error, Result};
use crate::util::types::FileNum;
use crate::versions::filename::ParsedName;
use crate::versions::get::GetOp;
use crate::versions::version::Version;

use rustc_hash::FxHashMap;
use std::sync::Arc;

#[derive(Clone, Copy)]
pub(super) enum Waiter {
    Get(OpId),
    Iter(IterId),
    Sizes(OpId),
    Work(WorkId),
}

pub(super) enum Awaited {
    Ready(Supplied),
    Parked,
}

pub(super) struct TableOpening {
    open: TableOpen,
    size: usize,
    waiters: Vec<Waiter>,
}

pub(super) struct BlockReading {
    request: ReadRequest,
    verify: bool,
    fill: bool,
    waiters: Vec<Waiter>,
    unverified_waiters: Vec<Waiter>,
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

/// The table files the engine holds a reading handle for, one LRU slot per file. A slot holds the
/// parsed table once the open has finished, so a parsed table always has a handle, a use of
/// either refreshes the slot, and eviction drops both and closes the handle. Reads of a
/// compaction's input window never refresh a resident slot, so a long compaction does not push
/// the tables that gets and iterators use out of the cache; a table it has to open takes a slot
/// like any other open, since every open handle must be counted and closed.
pub(super) struct Reads {
    tables: Cache<FileNum, Option<Arc<Table>>>,
    pub(super) block_stats: BlockCacheStats,
    decoding: Arc<Options>,
    blocks: Cache<(FileNum, u64), Block>,
    opening: FxHashMap<FileNum, TableOpening>,
    reading: FxHashMap<(FileNum, u64), BlockReading>,
    decode_jobs: FxHashMap<WorkId, (FileNum, u64)>,
    pub(super) gets: FxHashMap<OpId, (GetOp, Arc<Version>, ReadOptions)>,
    pub(super) iters: FxHashMap<IterId, EngineIter>,
    pub(super) sizes: FxHashMap<OpId, SizesOp>,
    pub(super) next_iter: u64,
}

pub(super) fn table_slots(opt: &Options) -> usize {
    opt.max_open_files
        .saturating_sub(NUM_NON_TABLE_CACHE_FILES)
        .max(1)
}

impl Reads {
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
            ox.issue(Waiting::Ignore, IoRequest::Close(ParsedName::Table(file)));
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
                ox.issue(
                    Waiting::Ignore,
                    IoRequest::Close(ParsedName::Table(evicted)),
                );
            });
            ox.issue(
                Waiting::TableOpen(file),
                IoRequest::Open(ParsedName::Table(file)),
            );
        }
        ox.issue(
            waiting,
            IoRequest::Read {
                file: ParsedName::Table(file),
                offset: request.offset,
                len: request.len,
            },
        );
    }

    pub(super) fn new(opt: &Options) -> Reads {
        let table_slots = table_slots(opt);
        Reads {
            tables: Cache::new(table_slots),
            block_stats: BlockCacheStats::default(),
            decoding: Arc::new(Table::internal_options(opt.clone())),
            blocks: Cache::segmented(opt.block_cache_capacity),
            opening: FxHashMap::default(),
            reading: FxHashMap::default(),
            decode_jobs: FxHashMap::default(),
            gets: FxHashMap::default(),
            iters: FxHashMap::default(),
            sizes: FxHashMap::default(),
            next_iter: 0,
        }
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
        match *need {
            Need::Table { file, size } => {
                if let Some(opening) = self.reads.opening.get_mut(&file) {
                    opening.waiters.push(waiter);
                    return Ok(());
                }
                let open = TableOpen::start(self.reads.decoding.clone(), size)?;
                let request = open.request();
                self.reads.opening.insert(
                    file,
                    TableOpening {
                        open,
                        size,
                        waiters: vec![waiter],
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
                if let Some(reading) = self.reads.reading.get_mut(&key) {
                    if verify && !reading.verify && reading.work.is_some() {
                        reading.unverified_waiters.push(waiter);
                    } else {
                        reading.waiters.push(waiter);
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
                        waiters: vec![waiter],
                        unverified_waiters: Vec::new(),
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
            self.drop_iterator(ox, id, e.clone());
        }
        self.collect_obsolete(ox);
    }

    fn fail_waiters(&mut self, ox: &mut Outbox, waiters: Vec<Waiter>, e: &Error) {
        for waiter in waiters {
            match waiter {
                Waiter::Get(id) => {
                    if self.reads.gets.remove(&id).is_some() {
                        ox.respond(id, Err(e.clone()));
                    }
                }
                Waiter::Iter(iter) => self.fail_iter_step(ox, iter, e),
                Waiter::Sizes(op) => self.fail_sizes(ox, op, e),
                Waiter::Work(id) => self.work_table_done(ox, id, Err(e.clone())),
            }
        }
    }

    fn resume(&mut self, ox: &mut Outbox, waiter: Waiter, supplied: Result<Supplied>) {
        match waiter {
            Waiter::Get(id) => self.resume_get(ox, id, supplied),
            Waiter::Iter(id) => self.resume_iter(ox, id, supplied),
            Waiter::Sizes(op) => self.resume_sizes(ox, op, supplied),
            Waiter::Work(id) => {
                let data = match supplied {
                    Ok(Supplied::Table(table)) => Ok(JobData::Table(table)),
                    Ok(_) => Err(mismatch()),
                    Err(e) => Err(e),
                };
                self.work_table_done(ox, id, data);
            }
        }
    }

    pub(super) fn open_failed(&mut self, ox: &mut Outbox, file: FileNum, e: &Error) {
        self.reads.tables.remove(&file);
        for (_, waiting) in ox.gate.open_failed(ParsedName::Table(file)) {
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
        let data = match result {
            Ok(IoDone::Data(data)) => Ok(data),
            Ok(_) => Err(mismatch()),
            Err(e) => Err(e),
        };
        match open.supply(data) {
            Err(e) => self.fail_waiters(ox, waiters, &e),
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
                let table = Table::from_open(file, self.reads.decoding.clone(), size, meta, None);
                self.reads.tables.replace(&file, Some(table.clone()));
                for waiter in waiters {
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
        let bytes = match result {
            Ok(IoDone::Data(bytes)) => bytes,
            Ok(_) => return self.block_decoded(ox, key, reading, Err(mismatch())),
            Err(e) => return self.block_decoded(ox, key, reading, Err(e)),
        };
        let (request, verify) = (reading.request, reading.verify);
        if !Table::is_costly_decode(&self.reads.decoding, request, &bytes, verify) {
            let block = Table::decode_block_with(&self.reads.decoding, request, bytes, verify);
            return self.block_decoded(ox, key, reading, block);
        }
        let id = WorkId(ox.next_work);
        ox.next_work += 1;
        let job = Job::decode(self.reads.decoding.clone(), request, bytes, verify);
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
            mut waiters,
            unverified_waiters,
            ..
        } = reading;
        match block {
            Ok(block) => {
                if fill {
                    self.reads.blocks.insert(&key, block.clone(), block.len());
                }
                for waiter in waiters {
                    self.resume(ox, waiter, Ok(Supplied::Block(block.clone())));
                }
                if !unverified_waiters.is_empty() {
                    self.reads.reading.insert(
                        key,
                        BlockReading {
                            request,
                            verify: true,
                            fill,
                            waiters: unverified_waiters,
                            unverified_waiters: Vec::new(),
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
            }
            Err(e) => {
                waiters.extend(unverified_waiters);
                self.fail_waiters(ox, waiters, &e);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::core::{Engine, Input, OpId, Output, Request, Response};
    use crate::engine::driver::{MemHost, call, get, open, opts, put};
    use crate::engine::io::IoRequest;
    use crate::engine::write_batch::WriteBatch;
    use crate::options::Options;
    use crate::util::error::{ErrorKind, Result};
    use crate::versions::filename::ParsedName;

    fn small_buffer() -> Options {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        opt
    }

    fn key(i: usize) -> Vec<u8> {
        format!("key{i:05}").into_bytes()
    }

    fn flushed(driver: &mut MemHost, engine: &mut Engine, count: usize) {
        for i in 0..count {
            call(driver, engine, i as u64, put(&key(i), &[b'v'; 64])).unwrap();
        }
        assert!(engine.level_file_count() >= 1);
    }

    fn cold(driver: &mut MemHost, count: usize) -> Engine {
        let mut engine = open(driver, small_buffer());
        flushed(driver, &mut engine, count);
        drop(engine);
        driver.locked = false;
        open(driver, small_buffer())
    }

    fn ask(engine: &mut Engine, driver: &mut MemHost, id: u64, i: usize) -> (Response, usize) {
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(id), get(&key(i))),
        );
        let mut reads = 0;
        let mut value = None;
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(io, request) => {
                    if matches!(request, IoRequest::Read { .. }) {
                        reads += 1;
                    }
                    let result = driver.execute_for_test(request);
                    engine.handle(std::time::Instant::now(), Input::Completed(io, result));
                }
                Output::Done(_, result) => value = Some(result),
                Output::Ready(_) | Output::Work(..) | Output::Abandon(_) => {}
            }
        }
        (value.expect("the get completed").unwrap(), reads)
    }

    #[test]
    fn test_a_table_used_through_its_parsed_form_keeps_its_handle_in_the_cache() {
        let mut opt = small_buffer();
        opt.max_open_files = crate::options::NUM_NON_TABLE_CACHE_FILES + 2;
        opt.block_size = 256;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt.clone());
        flushed(&mut driver, &mut engine, 600);
        drop(engine);
        driver.locked = false;
        let mut engine = open(&mut driver, opt);
        let tables = engine.level_file_count();
        assert!(tables >= 4, "{tables} tables");
        let (hot, cold_a, cold_b) = (0, 250, 500);
        ask(&mut engine, &mut driver, 1, hot);
        ask(&mut engine, &mut driver, 2, cold_a);
        ask(&mut engine, &mut driver, 3, hot);
        ask(&mut engine, &mut driver, 4, cold_b);
        let opens = driver.opens;
        let (_, reads) = ask(&mut engine, &mut driver, 5, hot + 20);
        assert_eq!(reads, 1, "a block of the hot table is read");
        assert_eq!(driver.opens, opens, "the hot table was reopened");
    }

    #[test]
    fn test_cold_gets_read_the_table_and_then_hit_the_caches() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        let (value, first) = ask(&mut engine, &mut driver, 1, 0);
        assert_eq!(value, Response::Value(Some(vec![b'v'; 64])));
        assert_eq!(first, 2, "the table tail and a data block");
        let (value, again) = ask(&mut engine, &mut driver, 2, 0);
        assert_eq!(value, Response::Value(Some(vec![b'v'; 64])));
        assert_eq!(again, 0, "the second get is served from the caches");
        let (value, _) = ask(&mut engine, &mut driver, 3, 100_000);
        assert_eq!(value, Response::Value(None));
    }

    fn answers(outputs: &[Output], id: u64) -> Vec<&Result<Response>> {
        outputs
            .iter()
            .filter_map(|output| match output {
                Output::Done(op, result) if *op == OpId(id) => Some(result),
                _ => None,
            })
            .collect()
    }

    fn is_cancelled(result: &Result<Response>) -> bool {
        matches!(result, Err(e) if e.kind() == ErrorKind::Cancelled)
    }

    #[test]
    fn test_cancelling_a_get_in_flight_answers_it_once_and_drops_its_result() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        driver.defer = true;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), get(&key(0))),
        );
        let mut outputs = driver.run(&mut engine);
        assert!(!driver.deferred.is_empty());
        assert_eq!(answers(&outputs, 1).len(), 0);
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), Request::Cancel(OpId(1))),
        );
        outputs.extend(driver.run(&mut engine));
        outputs.extend(driver.complete_all_deferred(&mut engine));
        let first = answers(&outputs, 1);
        assert_eq!(first.len(), 1);
        assert!(is_cancelled(first[0]));
        assert_eq!(
            answers(&outputs, 2).pop().unwrap().as_ref().unwrap(),
            &Response::Cancelled
        );
        driver.defer = false;
        assert_eq!(
            call(&mut driver, &mut engine, 3, get(&key(0))).unwrap(),
            Response::Value(Some(vec![b'v'; 64]))
        );
    }

    #[test]
    fn test_cancelling_an_approximate_sizes_request_in_flight_answers_it_once() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        driver.defer = true;
        let ranges = vec![(key(0), key(100))];
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), Request::ApproximateSizes(ranges)),
        );
        let mut outputs = driver.run(&mut engine);
        assert!(!driver.deferred.is_empty());
        assert_eq!(answers(&outputs, 1).len(), 0);
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), Request::Cancel(OpId(1))),
        );
        outputs.extend(driver.run(&mut engine));
        outputs.extend(driver.complete_all_deferred(&mut engine));
        let first = answers(&outputs, 1);
        assert_eq!(first.len(), 1);
        assert!(is_cancelled(first[0]));
        driver.defer = false;
        let ranges = vec![(key(0), key(100))];
        assert!(matches!(
            call(
                &mut driver,
                &mut engine,
                3,
                Request::ApproximateSizes(ranges)
            ),
            Ok(Response::Sizes(_))
        ));
    }

    #[test]
    fn test_cancelling_a_get_whose_read_then_fails_answers_it_once() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        driver.defer = true;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), get(&key(0))),
        );
        let mut outputs = driver.run(&mut engine);
        assert!(!driver.deferred.is_empty());
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), Request::Cancel(OpId(1))),
        );
        outputs.extend(driver.run(&mut engine));
        driver
            .files
            .retain(|file, _| !matches!(file, ParsedName::Table(_)));
        outputs.extend(driver.complete_all_deferred(&mut engine));
        let first = answers(&outputs, 1);
        assert_eq!(first.len(), 1);
        assert!(is_cancelled(first[0]));
    }

    #[test]
    fn test_cancelling_an_iterator_step_in_flight_answers_it_once_and_closes_the_iterator() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        let iter = match call(
            &mut driver,
            &mut engine,
            1,
            Request::NewIterator {
                lower: None,
                upper: None,
                snapshot: None,
                options: crate::ReadOptions::default(),
            },
        )
        .unwrap()
        {
            Response::Iterator(id) => id,
            other => panic!("unexpected {other:?}"),
        };
        driver.defer = true;
        let step = Request::Iter {
            id: iter,
            step: crate::engine::IterStep::SeekFirst,
        };
        engine.handle(std::time::Instant::now(), Input::Request(OpId(2), step));
        let mut outputs = driver.run(&mut engine);
        assert!(!driver.deferred.is_empty());
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(3), Request::Cancel(OpId(2))),
        );
        outputs.extend(driver.run(&mut engine));
        outputs.extend(driver.complete_all_deferred(&mut engine));
        let step_answers = answers(&outputs, 2);
        assert_eq!(step_answers.len(), 1);
        assert!(is_cancelled(step_answers[0]));
        driver.defer = false;
        let next = Request::Iter {
            id: iter,
            step: crate::engine::IterStep::Next {
                max_entries: 1,
                max_bytes: 1,
            },
        };
        let err = call(&mut driver, &mut engine, 4, next).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    }

    #[test]
    fn test_cancelling_a_read_parked_behind_a_write_answers_it_once() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        driver.defer = true;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), put(b"k", b"v")),
        );
        let waiting = Request::Get {
            key: b"k".to_vec(),
            snapshot: None,
            options: crate::ReadOptions {
                wait_for_pending_writes: true,
                ..crate::ReadOptions::default()
            },
        };
        engine.handle(std::time::Instant::now(), Input::Request(OpId(2), waiting));
        let mut outputs = driver.run(&mut engine);
        assert_eq!(answers(&outputs, 2).len(), 0);
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(3), Request::Cancel(OpId(2))),
        );
        outputs.extend(driver.run(&mut engine));
        outputs.extend(driver.complete_all_deferred(&mut engine));
        let read_answers = answers(&outputs, 2);
        assert_eq!(read_answers.len(), 1);
        assert!(is_cancelled(read_answers[0]));
        assert!(answers(&outputs, 1)[0].is_ok());
        assert!(answers(&outputs, 3)[0].is_ok());
    }

    #[test]
    fn test_cancelling_an_unknown_or_finished_operation_only_acknowledges() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"k", b"v")).unwrap();
        for target in [1, 99] {
            assert_eq!(
                call(&mut driver, &mut engine, 10, Request::Cancel(OpId(target))).unwrap(),
                Response::Cancelled
            );
        }
    }

    fn block_cache(engine: &mut Engine, driver: &mut MemHost) -> String {
        match call(
            driver,
            engine,
            900,
            Request::Property("leveldb.block-cache".into()),
        )
        .unwrap()
        {
            Response::Property(Some(text)) => text,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn cache_usage(engine: &mut Engine, driver: &mut MemHost) -> usize {
        let text = block_cache(engine, driver);
        let usage = text.split("usage ").nth(1).unwrap();
        usage.split(' ').next().unwrap().parse().unwrap()
    }

    #[test]
    fn test_block_cache_property_counts_hits_and_misses() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        let capacity = small_buffer().block_cache_capacity;
        let text = block_cache(&mut engine, &mut driver);
        assert!(text.starts_with("hits 0 misses 0 hit-rate 0.0% "), "{text}");
        ask(&mut engine, &mut driver, 1, 0);
        let text = block_cache(&mut engine, &mut driver);
        assert!(text.starts_with("hits 0 misses 1 hit-rate 0.0% "), "{text}");
        ask(&mut engine, &mut driver, 2, 0);
        let text = block_cache(&mut engine, &mut driver);
        assert!(
            text.starts_with("hits 1 misses 1 hit-rate 50.0% "),
            "{text}"
        );
        assert!(text.ends_with(&format!("capacity {capacity}")), "{text}");
    }

    #[test]
    fn test_compaction_reads_do_not_fill_the_block_cache() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 400);
        assert_eq!(cache_usage(&mut engine, &mut driver), 0);
        let request = Request::CompactRange {
            from: None,
            to: None,
        };
        call(&mut driver, &mut engine, 1, request).unwrap();
        assert_eq!(cache_usage(&mut engine, &mut driver), 0);
        ask(&mut engine, &mut driver, 2, 0);
        assert!(cache_usage(&mut engine, &mut driver) > 0);
    }

    #[test]
    fn test_reads_without_fill_cache_leave_the_block_cache_empty() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        let request = Request::Get {
            key: key(0),
            snapshot: None,
            options: crate::ReadOptions {
                fill_cache: false,
                ..crate::ReadOptions::default()
            },
        };
        assert_eq!(
            call(&mut driver, &mut engine, 1, request).unwrap(),
            Response::Value(Some(vec![b'v'; 64]))
        );
        assert_eq!(cache_usage(&mut engine, &mut driver), 0);
        ask(&mut engine, &mut driver, 2, 0);
        assert!(cache_usage(&mut engine, &mut driver) > 0);
    }

    #[test]
    fn test_concurrent_gets_for_the_same_block_share_one_read() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        for id in 0..4_u64 {
            engine.handle(
                std::time::Instant::now(),
                Input::Request(OpId(id), get(&key(0))),
            );
        }
        let mut data_reads = 0;
        let mut answers = 0;
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(io, request) => {
                    if matches!(request, IoRequest::Read { .. }) {
                        data_reads += 1;
                    }
                    let result = driver.execute_for_test(request);
                    engine.handle(std::time::Instant::now(), Input::Completed(io, result));
                }
                Output::Done(_, result) => {
                    assert_eq!(result.unwrap(), Response::Value(Some(vec![b'v'; 64])));
                    answers += 1;
                }
                Output::Ready(_) | Output::Work(..) | Output::Abandon(_) => {}
            }
        }
        assert_eq!(answers, 4);
        assert!(
            data_reads <= 6,
            "one open and one block read, not one per get: {data_reads}"
        );
    }

    #[test]
    fn test_a_failed_open_fails_the_waiting_reads_without_a_read_or_a_close() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        driver
            .files
            .retain(|file, _| !matches!(file, ParsedName::Table(_)));
        for id in 0..3_u64 {
            engine.handle(
                std::time::Instant::now(),
                Input::Request(OpId(id), get(&key(0))),
            );
        }
        let mut failures = 0;
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(io, request) => {
                    assert!(!matches!(request, IoRequest::Read { .. }), "{request:?}");
                    assert!(!matches!(request, IoRequest::Close(_)), "{request:?}");
                    let result = driver.execute_for_test(request);
                    engine.handle(std::time::Instant::now(), Input::Completed(io, result));
                }
                Output::Done(_, result) => {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
                    failures += 1;
                }
                Output::Ready(_) | Output::Work(..) | Output::Abandon(_) => {}
            }
        }
        assert_eq!(failures, 3);
        assert!(
            driver
                .open
                .iter()
                .all(|file| !matches!(file, ParsedName::Table(_)))
        );
        call(&mut driver, &mut engine, 9, Request::Close { flush: false }).unwrap();
    }

    #[test]
    fn test_newer_memtable_entries_shadow_older_table_entries() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        call(&mut driver, &mut engine, 1, put(&key(0), b"new")).unwrap();
        let mut batch = WriteBatch::new();
        batch.delete(&key(1));
        let delete = Request::Write { batch, sync: false };
        call(&mut driver, &mut engine, 2, delete).unwrap();
        assert_eq!(
            call(&mut driver, &mut engine, 3, get(&key(0))).unwrap(),
            Response::Value(Some(b"new".to_vec()))
        );
        assert_eq!(
            call(&mut driver, &mut engine, 4, get(&key(1))).unwrap(),
            Response::Value(None)
        );
        assert_eq!(
            call(&mut driver, &mut engine, 5, get(&key(2))).unwrap(),
            Response::Value(Some(vec![b'v'; 64]))
        );
    }

    #[test]
    fn test_a_failed_table_read_fails_the_get_and_a_later_get_succeeds() {
        let mut driver = MemHost::new();
        let mut engine = cold(&mut driver, 200);
        let tables: Vec<_> = driver
            .files
            .keys()
            .filter(|f| matches!(f, ParsedName::Table(_)))
            .copied()
            .collect();
        let saved: Vec<_> = tables
            .iter()
            .map(|t| (*t, driver.files.remove(t).unwrap()))
            .collect();
        let failed = call(&mut driver, &mut engine, 1, get(&key(0)));
        assert_eq!(failed.err().map(|e| e.kind()), Some(ErrorKind::NotFound));
        driver.files.extend(saved);
        assert_eq!(
            call(&mut driver, &mut engine, 2, get(&key(0))).unwrap(),
            Response::Value(Some(vec![b'v'; 64]))
        );
    }

    fn snappy(limit: usize) -> Options {
        let mut opt = small_buffer();
        opt.compressor = Some(crate::util::compressor::SnappyCompressor::ID);
        opt.inline_decode_limit = limit;
        opt
    }

    fn cold_with(driver: &mut MemHost, opt: &Options, count: usize) -> Engine {
        let mut engine = open(driver, opt.clone());
        flushed(driver, &mut engine, count);
        drop(engine);
        driver.locked = false;
        open(driver, opt.clone())
    }

    struct Pumped {
        jobs: Vec<(crate::engine::WorkId, crate::engine::Job)>,
        abandoned: Vec<crate::engine::WorkId>,
        done: Vec<(OpId, Result<Response>)>,
    }

    fn pump(engine: &mut Engine, driver: &mut MemHost, pumped: &mut Pumped) {
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(io, request) => {
                    let result = driver.execute_for_test(request);
                    engine.handle(std::time::Instant::now(), Input::Completed(io, result));
                }
                Output::Work(id, job) => pumped.jobs.push((id, job)),
                Output::Abandon(id) => pumped.abandoned.push(id),
                Output::Done(op, result) => pumped.done.push((op, result)),
                Output::Ready(_) => {}
            }
        }
    }

    fn pumped() -> Pumped {
        Pumped {
            jobs: Vec::new(),
            abandoned: Vec::new(),
            done: Vec::new(),
        }
    }

    fn ask_all(engine: &mut Engine, ids: std::ops::Range<u64>) {
        for id in ids {
            engine.handle(
                std::time::Instant::now(),
                Input::Request(OpId(id), get(&key(0))),
            );
        }
    }

    fn run_jobs(engine: &mut Engine, driver: &mut MemHost, pumped: &mut Pumped) {
        for (id, job) in std::mem::take(&mut pumped.jobs) {
            engine.handle(std::time::Instant::now(), Input::Work(id, job.run()));
        }
        pump(engine, driver, pumped);
    }

    #[test]
    fn test_a_get_on_a_compressed_block_above_the_limit_is_decoded_by_a_job() {
        let mut driver = MemHost::new();
        let mut engine = cold_with(&mut driver, &snappy(0), 200);
        let mut out = pumped();
        ask_all(&mut engine, 1..2);
        pump(&mut engine, &mut driver, &mut out);
        assert_eq!(out.jobs.len(), 1);
        assert_eq!(out.jobs[0].1.kind(), crate::engine::JobKind::Decode);
        assert_eq!(out.done.len(), 0);
        run_jobs(&mut engine, &mut driver, &mut out);
        assert_eq!(out.done.len(), 1);
        assert_eq!(
            out.done.pop().unwrap().1.unwrap(),
            Response::Value(Some(vec![b'v'; 64]))
        );
        let hit = call(&mut driver, &mut engine, 5, get(&key(0))).unwrap();
        assert_eq!(hit, Response::Value(Some(vec![b'v'; 64])));
    }

    #[test]
    fn test_a_get_on_a_block_below_the_limit_is_decoded_inline() {
        let mut driver = MemHost::new();
        let mut engine = cold_with(&mut driver, &snappy(1 << 20), 200);
        let mut out = pumped();
        ask_all(&mut engine, 1..2);
        pump(&mut engine, &mut driver, &mut out);
        assert!(out.jobs.is_empty());
        assert_eq!(out.done.len(), 1);
        assert!(out.done[0].1.is_ok());
    }

    #[test]
    fn test_an_uncompressed_block_without_verification_is_decoded_inline() {
        let mut driver = MemHost::new();
        let mut opt = small_buffer();
        opt.inline_decode_limit = 0;
        opt.verify_checksums = false;
        let mut engine = cold_with(&mut driver, &opt, 200);
        let mut out = pumped();
        ask_all(&mut engine, 1..2);
        pump(&mut engine, &mut driver, &mut out);
        assert!(out.jobs.is_empty());
        assert_eq!(out.done.len(), 1);
    }

    #[test]
    fn test_concurrent_gets_for_the_same_block_share_one_decode() {
        let mut driver = MemHost::new();
        let mut engine = cold_with(&mut driver, &snappy(0), 200);
        let mut out = pumped();
        ask_all(&mut engine, 1..5);
        pump(&mut engine, &mut driver, &mut out);
        assert_eq!(out.jobs.len(), 1);
        run_jobs(&mut engine, &mut driver, &mut out);
        assert!(out.jobs.is_empty());
        assert_eq!(out.done.len(), 4);
        for (_, result) in out.done {
            assert_eq!(result.unwrap(), Response::Value(Some(vec![b'v'; 64])));
        }
    }

    #[test]
    fn test_a_checksum_failure_in_a_decode_job_reports_corruption_and_is_not_cached() {
        let mut driver = MemHost::new();
        let mut opt = small_buffer();
        opt.inline_decode_limit = 0;
        let mut engine = cold_with(&mut driver, &opt, 200);
        let flip = |driver: &mut MemHost| {
            for (file, bytes) in &mut driver.files {
                if matches!(file, ParsedName::Table(_)) {
                    bytes[0] ^= 0xff;
                }
            }
        };
        flip(&mut driver);
        let mut out = pumped();
        ask_all(&mut engine, 1..3);
        pump(&mut engine, &mut driver, &mut out);
        assert_eq!(out.jobs.len(), 1);
        run_jobs(&mut engine, &mut driver, &mut out);
        assert_eq!(out.done.len(), 2);
        for (_, result) in out.done.drain(..) {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Corruption);
        }
        flip(&mut driver);
        ask_all(&mut engine, 3..4);
        pump(&mut engine, &mut driver, &mut out);
        assert_eq!(out.jobs.len(), 1, "the failed block was not cached");
        run_jobs(&mut engine, &mut driver, &mut out);
        assert_eq!(
            out.done.pop().unwrap().1.unwrap(),
            Response::Value(Some(vec![b'v'; 64]))
        );
    }

    #[test]
    fn test_a_decode_job_without_fill_cache_leaves_the_block_cache_empty() {
        let mut driver = MemHost::new();
        let mut engine = cold_with(&mut driver, &snappy(0), 200);
        let mut out = pumped();
        let request = Request::Get {
            key: key(0),
            snapshot: None,
            options: crate::ReadOptions {
                fill_cache: false,
                ..crate::ReadOptions::default()
            },
        };
        engine.handle(std::time::Instant::now(), Input::Request(OpId(1), request));
        pump(&mut engine, &mut driver, &mut out);
        run_jobs(&mut engine, &mut driver, &mut out);
        assert!(out.done.pop().unwrap().1.is_ok());
        assert_eq!(cache_usage(&mut engine, &mut driver), 0);
    }

    #[test]
    fn test_closing_with_a_decode_in_flight_abandons_the_job_and_fails_the_get() {
        let mut driver = MemHost::new();
        let mut engine = cold_with(&mut driver, &snappy(0), 200);
        let mut out = pumped();
        ask_all(&mut engine, 1..2);
        pump(&mut engine, &mut driver, &mut out);
        let (id, job) = out.jobs.pop().unwrap();
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(9), Request::Close { flush: false }),
        );
        pump(&mut engine, &mut driver, &mut out);
        assert_eq!(out.abandoned, vec![id]);
        let get_result = out.done.iter().find(|(op, _)| *op == OpId(1)).unwrap();
        assert_eq!(get_result.1.as_ref().unwrap_err().kind(), ErrorKind::Closed);
        engine.handle(std::time::Instant::now(), Input::Work(id, job.run()));
        pump(&mut engine, &mut driver, &mut out);
        assert_eq!(out.done.iter().filter(|(op, _)| *op == OpId(1)).count(), 1);
        assert!(out.done.iter().any(|(op, r)| *op == OpId(9) && r.is_ok()));
    }

    #[test]
    fn test_a_verifying_get_joining_an_unverified_decode_gets_corruption_alone() {
        let mut driver = MemHost::new();
        let mut opt = snappy(0);
        opt.verify_checksums = false;
        let mut engine = cold_with(&mut driver, &opt, 200);
        let mut last_read = None;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(100), get(&key(0))),
        );
        let mut probe = pumped();
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(io, request) => {
                    if let IoRequest::Read { file, offset, len } = &request {
                        last_read = Some((*file, offset + *len as u64 - 1));
                    }
                    let result = driver.execute_for_test(request);
                    engine.handle(std::time::Instant::now(), Input::Completed(io, result));
                }
                Output::Work(id, job) => probe.jobs.push((id, job)),
                _ => {}
            }
        }
        drop(engine);
        driver.locked = false;
        let (file, at) = last_read.unwrap();
        driver.files.get_mut(&file).unwrap()[usize::try_from(at).unwrap()] ^= 0xff;
        let mut engine = open(&mut driver, opt);
        let mut out = pumped();
        ask_all(&mut engine, 1..2);
        pump(&mut engine, &mut driver, &mut out);
        assert_eq!(out.jobs.len(), 1);
        let request = Request::Get {
            key: key(0),
            snapshot: None,
            options: crate::ReadOptions {
                verify_checksums: true,
                ..crate::ReadOptions::default()
            },
        };
        engine.handle(std::time::Instant::now(), Input::Request(OpId(2), request));
        pump(&mut engine, &mut driver, &mut out);
        assert_eq!(
            out.jobs.len(),
            1,
            "the verifying get did not join the decode"
        );
        for _ in 0..4 {
            run_jobs(&mut engine, &mut driver, &mut out);
        }
        assert_eq!(out.done.len(), 2);
        let first = out.done.iter().find(|(op, _)| *op == OpId(1)).unwrap();
        assert!(first.1.is_ok());
        let second = out.done.iter().find(|(op, _)| *op == OpId(2)).unwrap();
        assert_eq!(second.1.as_ref().unwrap_err().kind(), ErrorKind::Corruption);
    }
}
