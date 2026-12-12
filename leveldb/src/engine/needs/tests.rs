use crate::engine::Time;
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
    engine.handle(Time::ZERO, Input::Request(OpId(id), get(&key(i))));
    let mut reads = 0;
    let mut value = None;
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(io, request, _) => {
                if matches!(request, IoRequest::Read { .. }) {
                    reads += 1;
                }
                let result = driver.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(io, result));
            }
            Output::Done(_, result) => value = Some(result),
            Output::Continue => engine.handle(Time::ZERO, Input::Continue),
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
    engine.handle(Time::ZERO, Input::Request(OpId(1), get(&key(0))));
    let mut outputs = driver.run(&mut engine);
    assert!(!driver.deferred.is_empty());
    assert_eq!(answers(&outputs, 1).len(), 0);
    engine.handle(
        Time::ZERO,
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
        Time::ZERO,
        Input::Request(OpId(1), Request::ApproximateSizes(ranges)),
    );
    let mut outputs = driver.run(&mut engine);
    assert!(!driver.deferred.is_empty());
    assert_eq!(answers(&outputs, 1).len(), 0);
    engine.handle(
        Time::ZERO,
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
    engine.handle(Time::ZERO, Input::Request(OpId(1), get(&key(0))));
    let mut outputs = driver.run(&mut engine);
    assert!(!driver.deferred.is_empty());
    engine.handle(
        Time::ZERO,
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

fn iterator_of(driver: &mut MemHost, engine: &mut Engine) -> crate::engine::IterId {
    let request = Request::NewIterator {
        bounds: crate::cursor::Bounds::all(),
        snapshot: None,
        options: crate::ReadOptions::default(),
    };
    match call(driver, engine, 1, request).unwrap() {
        Response::Iterator(id) => id,
        other => panic!("unexpected {other:?}"),
    }
}

fn next_one(id: crate::engine::IterId) -> Request {
    Request::Iter {
        id,
        step: crate::engine::IterStep::Next {
            max_entries: 1,
            max_bytes: 1,
        },
    }
}

#[test]
fn test_cancelling_an_iterator_step_leaves_the_step_and_the_iterator_alone() {
    let mut driver = MemHost::new();
    let mut engine = cold(&mut driver, 200);
    let iter = iterator_of(&mut driver, &mut engine);
    driver.defer = true;
    let step = Request::Iter {
        id: iter,
        step: crate::engine::IterStep::SeekFirst,
    };
    engine.handle(Time::ZERO, Input::Request(OpId(2), step));
    let mut outputs = driver.run(&mut engine);
    assert!(!driver.deferred.is_empty());
    engine.handle(
        Time::ZERO,
        Input::Request(OpId(3), Request::Cancel(OpId(2))),
    );
    outputs.extend(driver.run(&mut engine));
    outputs.extend(driver.complete_all_deferred(&mut engine));
    let step_answers = answers(&outputs, 2);
    assert_eq!(step_answers.len(), 1);
    assert!(step_answers[0].is_ok(), "{:?}", step_answers[0]);
    driver.defer = false;
    assert!(call(&mut driver, &mut engine, 4, next_one(iter)).is_ok());
}

#[test]
fn test_steps_sent_while_one_is_in_flight_run_in_order() {
    let mut driver = MemHost::new();
    let mut engine = cold(&mut driver, 200);
    let iter = iterator_of(&mut driver, &mut engine);
    driver.defer = true;
    let seek = Request::Iter {
        id: iter,
        step: crate::engine::IterStep::SeekFirst,
    };
    engine.handle(Time::ZERO, Input::Request(OpId(2), seek));
    engine.handle(Time::ZERO, Input::Request(OpId(3), next_one(iter)));
    engine.handle(Time::ZERO, Input::Request(OpId(4), next_one(iter)));
    let mut outputs = driver.run(&mut engine);
    outputs.extend(driver.complete_all_deferred(&mut engine));
    let order: Vec<u64> = outputs
        .iter()
        .filter_map(|o| match o {
            Output::Done(op, Ok(Response::Entry(_) | Response::Entries(_))) => Some(op.0),
            _ => None,
        })
        .collect();
    assert_eq!(order, [2, 3, 4], "{outputs:?}");
}

#[test]
fn test_cancelling_a_read_parked_behind_a_write_answers_it_once() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    driver.defer = true;
    engine.handle(Time::ZERO, Input::Request(OpId(1), put(b"k", b"v")));
    let waiting = Request::Get {
        key: b"k".to_vec(),
        snapshot: None,
        options: crate::ReadOptions {
            wait_for_pending_writes: true,
            ..crate::ReadOptions::default()
        },
    };
    engine.handle(Time::ZERO, Input::Request(OpId(2), waiting));
    let mut outputs = driver.run(&mut engine);
    assert_eq!(answers(&outputs, 2).len(), 0);
    engine.handle(
        Time::ZERO,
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
        engine.handle(Time::ZERO, Input::Request(OpId(id), get(&key(0))));
    }
    let mut data_reads = 0;
    let mut answers = 0;
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(io, request, _) => {
                if matches!(request, IoRequest::Read { .. }) {
                    data_reads += 1;
                }
                let result = driver.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(io, result));
            }
            Output::Done(_, result) => {
                assert_eq!(result.unwrap(), Response::Value(Some(vec![b'v'; 64])));
                answers += 1;
            }
            Output::Continue => engine.handle(Time::ZERO, Input::Continue),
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
        engine.handle(Time::ZERO, Input::Request(OpId(id), get(&key(0))));
    }
    let mut failures = 0;
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(io, request, _) => {
                assert!(!matches!(request, IoRequest::Read { .. }), "{request:?}");
                assert!(!matches!(request, IoRequest::Close(_)), "{request:?}");
                let result = driver.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(io, result));
            }
            Output::Done(_, result) => {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
                failures += 1;
            }
            Output::Continue => engine.handle(Time::ZERO, Input::Continue),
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
    opt.write_compressor = Some(std::sync::Arc::new(
        crate::util::compressor::SnappyCompressor,
    ));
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
            Output::Io(io, request, _) => {
                let result = driver.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(io, result));
            }
            Output::Work(id, job) => pumped.jobs.push((id, job)),
            Output::Abandon(id) => pumped.abandoned.push(id),
            Output::Done(op, result) => pumped.done.push((op, result)),
            Output::Continue => engine.handle(Time::ZERO, Input::Continue),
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
        engine.handle(Time::ZERO, Input::Request(OpId(id), get(&key(0))));
    }
}

fn run_jobs(engine: &mut Engine, driver: &mut MemHost, pumped: &mut Pumped) {
    for (id, job) in std::mem::take(&mut pumped.jobs) {
        engine.handle(Time::ZERO, Input::Work(id, job.run()));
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
    engine.handle(Time::ZERO, Input::Request(OpId(1), request));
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
        Time::ZERO,
        Input::Request(OpId(9), Request::Close { flush: false }),
    );
    pump(&mut engine, &mut driver, &mut out);
    assert_eq!(out.abandoned, vec![id]);
    let get_result = out.done.iter().find(|(op, _)| *op == OpId(1)).unwrap();
    assert_eq!(get_result.1.as_ref().unwrap_err().kind(), ErrorKind::Closed);
    engine.handle(Time::ZERO, Input::Work(id, job.run()));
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
    engine.handle(Time::ZERO, Input::Request(OpId(100), get(&key(0))));
    let mut probe = pumped();
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(io, request, _) => {
                if let IoRequest::Read { file, offset, len } = &request {
                    last_read = Some((*file, offset + *len as u64 - 1));
                }
                let result = driver.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(io, result));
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
    engine.handle(Time::ZERO, Input::Request(OpId(2), request));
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
