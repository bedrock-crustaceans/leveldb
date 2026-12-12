use super::*;
use crate::engine::Time;
use crate::engine::core::{Input, OpId, Output, Request, Response};
use crate::engine::driver::{MemHost, call, get, open, opts, put};
use crate::engine::work::{JobKind, JobReport};
use crate::options;
use crate::options::Options;
use crate::table::table_reader::Table;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::key_types::InternalKeyBuf;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;

fn small_buffer() -> Options {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    opt
}

fn table_entries(bytes: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let file = Bytes::copy_from_slice(bytes);
    let table = Table::new(FileNum::of(1), options::for_test(), file, bytes.len()).unwrap();
    let mut iter = table.iter();
    let mut out = Vec::new();
    while iter.step_forward() {
        out.push(iter.entry_to_vecs().unwrap());
    }
    out
}

fn user_key(internal: &[u8]) -> Vec<u8> {
    InternalKeyBuf::from_vec(internal.to_vec())
        .as_key()
        .user_key()
        .as_bytes()
        .to_vec()
}

fn tables(driver: &MemHost) -> Vec<Vec<u8>> {
    driver
        .files
        .iter()
        .filter(|(file, _)| matches!(file, ParsedName::Table(_)))
        .map(|(_, bytes)| bytes.clone())
        .collect()
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

#[test]
fn test_flush_appends_a_large_table_in_chunks_and_writes_the_same_bytes() {
    let mut opt = opts();
    opt.sync_each_chunk = true;
    check_large_table_chunks(opt);
}

#[test]
fn test_flush_appends_a_large_table_in_chunks_without_syncing_each_chunk() {
    check_large_table_chunks(opts());
}

fn check_large_table_chunks(opt: Options) {
    use crate::engine::io::IO_CHUNK;
    let mut driver = MemHost::new();
    driver.hold = Some(JobKind::Flush);
    let mut engine = open(&mut driver, opt);
    let mut state = 7_u32;
    for i in 0..40 {
        let value: Vec<u8> = (0..20_000)
            .map(|_| {
                state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                u8::try_from(state >> 24).unwrap()
            })
            .collect();
        engine.handle(
            Time::ZERO,
            Input::Request(OpId(i), put(&key(usize::try_from(i).unwrap()), &value)),
        );
        driver.run(&mut engine);
    }
    engine.handle(Time::ZERO, Input::Request(OpId(900), Request::Flush));
    driver.run(&mut engine);
    let (id, job) = driver.held.pop().expect("a flush job is held");
    let JobReport::Done(output) = job.run() else {
        panic!("a flush never waits");
    };
    let expected = output.flush_bytes().expect("the flush built a table");
    assert!(expected.len() > 2 * IO_CHUNK);
    driver.appends.clear();
    engine.handle(Time::ZERO, Input::Work(id, JobReport::Done(output)));
    driver.run(&mut engine);

    let table_appends: Vec<usize> = driver
        .appends
        .iter()
        .filter(|(file, _)| matches!(file, ParsedName::Table(_)))
        .map(|(_, len)| *len)
        .collect();
    assert!(table_appends.len() > 2);
    assert!(table_appends.iter().all(|len| *len <= IO_CHUNK));
    assert_eq!(table_appends.iter().sum::<usize>(), expected.len());
    let written = tables(&driver);
    assert_eq!(written.len(), 1);
    assert_eq!(written[0], expected);
}

#[test]
fn test_flush_writes_a_table_and_keeps_every_key_reachable() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let count = 200;
    for i in 0..count {
        call(
            &mut driver,
            &mut engine,
            i as u64,
            put(&key(i), &[b'v'; 64]),
        )
        .unwrap();
    }
    assert!(engine.level_file_count() >= 1);

    let mut in_tables = HashMap::new();
    for bytes in tables(&driver) {
        for (internal, value) in table_entries(&bytes) {
            in_tables.insert(user_key(&internal), value);
        }
    }
    assert!(!in_tables.is_empty());

    for i in 0..count {
        assert_eq!(
            call(&mut driver, &mut engine, 1000, get(&key(i))).unwrap(),
            Response::Value(Some(vec![b'v'; 64])),
            "key {i}"
        );
    }
}

#[test]
fn test_a_cold_get_reads_the_table_tail_once_before_the_data_block() {
    let mut opt = small_buffer();
    opt.filter_policy = Some(Arc::new(crate::table::filter::BloomPolicy::new(10)));
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opt.clone());
    for i in 0..200 {
        call(
            &mut driver,
            &mut engine,
            i as u64,
            put(&key(i), &[b'v'; 64]),
        )
        .unwrap();
    }
    assert!(engine.level_file_count() >= 1);
    drop(engine);
    driver.locked = false;
    driver.open.clear();

    let mut engine = open(&mut driver, opt);
    driver.reads.clear();
    assert_eq!(
        call(&mut driver, &mut engine, 1000, get(&key(0))).unwrap(),
        Response::Value(Some(vec![b'v'; 64]))
    );
    let table_reads: Vec<usize> = driver
        .reads
        .iter()
        .filter(|(file, _)| matches!(file, ParsedName::Table(_)))
        .map(|(_, len)| *len)
        .collect();
    assert_eq!(table_reads.len(), 2, "{table_reads:?}");
}

#[test]
fn test_flush_removes_the_obsolete_log_and_keeps_one_manifest() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    for i in 0..300 {
        call(
            &mut driver,
            &mut engine,
            i as u64,
            put(&key(i), &[b'x'; 64]),
        )
        .unwrap();
    }
    let count = |pred: fn(&ParsedName) -> bool| driver.files.keys().filter(|f| pred(f)).count();
    assert_eq!(count(|f| matches!(f, ParsedName::Log(_))), 1);
    assert_eq!(count(|f| matches!(f, ParsedName::Descriptor(_))), 1);
    assert!(count(|f| matches!(f, ParsedName::Table(_))) >= 2);
}

#[test]
fn test_a_forced_freeze_waits_for_the_write_group_in_flight() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
    let old_log = driver
        .files
        .keys()
        .copied()
        .find(|file| matches!(file, ParsedName::Log(_)))
        .unwrap();
    let syncs_before = driver.syncs.iter().filter(|f| **f == old_log).count();

    driver.defer = true;
    engine.handle(Time::ZERO, Input::Request(OpId(2), put(b"x", b"2")));
    driver.run(&mut engine);
    engine.handle(
        Time::ZERO,
        Input::Request(
            OpId(3),
            Request::CompactRange {
                from: None,
                to: None,
            },
        ),
    );
    driver.run(&mut engine);
    if driver.deferred.len() > 1 {
        driver.complete_deferred(&mut engine, driver.deferred.len() - 1);
    }
    let finished = driver.complete_all_deferred(&mut engine);
    assert!(
        finished
            .iter()
            .any(|o| matches!(o, Output::Done(OpId(2), Ok(Response::Written))))
    );
    let syncs_after = driver.syncs.iter().filter(|f| **f == old_log).count();
    assert_eq!(
        syncs_after,
        syncs_before + 1,
        "the sync went to the appended log"
    );

    drop(engine);
    driver.defer = false;
    driver.locked = false;
    let mut engine = open(&mut driver, opts());
    assert_eq!(
        call(&mut driver, &mut engine, 9, get(b"x")).unwrap(),
        Response::Value(Some(b"2".to_vec()))
    );
}

#[test]
fn test_writes_queued_across_a_flush_all_complete() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let total = 150_u64;
    for i in 0..total {
        let usize_i = usize::try_from(i).unwrap();
        engine.handle(
            Time::ZERO,
            Input::Request(OpId(i), put(&key(usize_i), &[b'q'; 64])),
        );
    }
    let outputs = driver.run(&mut engine);
    let done = outputs
        .iter()
        .filter(|o| matches!(o, Output::Done(_, Ok(Response::Written))))
        .count();
    assert_eq!(done, usize::try_from(total).unwrap());
    assert!(engine.level_file_count() >= 1);
}

#[test]
fn test_reopen_after_a_flush_keeps_the_tables_and_replays_only_newer_logs() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    for i in 0..200 {
        call(
            &mut driver,
            &mut engine,
            i as u64,
            put(&key(i), &[b'z'; 64]),
        )
        .unwrap();
    }
    let tables_before = engine.level_file_count();
    drop(engine);
    driver.locked = false;

    let mut engine = open(&mut driver, small_buffer());
    assert!(engine.level_file_count() >= tables_before);
    for i in 0..200 {
        assert_eq!(
            call(&mut driver, &mut engine, 5000, get(&key(i))).unwrap(),
            Response::Value(Some(vec![b'z'; 64])),
            "key {i}"
        );
    }
}

fn flushed_large_table(opt: Options) -> MemHost {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opt.clone());
    let value = vec![b'q'; 100 * 1024];
    for i in 0..8 {
        call(&mut driver, &mut engine, i as u64, put(&key(i), &value)).unwrap();
    }
    call(&mut driver, &mut engine, 100, Request::Flush).unwrap();
    drop(engine);
    driver.locked = false;
    let mut engine = open(&mut driver, opt);
    for i in 0..8 {
        assert_eq!(
            call(&mut driver, &mut engine, 200, get(&key(i))).unwrap(),
            Response::Value(Some(value.clone())),
            "key {i}"
        );
    }
    driver
}

fn table_sequence(driver: &MemHost) -> Vec<bool> {
    driver
        .sequence
        .iter()
        .filter(|(file, _)| matches!(file, ParsedName::Table(_)))
        .map(|(_, sync)| *sync)
        .collect()
}

#[test]
fn test_full_durability_appends_a_table_in_chunks_and_syncs_it_once() {
    let mut opt = opts();
    opt.write_buffer_size = 64 << 20;
    let driver = flushed_large_table(opt);
    let sequence = table_sequence(&driver);
    assert!(sequence.len() > 3);
    assert_eq!(sequence.iter().filter(|sync| **sync).count(), 1);
    assert_eq!(sequence.last(), Some(&true));
}

#[test]
fn test_sync_each_chunk_syncs_after_every_appended_chunk() {
    let mut opt = opts();
    opt.write_buffer_size = 64 << 20;
    opt.sync_each_chunk = true;
    let driver = flushed_large_table(opt);
    let sequence = table_sequence(&driver);
    let chunks = sequence.iter().filter(|sync| !**sync).count();
    assert!(chunks > 3);
    assert_eq!(sequence.iter().filter(|sync| **sync).count(), chunks);
    assert!(sequence.chunks(2).all(|pair| pair == [false, true]));
}

#[test]
fn test_no_durability_emits_no_sync_at_all() {
    let mut opt = opts();
    opt.write_buffer_size = 64 << 20;
    opt.durability = crate::options::Durability::None;
    opt.sync_each_chunk = true;
    let driver = flushed_large_table(opt);
    assert_eq!(driver.syncs, Vec::<ParsedName>::new());
}

#[test]
fn test_no_durability_compacts_and_reopens_without_syncing() {
    let mut opt = small_buffer();
    opt.durability = crate::options::Durability::None;
    opt.reuse_manifest = true;
    opt.reuse_logs = true;
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opt.clone());
    for i in 0..600 {
        call(
            &mut driver,
            &mut engine,
            i as u64,
            put(&key(i), &[b'n'; 64]),
        )
        .unwrap();
    }
    drop(engine);
    driver.locked = false;
    let mut engine = open(&mut driver, opt);
    for i in 0..600 {
        assert_eq!(
            call(&mut driver, &mut engine, 9000, get(&key(i))).unwrap(),
            Response::Value(Some(vec![b'n'; 64])),
            "key {i}"
        );
    }
    assert_eq!(driver.syncs, Vec::<ParsedName>::new());
}

#[test]
fn test_a_failed_table_append_latches_the_engine() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    driver.fail_appends_matching = Some(|file| matches!(file, ParsedName::Table(_)));
    let mut failed = false;
    for i in 0..300 {
        if call(
            &mut driver,
            &mut engine,
            i as u64,
            put(&key(i), &[b'f'; 64]),
        )
        .is_err()
        {
            failed = true;
            break;
        }
    }
    assert!(failed);
}

#[test]
fn test_a_pending_flush_job_leaves_the_frozen_memtable_readable() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    driver.hold = Some(JobKind::Flush);
    let mut written = 0;
    while driver.held.is_empty() {
        call(
            &mut driver,
            &mut engine,
            written as u64,
            put(&key(written), &[b'h'; 64]),
        )
        .unwrap();
        written += 1;
    }
    assert_eq!(engine.level_file_count(), 0);
    for i in 0..written {
        assert_eq!(
            call(&mut driver, &mut engine, 9000, get(&key(i))).unwrap(),
            Response::Value(Some(vec![b'h'; 64])),
            "key {i}"
        );
    }
    driver.release_jobs(&mut engine);
    assert!(engine.level_file_count() >= 1);
    for i in 0..written {
        assert_eq!(
            call(&mut driver, &mut engine, 9001, get(&key(i))).unwrap(),
            Response::Value(Some(vec![b'h'; 64])),
            "key {i}"
        );
    }
}

#[test]
fn test_a_flush_run_in_tiny_slices_builds_the_same_table() {
    let tables_after = |slice: u64| {
        let mut driver = MemHost::new();
        driver.slice = slice;
        let mut engine = open(&mut driver, small_buffer());
        for i in 0..120 {
            call(
                &mut driver,
                &mut engine,
                i as u64,
                put(&key(i), &[b's'; 64]),
            )
            .unwrap();
        }
        let mut tables = tables(&driver);
        tables.sort();
        tables
    };
    assert_eq!(tables_after(3), tables_after(u64::MAX));
}

#[test]
fn test_a_block_above_the_size_limit_is_stored_raw_and_reads_back() {
    let opt = opts()
        .compressor(crate::compressor::SnappyCompressor)
        .max_block_size(4096);
    let big = vec![b'x'; 64 * 1024];
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opt.clone());
    call(&mut driver, &mut engine, 1, put(b"big", &big)).unwrap();
    call(&mut driver, &mut engine, 2, put(b"small", b"v")).unwrap();
    call(&mut driver, &mut engine, 3, Request::Flush).unwrap();
    drop(engine);
    driver.locked = false;
    let mut engine = open(&mut driver, opt);
    let compact = Request::CompactRange {
        from: None,
        to: None,
    };
    call(&mut driver, &mut engine, 4, compact).unwrap();
    assert!(matches!(
        call(&mut driver, &mut engine, 5, get(b"big")),
        Ok(Response::Value(Some(value))) if value == big
    ));
    assert!(matches!(
        call(&mut driver, &mut engine, 6, get(b"small")),
        Ok(Response::Value(Some(value))) if value == b"v"
    ));
}

fn unsynced(key: &[u8]) -> Request {
    let mut batch = crate::engine::write_batch::WriteBatch::new();
    batch.put(key, b"v");
    Request::Write { batch, sync: false }
}

fn log_steps(driver: &MemHost) -> Vec<String> {
    driver
        .trace
        .iter()
        .filter(|line| line.contains("Log(") || line.ends_with("SyncDir"))
        .filter(|line| !line.contains("Create"))
        .filter_map(|line| line.split(' ').nth(1))
        .map(|step| step.split('(').next().unwrap_or("").to_string())
        .collect()
}

#[test]
fn test_the_first_group_after_a_switch_syncs_the_unsynced_old_log() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    call(&mut driver, &mut engine, 1, unsynced(b"a")).unwrap();
    driver.hold = Some(JobKind::Flush);
    engine.handle(Time::ZERO, Input::Request(OpId(2), Request::Flush));
    driver.run(&mut engine);
    driver.trace.clear();
    call(&mut driver, &mut engine, 3, unsynced(b"b")).unwrap();
    call(&mut driver, &mut engine, 4, unsynced(b"c")).unwrap();
    call(&mut driver, &mut engine, 5, put(b"d", b"v")).unwrap();
    call(&mut driver, &mut engine, 6, put(b"e", b"v")).unwrap();
    assert_eq!(
        log_steps(&driver),
        [
            "Sync", "Append", "Append", "SyncDir", "Append", "Sync", "Append", "Sync"
        ],
        "{:?}",
        driver.trace
    );
}

#[test]
fn test_flushes_built_in_parts_keep_every_write_across_a_reopen() {
    let mut driver = MemHost::new();
    let opt = small_buffer().flush_parts(3).bloom_filter(10);
    let mut engine = open(&mut driver, opt.clone());
    let value = |i: u64| format!("value-{i}-{}", "x".repeat((i % 97) as usize)).into_bytes();
    for i in 0..600_u64 {
        let key = format!("key{i:05}");
        call(
            &mut driver,
            &mut engine,
            i + 1,
            put(key.as_bytes(), &value(i)),
        )
        .unwrap();
    }
    call(&mut driver, &mut engine, 10_000, Request::Flush).unwrap();
    assert!(tables(&driver).len() > 1);
    call(
        &mut driver,
        &mut engine,
        10_001,
        Request::Close { flush: true },
    )
    .unwrap();
    let mut engine = open(&mut driver, opt);
    for i in 0..600_u64 {
        let key = format!("key{i:05}");
        match call(&mut driver, &mut engine, 20_000 + i, get(key.as_bytes())).unwrap() {
            Response::Value(found) => assert_eq!(found, Some(value(i)), "{key}"),
            other => panic!("unexpected {other:?}"),
        }
    }
}
