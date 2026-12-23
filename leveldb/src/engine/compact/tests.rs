use crate::engine::Time;
use crate::engine::core::{Input, IterId, IterStep, OpId, Output, Request, Response};
use crate::engine::io::FileId;
use crate::engine::io::IoRequest;
use crate::engine::machine::Engine;
use crate::engine::test_host::{MemHost, call, get, open, opts, put};
use crate::engine::work::{JobKind, JobReport, JobStep};
use crate::engine::write_batch::WriteBatch;
use crate::options::Options;
use crate::table::table_builder::TableBuilder;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::types::FileNum;
use std::collections::{BTreeMap, BTreeSet};

type Entries = Vec<(Vec<u8>, Vec<u8>)>;
type Ending = fn(&mut MemHost, &mut Engine);

fn small_buffer() -> Options {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    opt.max_file_size = 8192;
    opt
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn churn(
    host: &mut MemHost,
    engine: &mut Engine,
    rounds: u64,
    space: usize,
) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut model = BTreeMap::new();
    let mut state = 99_u32;
    for round in 0..rounds {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        let i = usize::try_from((state >> 8) % u32::try_from(space).unwrap()).unwrap();
        let mut batch = WriteBatch::new();
        if (state >> 4).is_multiple_of(6) {
            batch.delete(key(i));
            model.remove(&key(i));
        } else {
            let value = format!("v{round}-{}", "p".repeat(40)).into_bytes();
            batch.put(key(i), &value);
            model.insert(key(i), value);
        }
        call(host, engine, round, Request::Write { batch, sync: false }).unwrap();
    }
    model
}

fn table_files(host: &MemHost) -> BTreeSet<FileNum> {
    host.files
        .keys()
        .filter_map(|f| match f {
            FileId::Table(n) => Some(*n),
            _ => None,
        })
        .collect()
}

fn open_iter(host: &mut MemHost, engine: &mut Engine) -> IterId {
    let request = Request::NewIterator {
        bounds: crate::cursor::Bounds::all(),
        snapshot: None,
        options: crate::ReadOptions::default(),
    };
    match call(host, engine, 1 << 40, request).unwrap() {
        Response::Iterator(id) => id,
        other => panic!("unexpected {other:?}"),
    }
}

fn scan(host: &mut MemHost, engine: &mut Engine) -> Entries {
    let id = open_iter(host, engine);
    let mut out = Vec::new();
    let mut step = IterStep::SeekFirst;
    loop {
        let request = Request::Iter { id, step };
        let entry = match call(host, engine, 1 << 41, request).unwrap() {
            Response::Entry(entry) => entry,
            Response::Entries(page) => page.into_entries().next(),
            other => panic!("unexpected {other:?}"),
        };
        let Some(entry) = entry else { break };
        out.push((entry.0.to_vec(), entry.1.to_vec()));
        step = IterStep::Next {
            max_entries: 1,
            max_bytes: 1,
        };
    }
    call(host, engine, 1 << 42, Request::CloseIterator(id)).unwrap();
    out
}

#[test]
fn compaction_pushes_data_down_and_preserves_every_entry() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let model = churn(&mut host, &mut engine, 3000, 400);
    let counts = engine.level_file_counts();
    assert!(counts[0] < 4, "level 0 was compacted: {counts:?}");
    assert!(
        counts[1..].iter().any(|n| *n > 0),
        "data moved down: {counts:?}"
    );
    assert_eq!(
        scan(&mut host, &mut engine),
        model.clone().into_iter().collect::<Entries>()
    );
    for i in 0..400 {
        let expected = model.get(&key(i)).cloned();
        assert_eq!(
            call(&mut host, &mut engine, 5, get(&key(i))).unwrap(),
            Response::Value(expected),
            "key {i}"
        );
    }
}

#[test]
fn compaction_reads_its_inputs_in_ranges_through_table_handles() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let model = churn(&mut host, &mut engine, 3000, 400);
    assert!(engine.level_file_counts()[1..].iter().any(|n| *n > 0));
    let is_table = |file: &FileId| matches!(file, FileId::Table(_));
    assert!(!host.read_alls.iter().any(is_table));
    assert!(host.reads.iter().any(|(file, _)| is_table(file)));
    assert!(host.reads.iter().all(|(_, len)| *len <= 256 * 1024));
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn a_compaction_whose_inputs_cannot_be_read_fails_and_commits_nothing() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let _ = hold_a_compaction(&mut host, &mut engine);
    let before = engine.version_files();
    let saved: Vec<(FileId, Vec<u8>)> = before
        .iter()
        .map(|n| FileId::Table(*n))
        .map(|file| (file, host.files.remove(&file).unwrap()))
        .collect();
    host.release_jobs(&mut engine);
    assert_eq!(engine.version_files(), before);
    assert!(call(&mut host, &mut engine, 9999, put(b"late", b"x")).is_err());
    host.files.extend(saved);
}

fn large_tables() -> Options {
    let mut opt = opts();
    opt.write_buffer_size = 1 << 20;
    opt.max_file_size = 2 << 20;
    opt
}

#[test]
fn a_compaction_over_large_tables_reads_ahead_within_a_bounded_number_of_windows() {
    let mut host = MemHost::new();
    host.hold = Some(JobKind::Compaction);
    host.slice = 64;
    let mut engine = open(&mut host, large_tables());
    let mut model = BTreeMap::new();
    let mut state = 7_u32;
    let mut round = 0_u64;
    while host.held.is_empty() {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        let i = usize::try_from((state >> 8) % 3000).unwrap();
        let value: Vec<u8> = (0..1000)
            .map(|_| {
                state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                u8::try_from(state >> 24).unwrap()
            })
            .collect();
        call(&mut host, &mut engine, round, put(&key(i), &value)).unwrap();
        model.insert(key(i), value);
        round += 1;
        assert!(round < 40_000, "no compaction was scheduled");
    }
    host.hold = None;
    host.reads.clear();
    host.release_jobs(&mut engine);
    assert!(host.ahead_reports > 0, "the job never read ahead");
    assert!(host.max_input_ranges > 1);
    assert!(host.max_input_ranges <= crate::engine::work::WINDOWS + 1);
    assert!(host.reads.iter().all(|(_, len)| *len <= 256 * 1024));
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn compaction_in_small_slices_preserves_every_entry() {
    let mut host = MemHost::new();
    host.slice = 5;
    let mut engine = open(&mut host, small_buffer());
    let model = churn(&mut host, &mut engine, 2000, 300);
    assert!(engine.level_file_counts()[1..].iter().any(|n| *n > 0));
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn writes_and_reads_carry_on_while_a_compaction_job_is_pending() {
    let mut host = MemHost::new();
    host.hold = Some(JobKind::Compaction);
    let mut engine = open(&mut host, small_buffer());
    let mut model = BTreeMap::new();
    let mut round = 0_u64;
    while host.held.is_empty() {
        let mut batch = WriteBatch::new();
        let k = key(usize::try_from(round % 300).unwrap());
        batch.put(&k, b"before");
        model.insert(k, b"before".to_vec());
        call(
            &mut host,
            &mut engine,
            round,
            Request::Write { batch, sync: false },
        )
        .unwrap();
        round += 1;
    }
    for _ in 0..300 {
        let mut batch = WriteBatch::new();
        let k = key(usize::try_from(round % 300).unwrap());
        batch.put(&k, b"during");
        model.insert(k, b"during".to_vec());
        call(
            &mut host,
            &mut engine,
            round,
            Request::Write { batch, sync: false },
        )
        .unwrap();
        round += 1;
    }
    assert_eq!(host.held.len(), 1);
    assert_eq!(
        scan(&mut host, &mut engine),
        model.clone().into_iter().collect::<Entries>()
    );
    host.release_jobs(&mut engine);
    assert_eq!(table_files(&host), engine.version_files());
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

fn hold_a_compaction(host: &mut MemHost, engine: &mut Engine) -> BTreeMap<Vec<u8>, Vec<u8>> {
    host.hold = Some(JobKind::Compaction);
    let mut model = BTreeMap::new();
    let mut round = 0_u64;
    while host.held.is_empty() {
        let mut batch = WriteBatch::new();
        let k = key(usize::try_from(round % 300).unwrap());
        let value = format!("v{round}-{}", "p".repeat(40)).into_bytes();
        batch.put(&k, &value);
        model.insert(k, value);
        call(host, engine, round, Request::Write { batch, sync: false }).unwrap();
        round += 1;
    }
    host.hold = None;
    model
}

struct Streamed {
    outputs: usize,
    created_before_done: bool,
    files_before_done: BTreeSet<FileNum>,
}

fn stream_held_compaction(
    host: &mut MemHost,
    engine: &mut Engine,
    fail_after_first: bool,
) -> Streamed {
    let (id, job) = host.held.pop().expect("a compaction is held");
    let mut job = Some(job);
    let mut streamed = Streamed {
        outputs: 0,
        created_before_done: false,
        files_before_done: engine.version_files(),
    };
    loop {
        let mut running = job.take().expect("the job is with the test");
        match running.step_entries(8) {
            JobStep::More => job = Some(running),
            JobStep::Wait => {
                engine.handle(Time::ZERO, Input::Work(id, JobReport::Wait(running)));
                while job.is_none() {
                    match engine.poll().expect("the engine reads for the job") {
                        Output::Io(io, request, _) => {
                            let result = host.execute_for_test(request);
                            engine.handle(Time::ZERO, Input::Completed(io, result));
                        }
                        Output::Work(back, returned) if back == id => job = Some(returned),
                        other => panic!("unexpected {other:?}"),
                    }
                }
            }
            JobStep::Report(JobReport::ReadAhead(ahead)) => {
                job = Some(running);
                engine.handle(Time::ZERO, Input::Work(id, JobReport::ReadAhead(ahead)));
                while let Some(output) = engine.poll() {
                    if let Output::Io(io, request, _) = output {
                        let result = host.execute_for_test(request);
                        engine.handle(Time::ZERO, Input::Completed(io, result));
                    }
                }
            }
            JobStep::Report(JobReport::Output(table)) => {
                job = Some(running);
                engine.handle(Time::ZERO, Input::Work(id, JobReport::Output(table)));
                streamed.outputs += 1;
                while let Some(output) = engine.poll() {
                    if let Output::Io(io, request, _) = output {
                        streamed.created_before_done |=
                            matches!(request, IoRequest::Create(FileId::Table(_)));
                        let result = host.execute_for_test(request);
                        engine.handle(Time::ZERO, Input::Completed(io, result));
                    }
                }
                if fail_after_first && streamed.outputs == 1 {
                    host.fail_appends_matching = Some(|file| matches!(file, FileId::Table(_)));
                }
                streamed.files_before_done = engine.version_files();
            }
            JobStep::Report(JobReport::Done(output)) => {
                engine.handle(Time::ZERO, Input::Work(id, JobReport::Done(output)));
                host.run(engine);
                return streamed;
            }
            JobStep::Report(JobReport::Wait(_)) => panic!("a step never reports a wait"),
        }
    }
}

fn io_trace_of_a_flush_compaction_and_obsolete_removal() -> Vec<String> {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    for i in 0..400 {
        call(&mut host, &mut engine, i as u64, put(&key(i), &[b'v'; 64])).unwrap();
    }
    call(&mut host, &mut engine, 1000, Request::Flush).unwrap();
    call(
        &mut host,
        &mut engine,
        1001,
        Request::CompactRange {
            from: None,
            to: None,
        },
    )
    .unwrap();
    let ranges = vec![(key(10), key(300)), (key(50), key(60))];
    call(
        &mut host,
        &mut engine,
        1002,
        Request::ApproximateSizes(ranges),
    )
    .unwrap();
    call(&mut host, &mut engine, 1003, Request::Close { flush: true }).unwrap();
    host.trace
}

#[test]
fn two_identical_runs_emit_identical_io_request_sequences() {
    let first = io_trace_of_a_flush_compaction_and_obsolete_removal();
    let second = io_trace_of_a_flush_compaction_and_obsolete_removal();
    assert!(first.iter().any(|request| request.contains("Remove(")));
    assert_eq!(first, second);
}

#[test]
fn compaction_outputs_are_written_while_the_job_keeps_merging() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let model = hold_a_compaction(&mut host, &mut engine);
    let before = engine.version_files();
    let streamed = stream_held_compaction(&mut host, &mut engine, false);
    assert!(streamed.outputs >= 2, "{} outputs", streamed.outputs);
    assert!(streamed.created_before_done);
    assert_eq!(streamed.files_before_done, before);
    assert_ne!(engine.version_files(), before);
    assert_eq!(table_files(&host), engine.version_files());
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn a_compaction_failing_midway_commits_nothing_and_the_database_reopens() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let model = hold_a_compaction(&mut host, &mut engine);
    let before = engine.version_files();
    let streamed = stream_held_compaction(&mut host, &mut engine, true);
    assert!(streamed.outputs >= 2);
    assert_eq!(engine.version_files(), before);
    assert!(call(&mut host, &mut engine, 9999, put(b"late", b"x")).is_err());
    drop(engine);
    host.fail_appends_matching = None;
    host.locked = false;
    let mut engine = open(&mut host, small_buffer());
    assert_eq!(table_files(&host), engine.version_files());
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn compaction_removes_the_tables_it_replaced() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    churn(&mut host, &mut engine, 3000, 400);
    assert_eq!(table_files(&host), engine.version_files());
}

#[test]
fn a_compacted_database_reopens_with_the_same_contents() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let model = churn(&mut host, &mut engine, 3000, 400);
    drop(engine);
    host.locked = false;
    let mut engine = open(&mut host, small_buffer());
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn a_live_iterator_keeps_replaced_tables_until_it_is_closed() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    churn(&mut host, &mut engine, 800, 300);
    let id = open_iter(&mut host, &mut engine);
    let pinned = engine.version_files();
    churn(&mut host, &mut engine, 4000, 300);
    let replaced = pinned.difference(&engine.version_files()).count();
    assert!(
        replaced > 0,
        "compaction replaced some of the pinned tables"
    );
    for number in &pinned {
        assert!(
            host.files.contains_key(&FileId::Table(*number)),
            "the iterator keeps table {number}"
        );
    }
    call(&mut host, &mut engine, 2, Request::CloseIterator(id)).unwrap();
    assert_eq!(table_files(&host), engine.version_files());
}

#[test]
fn a_snapshot_keeps_overwritten_values_readable_through_compaction() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let mut batch = WriteBatch::new();
    batch.put(key(7), b"original");
    call(
        &mut host,
        &mut engine,
        1,
        Request::Write { batch, sync: false },
    )
    .unwrap();
    let snapshot = match call(
        &mut host,
        &mut engine,
        2,
        Request::GetSnapshot {
            options: crate::ReadOptions::default(),
        },
    )
    .unwrap()
    {
        Response::Snapshot(snapshot) => snapshot,
        other => panic!("unexpected {other:?}"),
    };
    churn(&mut host, &mut engine, 3000, 300);
    let mut batch = WriteBatch::new();
    batch.put(key(7), b"replacement");
    call(
        &mut host,
        &mut engine,
        3,
        Request::Write { batch, sync: false },
    )
    .unwrap();
    churn(&mut host, &mut engine, 3000, 300);
    let request = Request::Get {
        key: key(7),
        snapshot: Some(snapshot),
        options: crate::ReadOptions::default(),
    };
    assert_eq!(
        call(&mut host, &mut engine, 4, request).unwrap(),
        Response::Value(Some(b"original".to_vec()))
    );
}

#[test]
fn a_snapshot_pins_old_versions_until_it_is_released() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let mut batch = WriteBatch::new();
    batch.put(key(7), b"original");
    call(
        &mut host,
        &mut engine,
        1,
        Request::Write { batch, sync: false },
    )
    .unwrap();
    let Response::Snapshot(snapshot) = call(
        &mut host,
        &mut engine,
        2,
        Request::GetSnapshot {
            options: crate::ReadOptions::default(),
        },
    )
    .unwrap() else {
        panic!("a snapshot was asked for");
    };
    let mut batch = WriteBatch::new();
    batch.put(key(7), b"replacement");
    call(
        &mut host,
        &mut engine,
        3,
        Request::Write { batch, sync: false },
    )
    .unwrap();
    let compact_all = |host: &mut MemHost, engine: &mut Engine, id| {
        call(
            host,
            engine,
            id,
            Request::CompactRange {
                from: None,
                to: None,
            },
        )
        .unwrap();
    };
    let read_at_snapshot = |host: &mut MemHost, engine: &mut Engine, id| {
        let request = Request::Get {
            key: key(7),
            snapshot: Some(snapshot),
            options: crate::ReadOptions::default(),
        };
        call(host, engine, id, request)
    };
    churn(&mut host, &mut engine, 1500, 300);
    compact_all(&mut host, &mut engine, 10);
    assert!(engine.has_snapshots());
    assert_eq!(
        read_at_snapshot(&mut host, &mut engine, 11).unwrap(),
        Response::Value(Some(b"original".to_vec()))
    );
    assert_eq!(
        call(
            &mut host,
            &mut engine,
            12,
            Request::ReleaseSnapshot(snapshot)
        )
        .unwrap(),
        Response::Released
    );
    assert!(!engine.has_snapshots());
    churn(&mut host, &mut engine, 1500, 300);
    compact_all(&mut host, &mut engine, 13);
    assert_eq!(
        read_at_snapshot(&mut host, &mut engine, 14).map_err(|e| e.kind()),
        Err(crate::ErrorKind::InvalidArgument)
    );
}

#[test]
fn trivial_moves_are_not_counted_as_compaction_reads() {
    let mut opt = opts();
    opt.max_file_size = 1 << 20;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt);
    let value = vec![b'x'; 100 << 10];
    for flush in 0..8 {
        let mut batch = WriteBatch::new();
        batch.put(b"zzz", b"anchor");
        if flush > 0 {
            for i in 0..40 {
                batch.put(key(i * 10 + flush), &value);
            }
        }
        call(
            &mut host,
            &mut engine,
            flush as u64,
            Request::Write { batch, sync: false },
        )
        .unwrap();
        call(&mut host, &mut engine, 100 + flush as u64, Request::Flush).unwrap();
    }
    call(&mut host, &mut engine, 1 << 40, Request::WaitIdle).unwrap();
    let (read, written) = engine.compaction_totals();
    assert!(
        engine.level_file_counts()[2] > 0,
        "tables were moved down a level"
    );
    assert!(read <= written / 2, "read {read} written {written}");
}
fn with_a_short_key_in_a_table(paranoid: bool) -> Result<Response> {
    let mut opt = opts();
    opt.paranoid_checks = paranoid;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt.clone());
    for round in 0..2 {
        let mut batch = WriteBatch::new();
        batch.put(b"key", [b'v'; 300]);
        let op = 2 * round;
        call(
            &mut host,
            &mut engine,
            op,
            Request::Write { batch, sync: false },
        )
        .unwrap();
        call(&mut host, &mut engine, op + 1, Request::Flush).unwrap();
    }
    let files = table_files(&host);
    let size = host.files[&FileId::Table(*files.iter().next().unwrap())].len();
    let bytes = (0..size)
        .map(|padding| {
            let mut bytes = Vec::new();
            let mut builder = TableBuilder::new(opt.internal_table_options(), &mut bytes);
            builder.add(b"abc", b"junk").unwrap();
            let mut valid = b"key".to_vec();
            valid.extend_from_slice(&((1_u64 << 8) | 1).to_le_bytes());
            builder.add(&valid, &vec![b'v'; padding]).unwrap();
            builder.finish().unwrap();
            bytes
        })
        .find(|bytes| bytes.len() == size)
        .expect("a table of the same size");
    for file in files {
        host.files.insert(FileId::Table(file), bytes.clone());
    }
    let request = Request::CompactRange {
        from: None,
        to: None,
    };
    call(&mut host, &mut engine, 3, request)
}

#[test]
fn compaction_rejects_a_key_shorter_than_a_tag_under_paranoid_checks() {
    let error = with_a_short_key_in_a_table(true).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Corruption);
}

#[test]
fn compaction_drops_a_key_shorter_than_a_tag_without_paranoid_checks() {
    assert!(with_a_short_key_in_a_table(false).is_ok());
}

#[test]
fn wait_idle_waits_for_the_obsolete_files_to_be_removed() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    for round in 0..2u8 {
        for i in 0..50u8 {
            call(
                &mut host,
                &mut engine,
                u64::from(round) * 100 + u64::from(i) + 1,
                put(&[i], &[round; 100]),
            )
            .unwrap();
        }
        call(
            &mut host,
            &mut engine,
            1000 + u64::from(round),
            Request::Flush,
        )
        .unwrap();
    }
    host.defer = true;
    let now = Time::ZERO;
    engine.handle(
        now,
        Input::Request(
            OpId(2000),
            Request::CompactRange {
                from: None,
                to: None,
            },
        ),
    );
    engine.handle(now, Input::Request(OpId(2001), Request::WaitIdle));
    let mut done = host.run(&mut engine);
    loop {
        let next = host
            .deferred
            .iter()
            .position(|(_, request)| !matches!(request, IoRequest::Remove(_)));
        match next {
            Some(index) => done.extend(host.complete_deferred(&mut engine, index)),
            None => break,
        }
    }
    let idle = |outputs: &[Output]| {
        outputs
            .iter()
            .any(|output| matches!(output, Output::Done(OpId(2001), Ok(Response::Idle))))
    };
    assert!(
        host.deferred
            .iter()
            .any(|(_, request)| matches!(request, IoRequest::Remove(_)))
    );
    assert!(!idle(&done));
    done.extend(host.complete_all_deferred(&mut engine));
    assert!(idle(&done));
}

#[test]
fn a_table_pinned_by_a_read_is_removed_however_the_read_ends() {
    let target = OpId(10);
    let reads: [fn() -> Request; 2] = [
        || get(&key(95)),
        || Request::ApproximateSizes(vec![(key(95), key(99))]),
    ];
    let endings: [(&str, Ending); 4] = [
        ("finish", |_, _| {}),
        ("fail", |host, engine| {
            let (id, _) = host.deferred.remove(0).unwrap();
            let failure = Err(Error::new(ErrorKind::Io, "the read failed"));
            engine.handle(Time::ZERO, Input::Completed(id, failure));
        }),
        ("cancel", |_, engine| {
            let cancel = Request::Cancel(OpId(10));
            engine.handle(Time::ZERO, Input::Request(OpId(11), cancel));
        }),
        ("close", |_, engine| {
            let close = Request::Close { flush: false };
            engine.handle(Time::ZERO, Input::Request(OpId(12), close));
        }),
    ];
    for read in reads {
        for (name, end) in endings {
            let mut host = MemHost::new();
            let mut engine = open(&mut host, opts());
            for keys in [0..10, 0..10, 90..100] {
                for i in keys {
                    call(&mut host, &mut engine, 1, put(&key(i), b"value")).unwrap();
                }
                call(&mut host, &mut engine, 2, Request::Flush).unwrap();
            }
            call(&mut host, &mut engine, 3, Request::Close { flush: false }).unwrap();
            let mut engine = open(&mut host, opts());

            host.defer = true;
            engine.handle(Time::ZERO, Input::Request(target, read()));
            host.run(&mut engine);
            host.complete_deferred(&mut engine, 0);
            assert_eq!(host.deferred.len(), 1, "{name}: the read is outstanding");
            let others = Request::CompactRange {
                from: None,
                to: Some(key(50)),
            };
            engine.handle(Time::ZERO, Input::Request(OpId(4), others));
            host.run(&mut engine);
            while host.deferred.len() > 1 {
                host.complete_deferred(&mut engine, 1);
            }
            let live = engine.version_files();
            assert!(
                table_files(&host).len() > live.len(),
                "{name}: a table is pinned"
            );

            end(&mut host, &mut engine);
            host.run(&mut engine);
            host.complete_all_deferred(&mut engine);
            assert_eq!(table_files(&host), live, "{name}");
        }
    }
}

#[test]
fn wait_idle_waits_for_a_table_released_by_a_read_to_be_removed() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    call(&mut host, &mut engine, 2, Request::Flush).unwrap();
    call(&mut host, &mut engine, 3, put(b"a", b"2")).unwrap();
    call(&mut host, &mut engine, 4, Request::Flush).unwrap();
    let bounds = crate::cursor::Bounds::default();
    let iterator = Request::NewIterator {
        snapshot: None,
        bounds,
        options: crate::ReadOptions::default(),
    };
    let Ok(Response::Iterator(id)) = call(&mut host, &mut engine, 5, iterator) else {
        panic!("no iterator");
    };
    let whole = Request::CompactRange {
        from: None,
        to: None,
    };
    call(&mut host, &mut engine, 6, whole).unwrap();
    call(&mut host, &mut engine, 7, Request::WaitIdle).unwrap();

    host.defer = true;
    engine.handle(
        Time::ZERO,
        Input::Request(OpId(8), Request::CloseIterator(id)),
    );
    engine.handle(Time::ZERO, Input::Request(OpId(9), Request::WaitIdle));
    let idle = |outputs: &[Output]| {
        outputs
            .iter()
            .any(|output| matches!(output, Output::Done(OpId(9), Ok(Response::Idle))))
    };
    assert!(!idle(&host.run(&mut engine)));
    assert!(idle(&host.complete_all_deferred(&mut engine)));
}

#[test]
fn run_hands_back_each_output_table_before_writing_the_next() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    let model = hold_a_compaction(&mut host, &mut engine);
    host.hold = Some(JobKind::Compaction);
    let now = Time::ZERO;
    let mut streamed = 0;
    while let Some((id, job)) = host.held.pop() {
        let report = match job.run() {
            JobReport::Wait(job) => {
                let held = job.held_tables();
                assert!(held <= 1, "{held} tables held at once");
                streamed += held;
                JobReport::Wait(job)
            }
            other => other,
        };
        engine.handle(now, Input::Work(id, report));
        host.run(&mut engine);
    }
    host.hold = None;
    assert!(streamed > 1, "only {streamed} tables streamed");
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

fn stored_blocks(host: &MemHost, opt: &Options, files: &BTreeSet<FileNum>) -> Vec<Vec<u8>> {
    let mut blocks = Vec::new();
    for &file in files {
        let bytes = host.files[&FileId::Table(file)].clone();
        let size = bytes.len();
        let table = crate::table::table_reader::Table::new(
            file,
            opt.internal_table_options(),
            bytes::Bytes::from(bytes.clone()),
            size,
        )
        .unwrap();
        blocks.extend(table.stored_data_blocks(&bytes));
    }
    blocks
}

struct CountingCompressor(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl crate::Compressor for CountingCompressor {
    fn id(&self) -> std::num::NonZeroU8 {
        crate::compressor::SnappyCompressor.id()
    }

    fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        crate::compressor::SnappyCompressor.encode(block)
    }

    fn decode(&self, block: &[u8], limit: usize) -> Result<Vec<u8>> {
        crate::compressor::SnappyCompressor.decode(block, limit)
    }
}

#[test]
fn a_compaction_copies_blocks_that_no_other_input_overlaps_as_they_are_stored() {
    let encodes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut host = MemHost::new();
    let mut opt = opts().compressor(CountingCompressor(encodes.clone()));
    opt.write_buffer_size = 1 << 20;
    opt.max_file_size = 1 << 20;
    let mut engine = open(&mut host, opt.clone());
    let mut model = BTreeMap::new();
    for round in 0..3_usize {
        for group in (0..30).filter(|group| group % 3 == round) {
            for i in group * 200..(group + 1) * 200 {
                let value = format!("value {i} {}", "x".repeat(60)).into_bytes();
                call(&mut host, &mut engine, i as u64, put(&key(i), &value)).unwrap();
                model.insert(key(i), value);
            }
        }
        call(&mut host, &mut engine, 9000 + round as u64, Request::Flush).unwrap();
    }
    let inputs = table_files(&host);
    assert_eq!(inputs.len(), 3, "one overlapping table per round");
    let before = stored_blocks(&host, &opt, &inputs);
    let encoded_before = encodes.load(std::sync::atomic::Ordering::Relaxed);
    let request = Request::CompactRange {
        from: None,
        to: None,
    };
    call(&mut host, &mut engine, 9100, request).unwrap();
    let compressed = encodes.load(std::sync::atomic::Ordering::Relaxed) - encoded_before;
    let outputs: BTreeSet<FileNum> = table_files(&host).difference(&inputs).copied().collect();
    let after = stored_blocks(&host, &opt, &outputs);
    let copied = after.iter().filter(|block| before.contains(block)).count();
    assert!(
        copied * 2 >= after.len() && compressed * 2 <= after.len(),
        "{copied} of {} blocks copied, {compressed} compressed",
        after.len()
    );
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn a_compaction_over_interleaved_inputs_keeps_every_entry() {
    let mut host = MemHost::new();
    let mut opt = opts().compressor(crate::compressor::SnappyCompressor);
    opt.write_buffer_size = 16 * 1024;
    opt.max_file_size = 1 << 20;
    let mut engine = open(&mut host, opt);
    let mut model = BTreeMap::new();
    for round in 0..3_usize {
        for i in (0..1500_usize).filter(|i| !(i + round).is_multiple_of(3)) {
            let value = format!("value {round} {i} {}", "y".repeat(50)).into_bytes();
            call(
                &mut host,
                &mut engine,
                u64::try_from(round * 10_000 + i).unwrap(),
                put(&key(i), &value),
            )
            .unwrap();
            model.insert(key(i), value);
        }
        call(
            &mut host,
            &mut engine,
            u64::try_from(round * 10_000 + 9_999).unwrap(),
            Request::Flush,
        )
        .unwrap();
    }
    let request = Request::CompactRange {
        from: None,
        to: None,
    };
    call(&mut host, &mut engine, 50_000, request).unwrap();
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn a_compaction_split_into_parts_runs_them_as_separate_jobs_and_keeps_every_entry() {
    let mut host = MemHost::new();
    let opt = small_buffer().compaction_parts(4);
    let mut engine = open(&mut host, opt.clone());
    let model = churn(&mut host, &mut engine, 3000, 400);
    host.hold = Some(JobKind::Compaction);
    let request = Request::CompactRange {
        from: None,
        to: None,
    };
    engine.handle(Time::ZERO, Input::Request(OpId(1 << 30), request));
    host.run(&mut engine);
    let parts = host.held.len();
    host.hold = None;
    host.release_jobs(&mut engine);
    call(&mut host, &mut engine, 1 << 32, Request::WaitIdle).unwrap();
    assert!(parts > 1, "the compaction ran as {parts} jobs");
    assert_eq!(
        scan(&mut host, &mut engine),
        model.clone().into_iter().collect::<Entries>()
    );
    call(
        &mut host,
        &mut engine,
        1 << 31,
        Request::Close { flush: true },
    )
    .unwrap();
    let mut engine = open(&mut host, opt);
    assert_eq!(
        scan(&mut host, &mut engine),
        model.into_iter().collect::<Entries>()
    );
}

#[test]
fn regression_a_compaction_waits_for_the_disk_instead_of_piling_up_tables() {
    for (slices, parts) in [(true, 1), (false, 1), (true, 3), (false, 3)] {
        let mut opt = opts();
        opt.max_file_size = 2048;
        opt.compaction_parts = parts;
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opt);
        for round in 0..3_u64 {
            let mut batch = WriteBatch::new();
            for i in 0..1000 {
                batch.put(key(i), format!("{round} {}", "v".repeat(100)).as_bytes());
            }
            call(
                &mut host,
                &mut engine,
                1,
                Request::Write { batch, sync: false },
            )
            .unwrap();
            call(&mut host, &mut engine, 1, Request::Flush).unwrap();
        }
        let request = Request::CompactRange {
            from: None,
            to: None,
        };
        engine.handle(Time::ZERO, Input::Request(OpId(2), request));
        let mut finished = false;
        let mut streamed = 0;
        let mut held_writes = Vec::new();
        let mut disk_stuck = true;
        while !finished {
            let Some(output) = engine.poll() else {
                assert!(!held_writes.is_empty(), "the compaction is stuck");
                if disk_stuck {
                    assert!(
                        (2..=4 + 3 * parts).contains(&streamed),
                        "slices {slices}, {parts} parts: {streamed} tables wait for the disk"
                    );
                    disk_stuck = false;
                }
                for (id, request) in std::mem::take(&mut held_writes) {
                    let result = host.execute_for_test(request);
                    engine.handle(Time::ZERO, Input::Completed(id, result));
                }
                continue;
            };
            match output {
                Output::Io(id, request @ IoRequest::Append(FileId::Table(_), _), _) => {
                    held_writes.push((id, request));
                }
                Output::Io(id, request, _) => {
                    let result = host.execute_for_test(request);
                    engine.handle(Time::ZERO, Input::Completed(id, result));
                }
                Output::Work(id, mut job) if slices => loop {
                    match job.step() {
                        JobStep::More => {}
                        JobStep::Wait => {
                            engine.handle(Time::ZERO, Input::Work(id, JobReport::Wait(job)));
                            break;
                        }
                        JobStep::Report(report) => {
                            streamed += usize::from(matches!(report, JobReport::Output(_)));
                            let done = report.is_done();
                            engine.handle(Time::ZERO, Input::Work(id, report));
                            if done {
                                break;
                            }
                        }
                    }
                },
                Output::Work(id, job) => {
                    let report = job.run();
                    if let JobReport::Wait(job) = &report {
                        streamed += job.held_tables();
                    }
                    engine.handle(Time::ZERO, Input::Work(id, report));
                }
                Output::Done(OpId(2), result) => {
                    result.unwrap();
                    finished = true;
                }
                _ => {}
            }
        }
        assert!(streamed > 40, "only {streamed} tables");
        assert_eq!(scan(&mut host, &mut engine).len(), 1000);
    }
}
