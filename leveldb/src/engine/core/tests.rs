use super::*;
use crate::engine::Time;
use crate::engine::io::FileId;
use crate::engine::io::{IO_CHUNK, IoDone, IoId, IoRequest};
use crate::engine::machine::State;
use crate::engine::machine::{Engine, Status};
use crate::engine::open::LOCK_RETRY_INTERVAL;
use crate::engine::test_host::{MemHost, call, get, open, opts, put};
use crate::engine::work::JobKind;
use crate::engine::write_batch::WriteBatch;
use crate::util::error::Result;
use crate::util::types::SequenceNumber;
use std::time::Duration;

fn locked_open(lock_retry: Duration) -> (MemHost, Engine, Time) {
    let mut host = MemHost::new();
    host.locked = true;
    let start = Time::ZERO;
    let mut engine = Engine::open(opts().lock_retry(lock_retry), start).unwrap();
    refuse_lock(&mut host, &mut engine, start);
    (host, engine, start)
}

fn refuse_lock(host: &mut MemHost, engine: &mut Engine, now: Time) -> Vec<Output> {
    let mut finished = Vec::new();
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                let result = host.execute_for_test(request);
                engine.handle(now, Input::Completed(id, result));
            }
            other => finished.push(other),
        }
    }
    finished
}

#[test]
fn a_held_lock_is_retried_through_the_deadline_and_taken_once_it_frees() {
    let (mut host, mut engine, start) = locked_open(Duration::from_millis(50));
    assert_eq!(
        engine.deadline(),
        Some(start.saturating_add(LOCK_RETRY_INTERVAL))
    );
    assert!(!matches!(engine.status(), Status::Ready) && engine.status().error().is_none());
    host.locked = false;
    engine.handle(start, Input::Tick);
    assert_eq!(
        engine.deadline(),
        Some(start.saturating_add(LOCK_RETRY_INTERVAL))
    );
    let at = start.saturating_add(LOCK_RETRY_INTERVAL);
    engine.handle(at, Input::Tick);
    assert_eq!(engine.deadline(), None);
    let finished = refuse_lock(&mut host, &mut engine, at);
    assert!(finished.iter().any(|o| matches!(o, Output::Ready(Ok(())))));
    assert!(matches!(engine.status(), Status::Ready));
    assert!(engine.status().error().is_none());
}

#[test]
fn a_lock_that_stays_held_fails_after_the_retry_window() {
    let window = Duration::from_millis(20);
    let (mut host, mut engine, start) = locked_open(window);
    let mut failed_at = None;
    while let Some(at) = engine.deadline() {
        engine.handle(at, Input::Tick);
        for output in refuse_lock(&mut host, &mut engine, at) {
            if let Output::Ready(Err(e)) = output {
                assert_eq!(e.kind(), ErrorKind::Locked);
                failed_at = Some(at);
            }
        }
    }
    let failed_at = failed_at.expect("the open failed");
    assert!(failed_at.saturating_since(start) >= window);
    assert!(engine.status().error().is_some());
    assert_eq!(engine.deadline(), None);
}

#[test]
fn a_zero_lock_retry_fails_at_the_first_refusal() {
    let (_driver, engine, _start) = locked_open(Duration::ZERO);
    assert_eq!(engine.deadline(), None);
    assert_eq!(
        engine.status().error().map(Error::kind),
        Some(ErrorKind::Locked)
    );
}

#[test]
fn a_write_that_cannot_be_logged_fails_everything_queued_behind_it() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    host.defer = true;
    engine.handle(Time::ZERO, Input::Request(OpId(2), Request::Flush));
    engine.handle(Time::ZERO, Input::Request(OpId(3), Request::WaitIdle));
    engine.handle(Time::ZERO, Input::Request(OpId(4), put(b"b", b"2")));
    engine.handle(Time::ZERO, Input::Request(OpId(5), put(b"c", b"3")));
    let mut outputs = host.run(&mut engine);
    let State::Ready(core) = &mut engine.state else {
        panic!("the engine is ready");
    };
    core.versions.raise_last_sequence_to(SequenceNumber::MAX);
    outputs.extend(host.complete_all_deferred(&mut engine));
    for id in 2..=5 {
        let failed = outputs
            .iter()
            .any(|output| matches!(output, Output::Done(op, Err(_)) if *op == OpId(id)));
        assert!(failed, "op {id} was not failed");
    }
    let after = call(&mut host, &mut engine, 6, put(b"d", b"4"));
    assert!(after.is_err());
}

#[test]
fn the_engine_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Engine>();
}

#[test]
fn engine_open_rejects_options_that_cannot_work() {
    let mut opt = opts();
    opt.l0_compaction_trigger = 0;
    let rejected = Engine::open(opt, Time::ZERO).unwrap_err();
    assert_eq!(rejected.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn engine_open_clips_options_that_would_break_the_database() {
    let mut opt = opts();
    opt.block_restart_interval = 0;
    opt.max_open_files = 1;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt);
    assert_eq!(engine.opt.block_restart_interval, 1);
    assert!(engine.opt.max_open_files > 1);
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    call(&mut host, &mut engine, 2, Request::Flush).unwrap();
}

#[test]
fn engine_opens_a_fresh_database_and_serves_reads_and_writes() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    assert_eq!(
        call(&mut host, &mut engine, 1, get(b"a")).unwrap(),
        Response::Value(None)
    );
    assert_eq!(
        call(&mut host, &mut engine, 2, put(b"a", b"1")).unwrap(),
        Response::Written
    );
    assert_eq!(
        call(&mut host, &mut engine, 3, get(b"a")).unwrap(),
        Response::Value(Some(b"1".to_vec()))
    );
    let mut batch = WriteBatch::new();
    batch.delete(b"a");
    batch.put(b"b", b"2");
    let delete = Request::Write { batch, sync: false };
    call(&mut host, &mut engine, 4, delete).unwrap();
    assert_eq!(
        call(&mut host, &mut engine, 5, get(b"a")).unwrap(),
        Response::Value(None)
    );
    assert_eq!(
        call(&mut host, &mut engine, 6, get(b"b")).unwrap(),
        Response::Value(Some(b"2".to_vec()))
    );
    assert!(host.files.contains_key(&FileId::Current));
}

#[test]
fn engine_recovers_writes_from_the_log_after_a_reopen() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    for (i, key) in [b"k1", b"k2", b"k3"].iter().enumerate() {
        call(&mut host, &mut engine, i as u64, put(*key, b"v")).unwrap();
    }
    drop(engine);
    host.locked = false;

    let mut engine = open(&mut host, opts());
    for key in [b"k1", b"k2", b"k3"] {
        assert_eq!(
            call(&mut host, &mut engine, 10, get(key)).unwrap(),
            Response::Value(Some(b"v".to_vec()))
        );
    }
    call(&mut host, &mut engine, 11, put(b"k4", b"w")).unwrap();
    drop(engine);
    host.locked = false;

    let mut engine = open(&mut host, opts());
    assert_eq!(
        call(&mut host, &mut engine, 12, get(b"k4")).unwrap(),
        Response::Value(Some(b"w".to_vec()))
    );
    let manifests = host
        .files
        .keys()
        .filter(|f| matches!(f, FileId::Manifest(_)))
        .count();
    let logs = host
        .files
        .keys()
        .filter(|f| matches!(f, FileId::Log(_)))
        .count();
    assert_eq!((manifests, logs), (1, 1));
}

#[test]
fn recovering_a_large_log_takes_one_bounded_chunk_per_step() {
    let mut big = opts();
    big.write_buffer_size = 64 << 20;
    let value = vec![9u8; 100 * 1024];
    let mut host = MemHost::new();
    let mut engine = open(&mut host, big.clone());
    for i in 0..40_u64 {
        call(
            &mut host,
            &mut engine,
            i,
            put(format!("key{i:03}").as_bytes(), &value),
        )
        .unwrap();
    }
    drop(engine);
    host.locked = false;
    let log_bytes: usize = host
        .files
        .iter()
        .filter(|(file, _)| matches!(file, FileId::Log(_)))
        .map(|(_, data)| data.len())
        .sum();
    assert!(log_bytes > 3 << 20);

    host.reads.clear();
    host.read_alls.clear();
    host.defer = true;
    let mut engine = Engine::open(big, Time::ZERO).unwrap();
    let mut outputs = host.run(&mut engine);
    let mut steps = 0;
    while !host.deferred.is_empty() {
        outputs.extend(host.complete_deferred(&mut engine, 0));
        steps += 1;
    }
    assert!(matches!(outputs.first(), Some(Output::Ready(Ok(())))));
    assert!(
        host.read_alls
            .iter()
            .all(|file| matches!(file, FileId::Current))
    );
    let log_reads: Vec<usize> = host
        .reads
        .iter()
        .filter(|(file, _)| matches!(file, FileId::Log(_)))
        .map(|(_, len)| *len)
        .collect();
    assert!(log_reads.len() >= log_bytes / IO_CHUNK);
    assert!(log_reads.iter().all(|len| *len <= IO_CHUNK));
    assert!(steps > log_reads.len());
    host.defer = false;
    for i in 0..40_u64 {
        assert_eq!(
            call(
                &mut host,
                &mut engine,
                100 + i,
                get(format!("key{i:03}").as_bytes())
            )
            .unwrap(),
            Response::Value(Some(value.clone()))
        );
    }
}

#[test]
fn recovery_builds_tables_as_flush_jobs_and_continues_when_they_finish() {
    use crate::engine::work::JobKind;
    let mut big = opts();
    big.write_buffer_size = 64 << 20;
    let value = vec![5u8; 10 * 1024];
    let mut host = MemHost::new();
    let mut engine = open(&mut host, big.clone());
    for i in 0..40_u64 {
        call(
            &mut host,
            &mut engine,
            i,
            put(format!("key{i:03}").as_bytes(), &value),
        )
        .unwrap();
    }
    drop(engine);
    host.locked = false;

    let mut small = big;
    small.write_buffer_size = 64 * 1024;
    host.hold = Some(JobKind::Flush);
    let mut engine = Engine::open(small, Time::ZERO).unwrap();
    assert!(host.run(&mut engine).is_empty());
    assert_eq!(host.held.len(), 1);
    let outputs = host.release_jobs(&mut engine);
    assert!(matches!(outputs.first(), Some(Output::Ready(Ok(())))));
    let tables = host
        .files
        .keys()
        .filter(|f| matches!(f, FileId::Table(_)))
        .count();
    assert!(tables >= 4, "{tables} recovered tables");
    host.hold = None;
    for i in 0..40_u64 {
        assert_eq!(
            call(
                &mut host,
                &mut engine,
                100 + i,
                get(format!("key{i:03}").as_bytes())
            )
            .unwrap(),
            Response::Value(Some(value.clone()))
        );
    }
}

fn find_done(outputs: &[Output], id: u64) -> Option<&Result<Response>> {
    outputs.iter().find_map(|output| match output {
        Output::Done(op, result) if *op == OpId(id) => Some(result),
        _ => None,
    })
}

fn get_with(key: &[u8], wait: bool) -> Request {
    Request::Get {
        key: key.to_vec(),
        snapshot: None,
        options: ReadOptions {
            wait_for_pending_writes: wait,
            ..ReadOptions::default()
        },
    }
}

#[test]
fn a_read_waits_for_pending_writes_only_when_it_asks_to() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"k", b"old")).unwrap();
    host.defer = true;
    engine.handle(Time::ZERO, Input::Request(OpId(2), put(b"k", b"new")));
    engine.handle(Time::ZERO, Input::Request(OpId(3), get_with(b"k", false)));
    engine.handle(Time::ZERO, Input::Request(OpId(4), get_with(b"k", true)));
    let mut outputs = host.run(&mut engine);
    assert_eq!(
        find_done(&outputs, 3).unwrap().as_ref().unwrap(),
        &Response::Value(Some(b"old".to_vec()))
    );
    assert!(find_done(&outputs, 4).is_none());
    outputs.extend(host.complete_all_deferred(&mut engine));
    assert_eq!(
        find_done(&outputs, 4).unwrap().as_ref().unwrap(),
        &Response::Value(Some(b"new".to_vec()))
    );
}

#[test]
fn parked_reads_are_released_in_submission_order_and_not_held_by_later_writes() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    host.defer = true;
    engine.handle(Time::ZERO, Input::Request(OpId(1), put(b"k", b"1")));
    engine.handle(Time::ZERO, Input::Request(OpId(2), get_with(b"k", true)));
    engine.handle(Time::ZERO, Input::Request(OpId(3), put(b"k", b"2")));
    engine.handle(Time::ZERO, Input::Request(OpId(4), get_with(b"k", true)));
    engine.handle(
        Time::ZERO,
        Input::Request(
            OpId(5),
            Request::GetSnapshot {
                options: ReadOptions {
                    wait_for_pending_writes: true,
                    ..ReadOptions::default()
                },
            },
        ),
    );
    let outputs = host.run(&mut engine);
    assert!(find_done(&outputs, 2).is_none());
    let mut outputs = Vec::new();
    while find_done(&outputs, 2).is_none() {
        outputs.extend(host.complete_deferred(&mut engine, 0));
    }
    assert_eq!(
        find_done(&outputs, 2).unwrap().as_ref().unwrap(),
        &Response::Value(Some(b"1".to_vec()))
    );
    assert!(find_done(&outputs, 4).is_none());
    let outputs = host.complete_all_deferred(&mut engine);
    assert_eq!(
        find_done(&outputs, 4).unwrap().as_ref().unwrap(),
        &Response::Value(Some(b"2".to_vec()))
    );
    assert!(matches!(
        find_done(&outputs, 5).unwrap(),
        Ok(Response::Snapshot(_))
    ));
}

#[test]
fn a_read_that_waits_with_no_pending_writes_is_answered_at_once() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"k", b"v")).unwrap();
    assert_eq!(
        call(&mut host, &mut engine, 2, get_with(b"k", true)).unwrap(),
        Response::Value(Some(b"v".to_vec()))
    );
}

#[test]
fn returned_write_buffers_are_pooled_and_reused() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    for i in 0..20_u64 {
        call(&mut host, &mut engine, i, put(b"k", b"v")).unwrap();
    }
    let (reused, pooled) = engine.pooled_buffers();
    assert!(reused >= 15, "{reused} reuses");
    assert!((1..=4).contains(&pooled), "{pooled} pooled");
}

#[test]
fn engine_batches_queued_writes_into_one_append() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    for i in 0..4_u64 {
        engine.handle(
            Time::ZERO,
            Input::Request(OpId(i), put(b"k", &[b'a' + u8::try_from(i).unwrap()])),
        );
    }
    let mut appends = 0;
    let mut done = 0;
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                if matches!(request, IoRequest::Append(..)) {
                    appends += 1;
                }
                let result = host_execute(&mut host, request);
                engine.handle(Time::ZERO, Input::Completed(id, result));
            }
            Output::Done(_, result) => {
                result.unwrap();
                done += 1;
            }
            Output::Continue => engine.handle(Time::ZERO, Input::Continue),
            Output::Ready(_) | Output::Work(..) | Output::Abandon(_) => {}
        }
    }
    assert_eq!(done, 4);
    assert_eq!(appends, 2);
    assert_eq!(
        call(&mut host, &mut engine, 9, get(b"k")).unwrap(),
        Response::Value(Some(b"d".to_vec()))
    );
}

fn write_of(key: &[u8], len: usize, sync: bool) -> Request {
    let mut batch = WriteBatch::new();
    batch.put(key, vec![b'v'; len]);
    Request::Write { batch, sync }
}

fn acked_groups(host: &mut MemHost, engine: &mut Engine) -> Vec<Vec<OpId>> {
    let mut groups: Vec<Vec<OpId>> = Vec::new();
    let mut open_group = false;
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                open_group = false;
                let result = host_execute(host, request);
                engine.handle(Time::ZERO, Input::Completed(id, result));
            }
            Output::Done(op, result) => {
                result.unwrap();
                if !open_group {
                    groups.push(Vec::new());
                    open_group = true;
                }
                if let Some(group) = groups.last_mut() {
                    group.push(op);
                }
            }
            _ => {}
        }
    }
    groups
}

#[test]
fn a_write_group_is_capped_and_a_sync_write_does_not_join_an_async_leader() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts().write_buffer_size(64 << 20));
    let now = Time::ZERO;
    engine.handle(now, Input::Request(OpId(0), write_of(b"lead", 10, false)));
    for i in 1..=64_u64 {
        let request = write_of(&i.to_be_bytes(), 64 << 10, false);
        engine.handle(now, Input::Request(OpId(i), request));
    }
    engine.handle(now, Input::Request(OpId(100), write_of(b"sync", 10, true)));
    let groups = acked_groups(&mut host, &mut engine);
    assert_eq!(groups.iter().map(Vec::len).sum::<usize>(), 66);
    assert!(groups.iter().all(|g| g.len() <= 16), "{groups:?}");
    assert_eq!(groups.last(), Some(&vec![OpId(100)]), "{groups:?}");
}

#[test]
fn a_write_group_caps_its_record_count() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts().write_buffer_size(64 << 20));
    let now = Time::ZERO;
    for i in 0..10_000_u64 {
        let request = write_of(&i.to_be_bytes(), 1, false);
        engine.handle(now, Input::Request(OpId(i), request));
    }
    let groups = acked_groups(&mut host, &mut engine);
    assert_eq!(groups.iter().map(Vec::len).sum::<usize>(), 10_000);
    assert!(
        groups.iter().all(|g| g.len() <= 4096),
        "{:?}",
        groups.iter().map(Vec::len).collect::<Vec<_>>()
    );
}

fn host_execute(host: &mut MemHost, request: IoRequest) -> IoResult {
    host.execute_for_test(request)
}

#[test]
fn engine_latches_a_failed_log_append() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    let wal = *host
        .files
        .keys()
        .find(|f| matches!(f, FileId::Log(_)))
        .unwrap();
    host.fail_appends_to = Some(wal);
    assert!(call(&mut host, &mut engine, 1, put(b"a", b"1")).is_err());
    host.fail_appends_to = None;
    assert!(call(&mut host, &mut engine, 2, put(b"b", b"2")).is_err());
    assert_eq!(
        call(&mut host, &mut engine, 3, get(b"a")).unwrap(),
        Response::Value(None)
    );
}

#[test]
fn engine_requests_made_while_opening_wait_for_the_open() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    engine.handle(Time::ZERO, Input::Request(OpId(1), put(b"a", b"1")));
    let outputs = host.run(&mut engine);
    assert!(matches!(outputs.first(), Some(Output::Ready(Ok(())))));
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, Output::Done(OpId(1), Ok(Response::Written))))
    );
}

#[test]
fn requests_queued_while_opening_are_served_in_slices_and_capped() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    let now = Time::ZERO;
    let queued = 1 << 16;
    for i in 0..=queued {
        engine.handle(now, Input::Request(OpId(i), get(b"k")));
    }
    engine.handle(now, Input::Request(OpId(queued + 1), put(b"k", b"v")));
    let outputs = host.run(&mut engine);
    let busy: Vec<OpId> = outputs
        .iter()
        .filter_map(|o| match o {
            Output::Done(op, Err(e)) if e.kind() == ErrorKind::Busy => Some(*op),
            _ => None,
        })
        .collect();
    assert_eq!(busy, [OpId(queued), OpId(queued + 1)]);
    let answered = outputs
        .iter()
        .filter(|o| matches!(o, Output::Done(_, Ok(Response::Value(None)))))
        .count();
    assert_eq!(answered, 1 << 16);
    assert!(host.continues >= 1000, "{} continues", host.continues);
}

#[test]
fn a_request_after_the_open_waits_behind_the_queued_ones() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    let now = Time::ZERO;
    for i in 0..200 {
        engine.handle(now, Input::Request(OpId(i), put(b"k", &[b'a'; 1])));
    }
    let mut order = Vec::new();
    let mut late = false;
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                let result = host_execute(&mut host, request);
                engine.handle(now, Input::Completed(id, result));
            }
            Output::Continue => {
                if !late {
                    engine.handle(now, Input::Request(OpId(500), put(b"k", b"z")));
                    late = true;
                }
                engine.handle(now, Input::Continue);
            }
            Output::Done(op, result) => {
                result.unwrap();
                order.push(op.0);
            }
            _ => {}
        }
    }
    assert!(late);
    assert_eq!(order.last(), Some(&500));
    assert_eq!(
        call(&mut host, &mut engine, 600, get(b"k")).unwrap(),
        Response::Value(Some(b"z".to_vec()))
    );
}

#[test]
fn engine_open_honours_create_if_missing_and_error_if_exists() {
    let mut host = MemHost::new();
    let mut opt = opts();
    opt.create_if_missing = false;
    let mut engine = Engine::open(opt, Time::ZERO).unwrap();
    let outputs = host.run(&mut engine);
    assert!(
        matches!(outputs.first(), Some(Output::Ready(Err(e))) if e.kind() == ErrorKind::NotFound)
    );

    let mut host = MemHost::new();
    let engine = open(&mut host, opts());
    drop(engine);
    host.locked = false;
    let mut opt = opts();
    opt.error_if_exists = true;
    let mut engine = Engine::open(opt, Time::ZERO).unwrap();
    let outputs = host.run(&mut engine);
    assert!(
        matches!(outputs.first(), Some(Output::Ready(Err(e))) if e.kind() == ErrorKind::AlreadyExists)
    );
}

#[test]
fn recovered_log_records_are_persisted_before_the_log_is_dropped() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    drop(engine);
    host.locked = false;

    let engine = open(&mut host, opts());
    drop(engine);
    host.locked = false;

    let mut engine = open(&mut host, opts());
    assert_eq!(
        call(&mut host, &mut engine, 2, get(b"a")).unwrap(),
        Response::Value(Some(b"1".to_vec()))
    );
    assert!(host.files.keys().any(|f| matches!(f, FileId::Table(_))));
    drop(engine);
    host.locked = false;

    let mut engine = open(&mut host, opts());
    assert_eq!(
        call(&mut host, &mut engine, 3, get(b"a")).unwrap(),
        Response::Value(Some(b"1".to_vec()))
    );
}

#[test]
fn a_failed_open_of_a_file_is_not_followed_by_a_close_of_it() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, Request::Close { flush: true }).unwrap();
    host.files
        .retain(|file, _| !matches!(file, FileId::Manifest(_)));
    host.trace.clear();
    host.opens = 0;
    host.closes = 0;
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    host.run(&mut engine);
    assert!(engine.status().error().is_some());
    assert!(
        !host.trace.iter().any(|line| line.contains("Close(")),
        "{:?}",
        host.trace
    );
    assert!(host.open.is_empty());
}

#[test]
fn a_duplicate_completion_is_ignored_without_disturbing_the_engine() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    engine.handle(Time::ZERO, Input::Request(OpId(1), put(b"a", b"1")));
    let mut outputs = Vec::new();
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                let result = host.execute_for_test(request);
                let now = Time::ZERO;
                engine.handle(now, Input::Completed(id, result));
                engine.handle(now, Input::Completed(id, Ok(IoDone::Done)));
            }
            other => outputs.push(other),
        }
    }
    assert!(is_written(find_done(&outputs, 1)));
    assert_eq!(
        call(&mut host, &mut engine, 2, get(b"a")).unwrap(),
        Response::Value(Some(b"1".to_vec()))
    );
}

fn is_written(result: Option<&Result<Response>>) -> bool {
    matches!(result, Some(Ok(Response::Written)))
}

#[test]
fn a_report_for_an_unknown_job_is_ignored_without_disturbing_the_engine() {
    use crate::engine::work::{JobOutput, JobReport, WorkId};
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    engine.handle(
        Time::ZERO,
        Input::Work(
            WorkId(999),
            JobReport::Done(JobOutput::failing(closed_status())),
        ),
    );
    engine.handle(
        Time::ZERO,
        Input::Completed(IoId(999_999), Ok(IoDone::Done)),
    );
    assert!(host.run(&mut engine).is_empty());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
}

fn drive_holding_continues(
    host: &mut MemHost,
    engine: &mut Engine,
    done: &mut rustc_hash::FxHashMap<u64, Result<Response>>,
) -> usize {
    let mut continues = 0;
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                let result = host.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(id, result));
            }
            Output::Done(op, result) => {
                done.insert(op.0, result);
            }
            Output::Continue => continues += 1,
            _ => {}
        }
    }
    continues
}

#[test]
fn requests_still_backlogged_when_the_database_closes_are_answered() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    for i in 0..100 {
        engine.handle(Time::ZERO, Input::Request(OpId(i), get(b"k")));
    }
    let mut done = rustc_hash::FxHashMap::default();
    let mut continues = drive_holding_continues(&mut host, &mut engine, &mut done);
    assert!(continues > 0);
    engine.handle(
        Time::ZERO,
        Input::Request(OpId(1000), Request::Close { flush: false }),
    );
    for i in 0..200 {
        engine.handle(Time::ZERO, Input::Request(OpId(2000 + i), get(b"k")));
    }
    loop {
        continues += drive_holding_continues(&mut host, &mut engine, &mut done);
        if continues == 0 {
            break;
        }
        continues -= 1;
        engine.handle(Time::ZERO, Input::Continue);
    }
    assert!(matches!(engine.status(), Status::Closed));
    let expected = (0..100).chain([1000]).chain(2000..2200);
    let missing: Vec<u64> = expected.filter(|op| !done.contains_key(op)).collect();
    assert!(missing.is_empty(), "unanswered: {missing:?}");
}

#[test]
fn a_cancel_reaches_a_request_waiting_in_the_backlog() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    for i in 0..200 {
        engine.handle(Time::ZERO, Input::Request(OpId(i), get(b"k")));
    }
    let mut done = rustc_hash::FxHashMap::default();
    let continues = drive_holding_continues(&mut host, &mut engine, &mut done);
    assert!(continues > 0);
    assert!(!done.contains_key(&150));
    engine.handle(
        Time::ZERO,
        Input::Request(OpId(500), Request::Cancel(OpId(150))),
    );
    drive_holding_continues(&mut host, &mut engine, &mut done);
    assert!(matches!(done.get(&500), Some(Ok(Response::Cancelled))));
    assert!(matches!(done.get(&150), Some(Err(e)) if e.kind() == ErrorKind::Cancelled));
    for _ in 0..continues {
        engine.handle(Time::ZERO, Input::Continue);
    }
    host.run(&mut engine);
}

#[test]
fn a_cancel_reaches_a_flush_waiting_in_the_backlog() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    for i in 0..200 {
        engine.handle(Time::ZERO, Input::Request(OpId(i), get(b"k")));
    }
    engine.handle(Time::ZERO, Input::Request(OpId(300), Request::Flush));
    engine.handle(Time::ZERO, Input::Request(OpId(301), Request::WaitIdle));
    let mut done = rustc_hash::FxHashMap::default();
    let continues = drive_holding_continues(&mut host, &mut engine, &mut done);
    assert!(continues > 0);
    assert!(!done.contains_key(&300) && !done.contains_key(&301));
    for (cancel, target) in [(500, 300), (501, 301)] {
        engine.handle(
            Time::ZERO,
            Input::Request(OpId(cancel), Request::Cancel(OpId(target))),
        );
    }
    drive_holding_continues(&mut host, &mut engine, &mut done);
    for target in [300, 301] {
        assert!(matches!(done.get(&target), Some(Err(e)) if e.kind() == ErrorKind::Cancelled));
    }
    for _ in 0..continues {
        engine.handle(Time::ZERO, Input::Continue);
    }
    host.run(&mut engine);
}

#[test]
fn writes_backlogged_while_opening_are_refused_past_the_queue_limit() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts().max_queued_write_bytes(32), Time::ZERO).unwrap();
    let value = vec![1u8; 100];
    for id in 1..=3 {
        engine.handle(Time::ZERO, Input::Request(OpId(id), put(b"a", &value)));
    }
    let outputs = host.run(&mut engine);
    assert!(is_written(find_done(&outputs, 1)));
    for id in 2..=3 {
        assert!(matches!(find_done(&outputs, id), Some(Err(e)) if e.kind() == ErrorKind::Busy));
    }
    assert!(is_written(Some(&call(
        &mut host,
        &mut engine,
        4,
        put(b"b", &value)
    ))));
}

#[test]
fn a_current_file_that_vanishes_after_the_listing_fails_the_open_clearly() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, Request::Close { flush: true }).unwrap();
    host.vanish_on_read_all = Some(FileId::Current);
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    host.run(&mut engine);
    let error = engine.status().error().cloned().unwrap();
    assert_eq!(error.kind(), ErrorKind::Corruption);
    assert!(error.to_string().contains("CURRENT was listed"), "{error}");
}

#[test]
fn wait_idle_is_answered_once_the_write_slowdown_delay_ends() {
    let mut opt = opts();
    opt.write_buffer_size = 1 << 20;
    opt.l0_compaction_trigger = 1;
    opt.l0_slowdown_writes_trigger = 1;
    opt.l0_stop_writes_trigger = 8;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt);
    for (id, value) in [(1, b"1"), (3, b"2")] {
        call(&mut host, &mut engine, id, put(b"a", value)).unwrap();
        call(&mut host, &mut engine, id + 1, Request::Flush).unwrap();
    }
    host.hold = Some(JobKind::Compaction);
    host.ticks = false;
    call(&mut host, &mut engine, 7, put(b"a", b"3")).unwrap();
    call(&mut host, &mut engine, 8, Request::Flush).unwrap();
    assert_eq!(host.held.len(), 1);
    let now = Time::ZERO;
    engine.handle(now, Input::Request(OpId(5), Request::WaitIdle));
    engine.handle(now, Input::Request(OpId(6), put(b"b", b"3")));
    let mut outputs = host.run(&mut engine);
    assert!(engine.deadline().is_some());
    host.hold = None;
    outputs.extend(host.release_jobs(&mut engine));
    assert!(find_done(&outputs, 5).is_none());
    host.ticks = true;
    outputs.extend(host.run(&mut engine));
    assert!(matches!(find_done(&outputs, 6), Some(Ok(_))));
    assert!(matches!(find_done(&outputs, 5), Some(Ok(Response::Idle))));
}

#[test]
fn wait_idle_behind_a_filling_write_waits_for_the_flush_it_starts() {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt);
    host.defer = true;
    let now = Time::ZERO;
    engine.handle(now, Input::Request(OpId(1), put(b"big", &[b'x'; 6000])));
    engine.handle(now, Input::Request(OpId(2), Request::WaitIdle));
    let mut outputs = host.run(&mut engine);
    while find_done(&outputs, 2).is_none() && !host.deferred.is_empty() {
        let creating_log = matches!(
            host.deferred.front(),
            Some((_, IoRequest::Create(FileId::Log(_))))
        );
        outputs.extend(host.complete_deferred(&mut engine, 0));
        if creating_log {
            assert!(
                find_done(&outputs, 2).is_none(),
                "idle while a flush starts"
            );
        }
    }
    assert!(matches!(find_done(&outputs, 2), Some(Ok(Response::Idle))));
    assert!(host.files.keys().any(|f| matches!(f, FileId::Table(_))));
}

#[test]
fn regression_reusing_the_previous_log_never_moves_the_log_number_back() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts().reuse_logs(true));
    call(&mut host, &mut engine, 1, put(b"k", b"v")).unwrap();
    drop(engine);
    host.locked = false;

    let log = host
        .files
        .keys()
        .find_map(|file| match file {
            FileId::Log(n) => Some(*n),
            _ => None,
        })
        .expect("a log");
    let manifest = *host
        .files
        .keys()
        .find(|file| matches!(file, FileId::Manifest(_)))
        .expect("a manifest");
    let later = |by: u64| FileNum::new(log.get() + by).expect("file number");
    let mut edit = crate::versions::edit::VersionEdit::new();
    edit.set_comparator_name(opts().cmp.name());
    edit.set_log_num(Some(later(5)));
    edit.set_prev_log_num(Some(log));
    edit.set_next_file(later(10));
    edit.set_last_seq(SequenceNumber::ZERO);
    let mut writer = crate::log::LogWriter::new();
    writer.add_record(&edit.encode());
    host.files.insert(manifest, writer.take_buffered());

    let mut engine = open(&mut host, opts().reuse_logs(true));
    assert_eq!(
        call(&mut host, &mut engine, 2, get(b"k")).unwrap(),
        Response::Value(Some(b"v".to_vec()))
    );
}

#[test]
fn regression_a_clock_set_back_does_not_prolong_a_slowed_write_or_a_lock_retry() {
    let late = Time::from_nanos(1 << 50);
    let early = Time::from_nanos(1 << 40);

    let mut opt = opts();
    opt.l0_compaction_trigger = 1;
    opt.l0_slowdown_writes_trigger = 1;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt);
    for id in [1, 3, 7] {
        host.hold = (id == 7).then_some(JobKind::Compaction);
        call(&mut host, &mut engine, id, put(b"a", b"1")).unwrap();
        call(&mut host, &mut engine, id + 1, Request::Flush).unwrap();
    }
    host.ticks = false;
    engine.handle(late, Input::Request(OpId(5), put(b"b", b"2")));
    assert!(engine.deadline().is_some_and(|at| at > late));
    engine.handle(early, Input::Tick);
    let outputs = host.run(&mut engine);
    assert!(is_written(find_done(&outputs, 5)));

    let mut host = MemHost::new();
    host.locked = true;
    let mut engine = Engine::open(opts().lock_retry(Duration::from_millis(50)), late).unwrap();
    refuse_lock(&mut host, &mut engine, late);
    engine.handle(early, Input::Tick);
    refuse_lock(&mut host, &mut engine, early);
    let after_window = early.saturating_add(Duration::from_millis(50));
    engine.handle(after_window, Input::Tick);
    refuse_lock(&mut host, &mut engine, after_window);
    assert!(engine.status().error().is_some());
}
