use crate::engine::Time;
use crate::engine::core::{Input, IterId, IterStep, OpId, Output, Request, Response};
use crate::engine::io::{FileId, IoRequest};
use crate::engine::machine::{Engine, Status};
use crate::engine::test_host::{MemHost, call, get, open, opts, put};
use crate::engine::work::JobKind;
use crate::engine::write_batch::WriteBatch;
use crate::options::Options;
use crate::util::error::{ErrorKind, Result};
use std::collections::BTreeMap;

fn submit(engine: &mut Engine, id: u64, request: Request) {
    engine.handle(Time::ZERO, Input::Request(OpId(id), request));
}

fn answer(outputs: &[Output], id: u64) -> Option<&Result<Response>> {
    outputs.iter().find_map(|output| match output {
        Output::Done(op, result) if *op == OpId(id) => Some(result),
        _ => None,
    })
}

fn is_closed_error(result: Option<&Result<Response>>) -> bool {
    matches!(result, Some(Err(e)) if e.kind() == ErrorKind::Closed)
}

fn is_closed(result: Option<&Result<Response>>) -> bool {
    matches!(result, Some(Ok(Response::Closed)))
}

fn is_written(result: Option<&Result<Response>>) -> bool {
    matches!(result, Some(Ok(Response::Written)))
}

fn is_flushed(result: Option<&Result<Response>>) -> bool {
    matches!(result, Some(Ok(Response::Flushed)))
}

fn assert_released(host: &MemHost) {
    assert!(!host.locked, "the lock was not released");
    assert!(
        host.io_after_unlock.is_empty(),
        "I/O after unlock: {:?}",
        host.io_after_unlock
    );
    assert!(host.deferred.is_empty());
}

fn table_count(host: &MemHost) -> usize {
    host.files
        .keys()
        .filter(|file| matches!(file, FileId::Table(_)))
        .count()
}

fn reopened_values(host: &mut MemHost, keys: &[&[u8]]) -> Vec<Option<Vec<u8>>> {
    host.defer = false;
    host.hold = None;
    host.held.clear();
    let mut engine = open(host, opts());
    keys.iter()
        .zip(1000_u64..)
        .map(
            |(key, id)| match call(host, &mut engine, id, get(key)).unwrap() {
                Response::Value(value) => value,
                other => panic!("unexpected {other:?}"),
            },
        )
        .collect()
}

#[test]
fn close_after_a_write_and_a_flush_back_to_back_answers_all_before_unlocking() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    submit(&mut engine, 1, put(b"a", b"1"));
    submit(&mut engine, 2, Request::Flush);
    submit(&mut engine, 3, Request::Close { flush: true });
    let outputs = host.run(&mut engine);
    assert!(is_written(answer(&outputs, 1)));
    assert!(is_flushed(answer(&outputs, 2)));
    assert!(is_closed(answer(&outputs, 3)));
    assert_released(&host);
    assert_eq!(table_count(&host), 1);
    assert_eq!(reopened_values(&mut host, &[b"a"]), [Some(b"1".to_vec())]);
}

#[test]
fn close_flushes_for_a_flush_waiter_that_arrived_before_it() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    host.defer = true;
    submit(&mut engine, 2, Request::Flush);
    let mut outputs = host.run(&mut engine);
    submit(&mut engine, 3, Request::Close { flush: true });
    outputs.extend(host.run(&mut engine));
    outputs.extend(host.complete_all_deferred(&mut engine));
    assert!(is_flushed(answer(&outputs, 2)));
    assert!(is_closed(answer(&outputs, 3)));
    assert_released(&host);
    assert_eq!(reopened_values(&mut host, &[b"a"]), [Some(b"1".to_vec())]);
}

#[test]
fn close_answers_a_parked_flush_when_the_pending_write_adds_nothing() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    host.defer = true;
    submit(
        &mut engine,
        1,
        Request::Write {
            batch: WriteBatch::new(),
            sync: false,
        },
    );
    let mut outputs = host.run(&mut engine);
    submit(&mut engine, 2, Request::Flush);
    outputs.extend(host.run(&mut engine));
    submit(&mut engine, 3, Request::Close { flush: true });
    outputs.extend(host.run(&mut engine));
    outputs.extend(host.complete_all_deferred(&mut engine));
    assert!(answer(&outputs, 2).is_some());
    assert!(is_closed(answer(&outputs, 3)));
}

#[test]
fn close_without_flush_fails_a_flush_waiter_and_leaves_the_data_in_the_log() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    host.defer = true;
    submit(&mut engine, 2, Request::Flush);
    let mut outputs = host.run(&mut engine);
    submit(&mut engine, 3, Request::Close { flush: false });
    outputs.extend(host.run(&mut engine));
    assert!(is_closed_error(answer(&outputs, 2)));
    assert!(answer(&outputs, 3).is_none());
    outputs.extend(host.complete_all_deferred(&mut engine));
    assert!(is_closed(answer(&outputs, 3)));
    assert_released(&host);
    assert_eq!(table_count(&host), 0);
    assert_eq!(reopened_values(&mut host, &[b"a"]), [Some(b"1".to_vec())]);
}

#[test]
fn close_completes_the_write_in_flight_and_the_queued_ones() {
    for flush in [true, false] {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        host.defer = true;
        submit(&mut engine, 1, put(b"a", b"1"));
        let mut outputs = host.run(&mut engine);
        submit(&mut engine, 2, put(b"b", b"2"));
        submit(&mut engine, 3, put(b"c", b"3"));
        outputs.extend(host.run(&mut engine));
        submit(&mut engine, 4, Request::Close { flush });
        outputs.extend(host.run(&mut engine));
        assert!(answer(&outputs, 1).is_none());
        assert!(answer(&outputs, 4).is_none());
        outputs.extend(host.complete_all_deferred(&mut engine));
        for id in 1..=3 {
            assert!(is_written(answer(&outputs, id)), "write {id}");
        }
        assert!(is_closed(answer(&outputs, 4)));
        assert_released(&host);
        assert_eq!(table_count(&host) > 0, flush);
        assert_eq!(
            reopened_values(&mut host, &[b"a", b"b", b"c"]),
            [
                Some(b"1".to_vec()),
                Some(b"2".to_vec()),
                Some(b"3".to_vec())
            ]
        );
    }
}

#[test]
fn close_fails_queued_writes_stalled_on_a_full_level_zero() {
    for flush in [true, false] {
        let mut host = MemHost::new();
        host.hold = Some(JobKind::Compaction);
        let mut engine = open(&mut host, small_buffer());
        let write = |round: u64| {
            let mut batch = WriteBatch::new();
            batch.put(
                format!("key{:05}", round % 50).as_bytes(),
                format!("v{round}-{}", "p".repeat(200)).as_bytes(),
            );
            Request::Write { batch, sync: false }
        };
        let mut round = 0_u64;
        loop {
            submit(&mut engine, round, write(round));
            let outputs = host.run(&mut engine);
            if answer(&outputs, round).is_none() {
                break;
            }
            round += 1;
            assert!(round < 100_000, "level zero never filled");
        }
        let blocked = round;
        submit(&mut engine, blocked + 1, write(blocked + 1));
        let mut outputs = host.run(&mut engine);
        submit(&mut engine, 1_000_000, Request::Close { flush });
        outputs.extend(host.run(&mut engine));
        assert!(is_closed_error(answer(&outputs, blocked)));
        assert!(is_closed_error(answer(&outputs, blocked + 1)));
        assert!(is_closed(answer(&outputs, 1_000_000)));
        assert!(host.release_jobs(&mut engine).is_empty());
        assert_released(&host);
        let keys: Vec<String> = (0..blocked.min(50)).map(|i| format!("key{i:05}")).collect();
        let refs: Vec<&[u8]> = keys.iter().map(String::as_bytes).collect();
        assert!(
            reopened_values(&mut host, &refs)
                .iter()
                .all(Option::is_some)
        );
    }
}

#[test]
fn close_fails_idle_waiters_manual_compactions_and_later_requests() {
    for flush in [true, false] {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
        host.defer = true;
        let range = || Request::CompactRange {
            from: None,
            to: None,
        };
        submit(&mut engine, 2, range());
        submit(&mut engine, 3, range());
        submit(&mut engine, 4, Request::WaitIdle);
        let mut outputs = host.run(&mut engine);
        submit(&mut engine, 5, Request::Close { flush });
        submit(&mut engine, 6, get(b"a"));
        submit(&mut engine, 7, Request::Close { flush });
        outputs.extend(host.run(&mut engine));
        for id in [2, 3, 4, 6, 7] {
            assert!(is_closed_error(answer(&outputs, id)), "op {id}");
        }
        assert!(answer(&outputs, 5).is_none());
        outputs.extend(host.complete_all_deferred(&mut engine));
        assert!(is_closed(answer(&outputs, 5)));
        submit(&mut engine, 8, get(b"a"));
        outputs.extend(host.run(&mut engine));
        assert!(is_closed_error(answer(&outputs, 8)));
        assert_released(&host);
        assert_eq!(reopened_values(&mut host, &[b"a"]), [Some(b"1".to_vec())]);
    }
}

#[test]
fn close_fails_an_iterator_step_in_flight_and_waits_for_its_read() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    call(&mut host, &mut engine, 2, Request::Close { flush: true }).unwrap();
    let mut engine = open(&mut host, opts());
    let new = Request::NewIterator {
        bounds: crate::cursor::Bounds::all(),
        snapshot: None,
        options: crate::ReadOptions::default(),
    };
    let Response::Iterator(id) = call(&mut host, &mut engine, 3, new).unwrap() else {
        panic!("expected an iterator");
    };
    host.defer = true;
    let step = Request::Iter {
        id: IterId(id.0),
        step: IterStep::SeekFirst,
    };
    submit(&mut engine, 4, step);
    let mut outputs = host.run(&mut engine);
    assert!(!host.deferred.is_empty(), "the step needed a read");
    submit(&mut engine, 5, Request::Close { flush: false });
    outputs.extend(host.run(&mut engine));
    assert!(is_closed_error(answer(&outputs, 4)));
    assert!(answer(&outputs, 5).is_none());
    outputs.extend(host.complete_all_deferred(&mut engine));
    assert!(is_closed(answer(&outputs, 5)));
    assert_released(&host);
}

#[test]
fn a_close_without_flush_abandons_the_flush_job_and_a_late_report_is_ignored() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    host.hold = Some(JobKind::Flush);
    submit(&mut engine, 2, Request::Flush);
    host.run(&mut engine);
    let (id, job) = host.held.remove(0);
    let report = job.run();
    submit(&mut engine, 3, Request::Close { flush: false });
    let outputs = host.run(&mut engine);
    assert_eq!(host.abandoned, vec![id]);
    assert!(is_closed(answer(&outputs, 3)));
    engine.handle(Time::ZERO, Input::Work(id, report));
    assert!(host.run(&mut engine).is_empty());
    assert_released(&host);
}

#[test]
fn close_waits_for_a_flush_job_only_when_it_flushes() {
    for flush in [true, false] {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
        host.hold = Some(JobKind::Flush);
        submit(&mut engine, 2, Request::Flush);
        let mut outputs = host.run(&mut engine);
        assert_eq!(host.held.len(), 1);
        let job = host.held[0].0;
        submit(&mut engine, 3, Request::Close { flush });
        outputs.extend(host.run(&mut engine));
        assert_eq!(host.abandoned, if flush { vec![] } else { vec![job] });
        assert_eq!(answer(&outputs, 3).is_some(), !flush);
        outputs.extend(host.release_jobs(&mut engine));
        assert!(is_closed(answer(&outputs, 3)));
        assert_eq!(is_flushed(answer(&outputs, 2)), flush);
        assert_released(&host);
        assert_eq!(table_count(&host) == 1, flush);
        assert_eq!(reopened_values(&mut host, &[b"a"]), [Some(b"1".to_vec())]);
    }
}

fn small_buffer() -> Options {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    opt.max_file_size = 8192;
    opt
}

#[test]
fn close_does_not_wait_for_a_running_compaction_job() {
    for flush in [true, false] {
        let mut host = MemHost::new();
        host.hold = Some(JobKind::Compaction);
        let mut engine = open(&mut host, small_buffer());
        let mut acknowledged = BTreeMap::new();
        let mut round = 0_u64;
        while host.held.is_empty() {
            let key = format!("key{:05}", round % 300);
            let text = format!("v{round}-{}", "p".repeat(40));
            let mut batch = WriteBatch::new();
            batch.put(key.as_bytes(), text.as_bytes());
            let request = Request::Write { batch, sync: false };
            call(&mut host, &mut engine, round, request).unwrap();
            acknowledged.insert(key, text);
            round += 1;
        }
        let job = host.held[0].0;
        submit(&mut engine, 1_000_000, Request::Close { flush });
        let outputs = host.run(&mut engine);
        assert_eq!(host.abandoned, vec![job]);
        assert!(host.held.is_empty());
        assert!(is_closed(answer(&outputs, 1_000_000)));
        let late = host.release_jobs(&mut engine);
        assert!(late.is_empty());
        assert_released(&host);
        let keys: Vec<&[u8]> = acknowledged.keys().map(String::as_bytes).collect();
        let expected: Vec<_> = acknowledged
            .values()
            .map(|text| Some(text.clone().into_bytes()))
            .collect();
        assert_eq!(reopened_values(&mut host, &keys), expected);
    }
}

#[test]
fn close_completes_one_storage_request_at_a_time_in_any_order() {
    for from_the_back in [false, true] {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        host.defer = true;
        submit(&mut engine, 1, put(b"a", b"1"));
        let mut outputs = host.run(&mut engine);
        submit(&mut engine, 2, Request::Close { flush: true });
        outputs.extend(host.run(&mut engine));
        while !host.deferred.is_empty() {
            assert!(answer(&outputs, 2).is_none(), "closed with I/O in flight");
            let index = if from_the_back {
                host.deferred.len() - 1
            } else {
                0
            };
            outputs.extend(host.complete_deferred(&mut engine, index));
        }
        assert!(is_written(answer(&outputs, 1)));
        assert!(is_closed(answer(&outputs, 2)));
        assert_released(&host);
        assert_eq!(reopened_values(&mut host, &[b"a"]), [Some(b"1".to_vec())]);
    }
}

#[test]
fn close_with_a_failing_flush_unlocks_and_reports_the_error() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    host.fail_appends_matching = Some(|file| matches!(file, FileId::Table(_)));
    submit(&mut engine, 2, Request::Close { flush: true });
    let outputs = host.run(&mut engine);
    assert!(matches!(answer(&outputs, 2), Some(Err(e)) if e.kind() == ErrorKind::Io));
    assert_released(&host);
    host.fail_appends_matching = None;
    assert_eq!(reopened_values(&mut host, &[b"a"]), [Some(b"1".to_vec())]);
}

#[test]
fn a_failed_open_needs_no_close_and_keeps_its_error() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(Options::default(), Time::ZERO).unwrap();
    host.run(&mut engine);
    assert!(
        !matches!(engine.status(), Status::Opening)
            && !matches!(engine.status(), Status::Ready)
            && !matches!(engine.status(), Status::Closed)
    );
    assert!(!engine.needs_close());
    let error = engine.status().error().cloned().unwrap();
    submit(&mut engine, 1, Request::Flush);
    assert!(matches!(answer(&host.run(&mut engine), 1), Some(Err(e)) if *e == error));
}

#[test]
fn regression_a_failed_open_is_reported_after_the_lock_is_released() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(Options::default(), Time::ZERO).unwrap();
    submit(&mut engine, 1, Request::Flush);
    let mut unlock = None;
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, IoRequest::Unlock, _) => unlock = Some(id),
            Output::Io(id, request, _) => {
                let result = host.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(id, result));
            }
            other => panic!("{other:?} before the lock was released"),
        }
    }
    submit(&mut engine, 2, Request::Close { flush: true });
    assert!(engine.poll().is_none());
    let result = host.execute_for_test(IoRequest::Unlock);
    engine.handle(Time::ZERO, Input::Completed(unlock.unwrap(), result));
    let outputs = host.run(&mut engine);
    assert!(matches!(outputs[0], Output::Ready(Err(_))));
    assert!(matches!(answer(&outputs, 1), Some(Err(_))));
    assert!(matches!(answer(&outputs, 2), Some(Err(_))));
    assert_eq!(outputs.len(), 3);
}

fn assert_open_aborted(outputs: &[Output], close: u64) {
    assert!(
        outputs
            .iter()
            .any(|output| matches!(output, Output::Ready(Err(e)) if e.kind() == ErrorKind::Closed))
    );
    assert!(is_closed(answer(outputs, close)));
}

#[test]
fn a_close_made_while_opening_aborts_the_open_and_fails_what_was_queued() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    submit(&mut engine, 1, put(b"a", b"1"));
    assert!(matches!(engine.status(), Status::Opening) && engine.needs_close());
    submit(&mut engine, 2, Request::Close { flush: false });
    assert!(matches!(engine.status(), Status::Opening) && !engine.needs_close());
    submit(&mut engine, 3, Request::Flush);
    let outputs = host.run(&mut engine);
    assert_open_aborted(&outputs, 2);
    assert!(is_closed_error(answer(&outputs, 1)));
    assert!(is_closed_error(answer(&outputs, 3)));
    assert!(
        matches!(engine.status(), Status::Closed)
            && !matches!(engine.status(), Status::Ready)
            && engine.status().error().is_none()
    );
    assert!(host.files.is_empty());
    submit(&mut engine, 4, Request::Flush);
    assert!(is_closed_error(answer(&host.run(&mut engine), 4)));
    assert_released(&host);
}

#[test]
fn a_close_made_mid_recovery_stops_at_the_next_completion_and_unlocks() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    drop(engine);
    host.locked = false;
    let before = host.files.clone();

    host.defer = true;
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    host.run(&mut engine);
    host.complete_deferred(&mut engine, 0);
    submit(&mut engine, 2, put(b"b", b"2"));
    submit(&mut engine, 3, Request::Close { flush: true });
    assert!(matches!(engine.status(), Status::Opening));
    let mut outputs = host.complete_deferred(&mut engine, 0);
    outputs.extend(host.complete_all_deferred(&mut engine));
    assert_open_aborted(&outputs, 3);
    assert!(is_closed_error(answer(&outputs, 2)));
    assert!(matches!(engine.status(), Status::Closed));
    assert_eq!(host.files, before);
    assert_released(&host);
}

#[test]
fn a_close_made_while_recovery_builds_a_table_abandons_the_job() {
    use crate::engine::work::JobKind;
    let mut big = opts();
    big.write_buffer_size = 64 << 20;
    let value = vec![5u8; 10 * 1024];
    let mut host = MemHost::new();
    let mut engine = open(&mut host, big.clone());
    for i in 0..40_u64 {
        let key = format!("key{i:03}");
        call(&mut host, &mut engine, i, put(key.as_bytes(), &value)).unwrap();
    }
    drop(engine);
    host.locked = false;
    let before = host.files.clone();

    let mut small = big;
    small.write_buffer_size = 64 * 1024;
    host.hold = Some(JobKind::Flush);
    let mut engine = Engine::open(small, Time::ZERO).unwrap();
    assert!(host.run(&mut engine).is_empty());
    assert_eq!(host.held.len(), 1);
    submit(&mut engine, 500, Request::Close { flush: false });
    let outputs = host.run(&mut engine);
    assert_open_aborted(&outputs, 500);
    assert!(host.held.is_empty());
    assert_eq!(host.abandoned.len(), 1);
    assert!(matches!(engine.status(), Status::Closed));
    assert_eq!(host.files, before);
    assert_released(&host);
}

#[test]
fn a_close_made_while_waiting_to_retry_the_lock_ends_without_unlocking() {
    let mut host = MemHost::new();
    host.locked = true;
    let start = Time::ZERO;
    let options = opts().lock_retry(std::time::Duration::from_secs(5));
    let mut engine = Engine::open(options, start).unwrap();
    while let Some(output) = engine.poll() {
        if let Output::Io(id, request, _) = output {
            let result = host.execute_for_test(request);
            engine.handle(start, Input::Completed(id, result));
        }
    }
    assert!(engine.deadline().is_some());
    submit(&mut engine, 1, Request::Close { flush: false });
    let outputs: Vec<Output> = std::iter::from_fn(|| engine.poll()).collect();
    assert_open_aborted(&outputs, 1);
    assert!(matches!(engine.status(), Status::Closed) && engine.deadline().is_none());
    assert!(host.locked);
}

fn poll_without_continuing(host: &mut MemHost, engine: &mut Engine) -> (Vec<u64>, usize) {
    let (mut answered, mut continues) = (Vec::new(), 0);
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                let result = host.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(id, result));
            }
            Output::Done(op, _) => answered.push(op.0),
            Output::Continue => continues += 1,
            _ => {}
        }
    }
    (answered, continues)
}

#[test]
fn regression_nothing_is_answered_after_the_close() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    for id in 0..100 {
        submit(&mut engine, id, get(b"k"));
    }
    let (mut answered, continues) = poll_without_continuing(&mut host, &mut engine);
    assert_eq!(continues, 1);
    submit(&mut engine, 500, Request::Close { flush: false });
    for id in 501..601 {
        submit(&mut engine, id, get(b"k"));
    }
    engine.handle(Time::ZERO, Input::Continue);
    answered.extend(poll_without_continuing(&mut host, &mut engine).0);
    assert_eq!(answered.len(), 201);
    assert_eq!(answered.last(), Some(&500));
}

#[test]
fn regression_a_closed_engine_asks_for_no_more_continues() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    let mut batch = WriteBatch::new();
    for i in 0..5000 {
        batch.delete(format!("k{i:05}"));
    }
    call(
        &mut host,
        &mut engine,
        1,
        Request::Write { batch, sync: false },
    )
    .unwrap();
    let iterators: Vec<IterId> = (2..5)
        .map(|op| {
            let request = Request::new_iterator(None);
            match call(&mut host, &mut engine, op, request).unwrap() {
                Response::Iterator(id) => id,
                other => panic!("unexpected {other:?}"),
            }
        })
        .collect();
    for (op, id) in (10..).zip(iterators) {
        let step = IterStep::SeekFirst;
        submit(&mut engine, op, Request::Iter { id, step });
    }
    assert_eq!(poll_without_continuing(&mut host, &mut engine).1, 1);
    submit(&mut engine, 20, Request::Close { flush: false });
    poll_without_continuing(&mut host, &mut engine);
    assert!(matches!(engine.status(), Status::Closed));
    for _ in 0..3 {
        engine.handle(Time::ZERO, Input::Continue);
        assert!(engine.poll().is_none());
    }
}
