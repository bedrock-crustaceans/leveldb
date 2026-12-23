use super::{
    answer, compaction_held_engine, crash_copy, fail_deferred, is_table_create, opts,
    run_until_compaction_output_create, small_buffer, submit, try_open, value_of,
};
use crate::engine::OpId;
use crate::engine::Time;
use crate::engine::core::{Output, Request, Response};
use crate::engine::io::FileId;
use crate::engine::io::IoRequest;
use crate::engine::machine::Engine;
use crate::engine::test_host::{MemHost, call, get, open, put};
use crate::engine::work::JobKind;
use crate::engine::write_batch::WriteBatch;
use crate::util::error::{Error, ErrorKind};

#[test]
fn regression_dur13_a_missing_current_with_only_logs_replays_them() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"k", b"acked")).unwrap();
    call(&mut host, &mut engine, 2, Request::Close { flush: false }).unwrap();
    host.files.retain(|file, _| matches!(file, FileId::Log(_)));
    let mut engine = open(&mut host, opts());
    assert_eq!(
        value_of(&mut host, &mut engine, 3, b"k"),
        Some(b"acked".to_vec())
    );
    call(&mut host, &mut engine, 4, put(b"k", b"new")).unwrap();
    call(&mut host, &mut engine, 5, Request::Close { flush: false }).unwrap();
    let mut engine = open(&mut host, opts());
    assert_eq!(
        value_of(&mut host, &mut engine, 6, b"k"),
        Some(b"new".to_vec())
    );
}

#[test]
fn regression_dur13_a_missing_current_replays_every_log_and_keeps_sequences_monotonic() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    for i in 0..3_u64 {
        call(&mut host, &mut engine, 10 + i, put(b"pad", b"x")).unwrap();
        call(&mut host, &mut engine, 20 + i, Request::Flush).unwrap();
    }
    call(&mut host, &mut engine, 1, put(b"k", b"old")).unwrap();
    call(&mut host, &mut engine, 2, Request::Close { flush: false }).unwrap();
    host.files.remove(&FileId::Current);
    let mut engine = open(&mut host, opts());
    assert_eq!(
        value_of(&mut host, &mut engine, 3, b"k"),
        Some(b"old".to_vec())
    );
    call(&mut host, &mut engine, 4, put(b"k", b"new")).unwrap();
    call(&mut host, &mut engine, 5, Request::Close { flush: false }).unwrap();
    let mut engine = open(&mut host, opts());
    assert_eq!(
        value_of(&mut host, &mut engine, 6, b"k"),
        Some(b"new".to_vec())
    );
}

#[test]
fn regression_dur7_current_naming_a_missing_manifest_is_corruption() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    call(&mut host, &mut engine, 2, Request::Close { flush: true }).unwrap();
    host.files.retain(|f, _| !matches!(f, FileId::Manifest(_)));
    host.locked = false;
    let Err(err) = try_open(&mut host, opts()) else {
        panic!("open succeeded");
    };
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[test]
fn regression_dur5_an_in_flight_group_is_not_failed_by_an_unrelated_latch() {
    let (mut host, mut engine, _) = compaction_held_engine();
    let mut outs = run_until_compaction_output_create(&mut host, &mut engine);
    let mut batch = WriteBatch::new();
    batch.put(b"dur5-key", b"dur5-value");
    submit(&mut engine, 777_000, Request::Write { batch, sync: true });
    outs.extend(host.run(&mut engine));
    assert!(
        host.deferred
            .iter()
            .any(|(_, r)| matches!(r, IoRequest::Append(FileId::Log(_), _)))
    );
    outs.extend(fail_deferred(
        &mut host,
        &mut engine,
        is_table_create,
        Error::new(ErrorKind::Io, "compaction output create failed"),
    ));
    host.defer = false;
    outs.extend(host.complete_all_deferred(&mut engine));
    let acked = answer(&outs, 777_000).map(|r| r.is_ok());
    let mut next = crash_copy(&host);
    let mut engine2 = open(&mut next, small_buffer());
    let after = value_of(&mut next, &mut engine2, 1, b"dur5-key");
    assert_eq!(
        acked,
        Some(after.is_some()),
        "the writer was told {acked:?} but the write is {} after reopen",
        if after.is_some() { "durable" } else { "absent" }
    );
}

#[test]
fn regression_dur5_requests_parked_behind_the_group_and_failed_writes_wait_for_it() {
    let (mut host, mut engine, _) = compaction_held_engine();
    let mut outs = run_until_compaction_output_create(&mut host, &mut engine);
    let write = |value: &[u8]| {
        let mut batch = WriteBatch::new();
        batch.put(b"parked-key", value);
        Request::Write { batch, sync: true }
    };
    submit(&mut engine, 777_001, write(b"in-flight"));
    outs.extend(host.run(&mut engine));
    submit(&mut engine, 777_002, write(b"queued"));
    let options = crate::ReadOptions {
        wait_for_pending_writes: true,
        ..crate::ReadOptions::default()
    };
    submit(
        &mut engine,
        777_003,
        Request::get(b"parked-key", None, options),
    );
    submit(&mut engine, 777_004, write(b"queued later"));
    outs.extend(host.run(&mut engine));
    assert!(answer(&outs, 777_003).is_none());
    outs.extend(fail_deferred(
        &mut host,
        &mut engine,
        is_table_create,
        Error::new(ErrorKind::Io, "compaction output create failed"),
    ));
    assert!(
        answer(&outs, 777_003).is_none(),
        "read released before the group landed"
    );
    host.defer = false;
    outs.extend(host.complete_all_deferred(&mut engine));
    assert!(matches!(
        answer(&outs, 777_001),
        Some(Ok(Response::Written))
    ));
    assert!(matches!(answer(&outs, 777_002), Some(Err(_))));
    assert!(matches!(answer(&outs, 777_004), Some(Err(_))));
    assert!(matches!(
        answer(&outs, 777_003),
        Some(Ok(Response::Value(Some(v)))) if v == b"in-flight"
    ));
}

#[test]
fn regression_dur5_a_flush_parked_behind_the_group_fails_when_closing_a_failed_engine() {
    let (mut host, mut engine, _) = compaction_held_engine();
    let mut outs = run_until_compaction_output_create(&mut host, &mut engine);
    let mut batch = WriteBatch::new();
    batch.put(b"parked-key", b"in-flight");
    submit(&mut engine, 778_001, Request::Write { batch, sync: true });
    outs.extend(host.run(&mut engine));
    submit(&mut engine, 778_002, Request::Flush);
    outs.extend(host.run(&mut engine));
    outs.extend(fail_deferred(
        &mut host,
        &mut engine,
        is_table_create,
        Error::new(ErrorKind::Io, "compaction output create failed"),
    ));
    submit(&mut engine, 778_003, Request::Close { flush: true });
    outs.extend(host.run(&mut engine));
    host.defer = false;
    outs.extend(host.complete_all_deferred(&mut engine));
    assert!(matches!(
        answer(&outs, 778_001),
        Some(Ok(Response::Written))
    ));
    assert!(
        matches!(answer(&outs, 778_002), Some(Err(_))),
        "a failed engine answered a flush {:?}",
        answer(&outs, 778_002)
    );
}

#[test]
fn regression_eng4_a_write_group_is_capped() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    host.defer = true;
    let batch_of = |i: u64| {
        let mut b = WriteBatch::new();
        b.put(format!("key{i:010}").as_bytes(), [b'v'; 100]);
        b
    };
    submit(
        &mut engine,
        0,
        Request::Write {
            batch: batch_of(0),
            sync: false,
        },
    );
    let mut outputs = host.run(&mut engine);
    for i in 1..=30_000_u64 {
        submit(
            &mut engine,
            i,
            Request::Write {
                batch: batch_of(i),
                sync: false,
            },
        );
    }
    outputs.extend(host.run(&mut engine));
    let mut largest = 0;
    while !host.deferred.is_empty() {
        for (_, r) in &host.deferred {
            if let IoRequest::Append(FileId::Log(_), data) = r {
                largest = largest.max(data.len());
            }
        }
        outputs.extend(host.complete_deferred(&mut engine, 0));
    }
    assert!(
        largest <= (1 << 20) + (1 << 16),
        "one log append of {largest} bytes"
    );
}

fn flush_keys(host: &mut MemHost, engine: &mut Engine, op: u64, keys: &[&[u8]]) {
    let mut batch = WriteBatch::new();
    for k in keys {
        batch.put(k, b"v");
    }
    call(host, engine, op, Request::Write { batch, sync: false }).unwrap();
    call(host, engine, op + 1000, Request::Flush).unwrap();
}

#[test]
fn regression_sem1_flush_during_manual_compaction_does_not_overlap_its_output() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    flush_keys(&mut host, &mut engine, 1, &[b"a", b"z"]);
    flush_keys(&mut host, &mut engine, 2, &[b"a", b"b"]);
    flush_keys(&mut host, &mut engine, 3, &[b"y", b"z"]);
    flush_keys(&mut host, &mut engine, 4, &[b"a", b"c"]);
    flush_keys(&mut host, &mut engine, 5, &[b"x", b"z"]);
    host.hold = Some(JobKind::Compaction);
    engine.handle(
        Time::ZERO,
        crate::engine::Input::Request(
            OpId(50),
            Request::CompactRange {
                from: None,
                to: None,
            },
        ),
    );
    let mut outs = host.run(&mut engine);
    assert!(!host.held.is_empty(), "compaction held");
    flush_keys(&mut host, &mut engine, 6, &[b"m", b"n"]);
    host.hold = None;
    outs.extend(host.release_jobs(&mut engine));
    assert!(
        matches!(answer(&outs, 50), Some(Ok(_))),
        "{:?}",
        answer(&outs, 50)
    );
    let r = call(&mut host, &mut engine, 77, get(b"m"));
    assert!(matches!(r, Ok(Response::Value(Some(_)))), "{r:?}");
    let r = call(&mut host, &mut engine, 78, put(b"q", b"v"));
    assert!(r.is_ok(), "{r:?}");
}

fn settle_all_but_manifest(host: &mut MemHost, engine: &mut Engine) -> Vec<Output> {
    let mut outs = host.run(engine);
    while let Some(at) = host.deferred.iter().position(|(_, request)| {
        !matches!(
            request,
            IoRequest::Append(FileId::Manifest(_), _) | IoRequest::Sync(FileId::Manifest(_))
        )
    }) {
        outs.extend(host.complete_deferred(engine, at));
    }
    outs
}

#[test]
fn regression_flush_between_manual_compaction_pieces_does_not_overlap_the_next_output() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    flush_keys(&mut host, &mut engine, 1, &[b"a", b"b"]);
    flush_keys(&mut host, &mut engine, 2, &[b"y", b"z"]);
    flush_keys(&mut host, &mut engine, 3, &[b"a", b"c"]);
    flush_keys(&mut host, &mut engine, 4, &[b"y", b"z"]);
    flush_keys(&mut host, &mut engine, 5, &[b"a", b"d"]);
    host.defer = true;
    let compact = Request::CompactRange {
        from: None,
        to: None,
    };
    engine.handle(Time::ZERO, crate::engine::Input::Request(OpId(50), compact));
    let mut outs = settle_all_but_manifest(&mut host, &mut engine);
    assert_eq!(host.deferred.len(), 1, "the first piece is committing");
    let mut batch = WriteBatch::new();
    batch.put(b"m", b"v");
    batch.put(b"n", b"v");
    let write = Request::Write { batch, sync: false };
    engine.handle(Time::ZERO, crate::engine::Input::Request(OpId(60), write));
    outs.extend(settle_all_but_manifest(&mut host, &mut engine));
    engine.handle(
        Time::ZERO,
        crate::engine::Input::Request(OpId(61), Request::Flush),
    );
    outs.extend(settle_all_but_manifest(&mut host, &mut engine));
    host.defer = false;
    outs.extend(host.complete_all_deferred(&mut engine));
    for op in [50, 60, 61] {
        let result = answer(&outs, op);
        assert!(matches!(result, Some(Ok(_))), "{op}: {result:?}");
    }
    let r = call(&mut host, &mut engine, 78, put(b"q", b"v"));
    assert!(r.is_ok(), "{r:?}");
}
