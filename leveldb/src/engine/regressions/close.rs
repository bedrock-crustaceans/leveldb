use super::{
    answer, compaction_held_engine, fail_deferred, is_table_create,
    run_until_compaction_output_create, small_buffer, submit, table_count, value_of,
};
use crate::engine::Urgency;
use crate::engine::core::{Request, Response};
use crate::engine::io::FileId;
use crate::engine::io::IoRequest;
use crate::engine::test_host::{MemHost, call, open, opts, put};
use crate::engine::work::JobKind;
use crate::util::error::{Error, ErrorKind};

#[test]
fn regression_eng18_close_with_flush_fails_when_an_abandoned_compaction_write_fails() {
    let (mut host, mut engine, _) = compaction_held_engine();
    let mut outputs = run_until_compaction_output_create(&mut host, &mut engine);
    submit(&mut engine, 9_000_000, Request::Close { flush: true });
    outputs.extend(host.run(&mut engine));
    assert!(answer(&outputs, 9_000_000).is_none());
    outputs.extend(fail_deferred(
        &mut host,
        &mut engine,
        is_table_create,
        Error::new(ErrorKind::Io, "abandoned compaction output failed"),
    ));
    host.defer = false;
    outputs.extend(host.complete_all_deferred(&mut engine));
    outputs.extend(host.run(&mut engine));
    let closed = answer(&outputs, 9_000_000).expect("close answered");
    assert!(
        matches!(closed, Ok(Response::Closed)),
        "close(flush) failed: {closed:?}"
    );
}

#[test]
fn regression_eng20_a_failed_engine_does_not_report_writable_or_urgent() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    host.fail_appends_matching = Some(|file| matches!(file, FileId::Table(_)));
    let failed = (0..300_u64).any(|i| {
        let k = format!("key{i:05}");
        call(&mut host, &mut engine, i, put(k.as_bytes(), &[b'f'; 64])).is_err()
    });
    assert!(failed, "the engine failed");
    assert!(call(&mut host, &mut engine, 10_000, put(b"x", b"y")).is_err());
    assert!(!engine.can_write());
    assert_ne!(engine.needs_progress(), Some(Urgency::MemtableWaiting));
    assert!(!engine.flush_urgent());
}

#[test]
fn regression_eng19_a_later_background_error_does_not_replace_the_first() {
    let (mut host, mut engine, _) = compaction_held_engine();
    let mut outputs = run_until_compaction_output_create(&mut host, &mut engine);
    submit(&mut engine, 8_000_000, Request::Flush);
    outputs.extend(host.run(&mut engine));
    outputs.extend(fail_deferred(
        &mut host,
        &mut engine,
        |r| matches!(r, IoRequest::Create(FileId::Log(_))),
        Error::new(ErrorKind::Io, "first: log create failed"),
    ));
    outputs.extend(fail_deferred(
        &mut host,
        &mut engine,
        is_table_create,
        Error::new(ErrorKind::Corruption, "second: table create failed"),
    ));
    host.defer = false;
    outputs.extend(host.complete_all_deferred(&mut engine));
    let later = call(&mut host, &mut engine, 8_000_001, put(b"a", b"b"));
    assert_eq!(
        later.unwrap_err().kind(),
        ErrorKind::Io,
        "the first error should stick"
    );
}

#[test]
fn regression_eng19_a_flush_does_not_commit_after_the_engine_failed() {
    let (mut host, mut engine, _) = compaction_held_engine();
    let mut outputs = run_until_compaction_output_create(&mut host, &mut engine);
    submit(&mut engine, 8_000_000, Request::Flush);
    outputs.extend(host.run(&mut engine));
    let manifest_len = |d: &MemHost| {
        d.files
            .iter()
            .filter(|(f, _)| matches!(f, FileId::Manifest(_)))
            .map(|(_, b)| b.len())
            .sum::<usize>()
    };
    let manifest_before = manifest_len(&host);
    outputs.extend(fail_deferred(
        &mut host,
        &mut engine,
        is_table_create,
        Error::new(ErrorKind::Io, "compaction output failed"),
    ));
    host.defer = false;
    host.complete_all_deferred(&mut engine);
    let refused = call(&mut host, &mut engine, 8_000_001, put(b"a", b"b"));
    assert!(refused.is_err());
    assert_eq!(
        manifest_len(&host),
        manifest_before,
        "the MANIFEST grew after the engine failed"
    );
}

#[test]
fn regression_sem9_a_flush_during_a_log_switch_leaves_force_flush_set() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    host.defer = true;
    submit(&mut engine, 2, Request::Flush);
    let mut outputs = host.run(&mut engine);
    submit(&mut engine, 3, Request::Flush);
    outputs.extend(host.run(&mut engine));
    host.defer = false;
    outputs.extend(host.complete_all_deferred(&mut engine));
    assert!(matches!(answer(&outputs, 2), Some(Ok(Response::Flushed))));
    assert!(matches!(answer(&outputs, 3), Some(Ok(Response::Flushed))));
    assert_eq!(table_count(&host), 1);
    call(&mut host, &mut engine, 4, put(b"b", b"2")).unwrap();
    assert_eq!(table_count(&host), 1, "a one-entry memtable was flushed");
}

#[test]
fn regression_sem10_wait_idle_parked_behind_a_filling_write_answers_after_the_flush() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    host.defer = true;
    submit(&mut engine, 1, put(b"big", &[b'x'; 6000]));
    submit(&mut engine, 2, Request::WaitIdle);
    let mut outputs = host.run(&mut engine);
    assert!(answer(&outputs, 2).is_none());
    while answer(&outputs, 2).is_none() {
        outputs.extend(host.complete_deferred(&mut engine, 0));
    }
    let log_create_pending = host
        .deferred
        .iter()
        .any(|(_, r)| matches!(r, IoRequest::Create(FileId::Log(_))));
    assert!(
        !log_create_pending,
        "WaitIdle answered Idle while a flush was starting"
    );
}

#[test]
fn regression_close_with_flush_racing_a_manual_compaction() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    for i in 0..600_u64 {
        let k = format!("key{:05}", i % 200);
        call(&mut host, &mut engine, i, put(k.as_bytes(), &[b'v'; 50])).unwrap();
    }
    host.hold = Some(JobKind::Compaction);
    submit(
        &mut engine,
        1500,
        Request::CompactRange {
            from: None,
            to: None,
        },
    );
    let mut outputs = host.run(&mut engine);
    assert!(!host.held.is_empty());
    call(&mut host, &mut engine, 1501, put(b"tail", b"t")).unwrap();
    submit(&mut engine, 502, Request::Close { flush: true });
    outputs.extend(host.run(&mut engine));
    outputs.extend(host.release_jobs(&mut engine));
    assert!(matches!(answer(&outputs, 1500), Some(Err(e)) if e.kind() == ErrorKind::Closed));
    assert!(matches!(answer(&outputs, 502), Some(Ok(Response::Closed))));
    host.hold = None;
    let mut engine = open(&mut host, small_buffer());
    assert_eq!(
        value_of(&mut host, &mut engine, 600, b"tail"),
        Some(b"t".to_vec())
    );
    assert_eq!(
        value_of(&mut host, &mut engine, 601, b"key00007"),
        Some(vec![b'v'; 50])
    );
}

#[test]
fn regression_a_flush_parked_before_close_waits_for_the_writes_queued_ahead_of_it() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"first", b"value-first")).unwrap();
    host.defer = true;
    submit(&mut engine, 2, put(b"in-flight", b"value-in-flight"));
    submit(&mut engine, 3, put(b"queued", b"value-queued"));
    submit(&mut engine, 4, Request::Flush);
    submit(&mut engine, 5, Request::Close { flush: true });
    let mut outputs = host.run(&mut engine);
    let in_tables = |host: &MemHost, marker: &[u8]| {
        host.files.iter().any(|(file, bytes)| {
            matches!(file, FileId::Table(_))
                && bytes.windows(marker.len()).any(|window| window == marker)
        })
    };
    while answer(&outputs, 4).is_none() && !host.deferred.is_empty() {
        outputs.extend(host.complete_deferred(&mut engine, 0));
    }
    assert!(matches!(answer(&outputs, 4), Some(Ok(Response::Flushed))));
    assert!(in_tables(&host, b"value-in-flight"));
    assert!(in_tables(&host, b"value-queued"));
}
