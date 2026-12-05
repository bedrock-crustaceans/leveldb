use super::{
    answer, compaction_held_engine, crash_copy, fail_deferred, is_table_create, opts,
    run_until_compaction_output_create, small_buffer, submit, try_open, value_of,
};
use crate::engine::OpId;
use crate::engine::core::{Engine, Request, Response};
use crate::engine::driver::{MemHost, call, get, open, put};
use crate::engine::io::IoRequest;
use crate::engine::work::JobKind;
use crate::engine::write_batch::WriteBatch;
use crate::util::error::{Error, ErrorKind};
use crate::versions::filename::ParsedName;

#[test]
#[ignore = "known bug DUR-13"]
fn known_bug_dur13_a_missing_current_with_create_if_missing_does_not_drop_the_logs() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    call(&mut driver, &mut engine, 1, put(b"k", b"acked")).unwrap();
    call(&mut driver, &mut engine, 2, Request::Close { flush: false }).unwrap();
    driver.files.remove(&ParsedName::Current);
    if let Ok(mut engine) = try_open(&mut driver, opts()) {
        let v = value_of(&mut driver, &mut engine, 3, b"k");
        assert_eq!(
            v,
            Some(b"acked".to_vec()),
            "an acknowledged write was silently dropped"
        );
    }
}

#[test]
#[ignore = "known bug DUR-13"]
fn known_bug_dur13_a_stale_log_left_by_a_recreate_is_not_replayed_over_newer_data() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    for i in 0..3_u64 {
        call(&mut driver, &mut engine, 10 + i, put(b"pad", b"x")).unwrap();
        call(&mut driver, &mut engine, 20 + i, Request::Flush).unwrap();
    }
    call(&mut driver, &mut engine, 1, put(b"k", b"old")).unwrap();
    call(&mut driver, &mut engine, 2, Request::Close { flush: false }).unwrap();
    driver.files.remove(&ParsedName::Current);
    let Ok(mut engine) = try_open(&mut driver, opts()) else {
        return;
    };
    call(&mut driver, &mut engine, 3, put(b"k", b"new")).unwrap();
    call(&mut driver, &mut engine, 4, Request::Close { flush: false }).unwrap();
    let mut engine = open(&mut driver, opts());
    assert_eq!(
        value_of(&mut driver, &mut engine, 5, b"k"),
        Some(b"new".to_vec())
    );
}

#[test]
#[ignore = "known bug DUR-7"]
fn known_bug_dur7_current_naming_a_missing_manifest_is_corruption() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
    call(&mut driver, &mut engine, 2, Request::Close { flush: true }).unwrap();
    driver
        .files
        .retain(|f, _| !matches!(f, ParsedName::Descriptor(_)));
    driver.locked = false;
    let Err(err) = try_open(&mut driver, opts()) else {
        panic!("open succeeded");
    };
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[test]
#[ignore = "known bug DUR-5"]
fn known_bug_dur5_an_in_flight_group_is_not_failed_by_an_unrelated_latch() {
    let (mut driver, mut engine, _) = compaction_held_engine();
    let mut outs = run_until_compaction_output_create(&mut driver, &mut engine);
    let mut batch = WriteBatch::new();
    batch.put(b"dur5-key", b"dur5-value");
    submit(&mut engine, 777_000, Request::Write { batch, sync: true });
    outs.extend(driver.run(&mut engine));
    assert!(
        driver
            .deferred
            .iter()
            .any(|(_, r)| matches!(r, IoRequest::Append(ParsedName::Log(_), _)))
    );
    outs.extend(fail_deferred(
        &mut driver,
        &mut engine,
        is_table_create,
        Error::new(ErrorKind::Io, "compaction output create failed"),
    ));
    driver.defer = false;
    outs.extend(driver.complete_all_deferred(&mut engine));
    let acked = answer(&outs, 777_000).map(|r| r.is_ok());
    let mut next = crash_copy(&driver);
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
#[ignore = "known bug ENG-4"]
fn known_bug_eng4_a_write_group_is_capped() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    driver.defer = true;
    let batch_of = |i: u64| {
        let mut b = WriteBatch::new();
        b.put(format!("key{i:010}").as_bytes(), &[b'v'; 100]);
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
    let mut outputs = driver.run(&mut engine);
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
    outputs.extend(driver.run(&mut engine));
    let mut largest = 0;
    while !driver.deferred.is_empty() {
        for (_, r) in &driver.deferred {
            if let IoRequest::Append(ParsedName::Log(_), data) = r {
                largest = largest.max(data.len());
            }
        }
        outputs.extend(driver.complete_deferred(&mut engine, 0));
    }
    assert!(
        largest <= (1 << 20) + (1 << 16),
        "one log append of {largest} bytes"
    );
}

fn flush_keys(driver: &mut MemHost, engine: &mut Engine, op: u64, keys: &[&[u8]]) {
    let mut batch = WriteBatch::new();
    for k in keys {
        batch.put(k, b"v");
    }
    call(driver, engine, op, Request::Write { batch, sync: false }).unwrap();
    call(driver, engine, op + 1000, Request::Flush).unwrap();
}

#[test]
#[ignore = "known bug SEM-1"]
fn known_bug_sem1_flush_during_manual_compaction_does_not_overlap_its_output() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    flush_keys(&mut driver, &mut engine, 1, &[b"a", b"z"]);
    flush_keys(&mut driver, &mut engine, 2, &[b"a", b"b"]);
    flush_keys(&mut driver, &mut engine, 3, &[b"y", b"z"]);
    flush_keys(&mut driver, &mut engine, 4, &[b"a", b"c"]);
    flush_keys(&mut driver, &mut engine, 5, &[b"x", b"z"]);
    driver.hold = Some(JobKind::Compaction);
    engine.handle(
        std::time::Instant::now(),
        crate::engine::Input::Request(
            OpId(50),
            Request::CompactRange {
                from: None,
                to: None,
            },
        ),
    );
    let mut outs = driver.run(&mut engine);
    assert!(!driver.held.is_empty(), "compaction held");
    flush_keys(&mut driver, &mut engine, 6, &[b"m", b"n"]);
    driver.hold = None;
    outs.extend(driver.release_jobs(&mut engine));
    assert!(
        matches!(answer(&outs, 50), Some(Ok(_))),
        "{:?}",
        answer(&outs, 50)
    );
    let r = call(&mut driver, &mut engine, 77, get(b"m"));
    assert!(matches!(r, Ok(Response::Value(Some(_)))), "{r:?}");
    let r = call(&mut driver, &mut engine, 78, put(b"q", b"v"));
    assert!(r.is_ok(), "{r:?}");
}
