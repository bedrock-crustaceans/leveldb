use super::{answer, key, small_buffer, submit};
use crate::engine::core::{Engine, Output, Request, Response};
use crate::engine::driver::{MemHost, call, get, open, opts, put};
use crate::engine::io::IoRequest;
use crate::engine::{OpId, Snapshot};
use crate::util::error::ErrorKind;
use crate::versions::filename::ParsedName;

fn distinct_value(i: usize) -> Vec<u8> {
    format!("value-of-{i:05}-{}", "x".repeat(50)).into_bytes()
}

fn cold_distinct(driver: &mut MemHost, count: usize) -> Engine {
    let mut engine = open(driver, small_buffer());
    for i in 0..count {
        call(
            driver,
            &mut engine,
            i as u64,
            put(&key(i), &distinct_value(i)),
        )
        .unwrap();
    }
    drop(engine);
    driver.locked = false;
    open(driver, small_buffer())
}

fn answers_for(outputs: &[Output], id: u64) -> Vec<&crate::util::error::Result<Response>> {
    outputs
        .iter()
        .filter_map(|o| match o {
            Output::Done(op, r) if *op == OpId(id) => Some(r),
            _ => None,
        })
        .collect()
}

fn snapshot_of(driver: &mut MemHost, engine: &mut Engine, id: u64) -> Snapshot {
    match call(driver, engine, id, Request::snapshot(Default::default())).unwrap() {
        Response::Snapshot(s) => s,
        o => panic!("{o:?}"),
    }
}

#[test]
#[ignore = "known bug ENG-2"]
fn known_bug_eng2_opid_reuse_after_cancel() {
    let mut driver = MemHost::new();
    let mut engine = cold_distinct(&mut driver, 400);
    driver.defer = true;
    submit(&mut engine, 1, get(&key(0)));
    let mut outs = driver.run(&mut engine);
    submit(&mut engine, 2, Request::Cancel(OpId(1)));
    outs.extend(driver.run(&mut engine));
    submit(&mut engine, 1, get(&key(399)));
    outs.extend(driver.run(&mut engine));
    outs.extend(driver.complete_all_deferred(&mut engine));
    let values: Vec<_> = answers_for(&outs, 1)
        .into_iter()
        .filter_map(|r| match r {
            Ok(Response::Value(v)) => Some(v.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        values,
        vec![Some(distinct_value(399))],
        "answers for the reused id: {:?}",
        answers_for(&outs, 1)
    );
}

#[test]
#[ignore = "known bug ENG-2"]
fn known_bug_eng2_dup_opid_concurrent_gets() {
    let mut driver = MemHost::new();
    let mut engine = cold_distinct(&mut driver, 400);
    driver.defer = true;
    submit(&mut engine, 1, get(&key(0)));
    submit(&mut engine, 1, get(&key(399)));
    let mut outs = driver.run(&mut engine);
    outs.extend(driver.complete_all_deferred(&mut engine));
    let all = answers_for(&outs, 1);
    let rejected = all.iter().filter(|r| r.is_err()).count();
    let values: Vec<_> = all
        .iter()
        .filter_map(|r| match r {
            Ok(Response::Value(v)) => Some(v.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(rejected, 1, "the duplicate id is rejected: {all:?}");
    assert_eq!(
        values,
        vec![Some(distinct_value(0))],
        "the first get keeps its own answer: {all:?}"
    );
}

#[test]
#[ignore = "known bug SEM-2"]
fn known_bug_sem2_snapshot_double_release_unpins_other() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    call(&mut driver, &mut engine, 1, put(b"k", b"1")).unwrap();
    let a = snapshot_of(&mut driver, &mut engine, 2);
    let _b = snapshot_of(&mut driver, &mut engine, 3);
    call(&mut driver, &mut engine, 4, Request::ReleaseSnapshot(a)).unwrap();
    assert!(engine.has_snapshots());
    let _ = call(&mut driver, &mut engine, 5, Request::ReleaseSnapshot(a));
    assert!(
        engine.has_snapshots(),
        "releasing the same snapshot twice unpinned the other one"
    );
}

#[test]
#[ignore = "known bug SEM-2"]
fn known_bug_sem2_read_at_released_snapshot_is_rejected() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    call(&mut driver, &mut engine, 1, put(b"k", b"1")).unwrap();
    let a = snapshot_of(&mut driver, &mut engine, 2);
    let _b = snapshot_of(&mut driver, &mut engine, 3);
    call(&mut driver, &mut engine, 4, Request::ReleaseSnapshot(a)).unwrap();
    let _ = call(&mut driver, &mut engine, 5, Request::ReleaseSnapshot(a));
    call(&mut driver, &mut engine, 6, put(b"k", b"2")).unwrap();
    let r = call(
        &mut driver,
        &mut engine,
        7,
        Request::get(b"k", Some(a), Default::default()),
    );
    assert_eq!(r.unwrap_err().kind(), ErrorKind::InvalidArgument);
}

fn open_failure_scenario(fail_first_open: bool) -> (usize, usize, usize) {
    let mut opt = small_buffer();
    opt.max_open_files = crate::options::NUM_NON_TABLE_CACHE_FILES + 2;
    opt.block_size = 256;
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opt.clone());
    for i in 0..6000 {
        call(
            &mut driver,
            &mut engine,
            i as u64,
            put(&key(i), &[b'v'; 64]),
        )
        .unwrap();
    }
    drop(engine);
    driver.locked = false;
    let mut engine = open(&mut driver, opt);
    driver.defer = true;
    let ids: Vec<(u64, usize)> = (0..70u64)
        .map(|i| (i + 1, (i as usize) * 80))
        .chain([(100u64, 0usize)])
        .collect();
    for (id, k) in &ids {
        submit(&mut engine, *id, get(&key(*k)));
    }
    let mut outs = driver.run(&mut engine);
    if fail_first_open {
        let idx = driver
            .deferred
            .iter()
            .position(|(_, r)| matches!(r, IoRequest::Open(ParsedName::Table(_))))
            .unwrap();
        let (id, _) = driver.deferred.remove(idx).unwrap();
        engine.handle(
            std::time::Instant::now(),
            crate::engine::Input::Completed(
                id,
                Err(crate::util::error::Error::new(ErrorKind::Io, "EMFILE")),
            ),
        );
        outs.extend(driver.run(&mut engine));
    }
    outs.extend(driver.complete_all_deferred(&mut engine));
    driver.defer = false;
    let unanswered = ids
        .iter()
        .filter(|(id, _)| answer(&outs, *id).is_none())
        .count();
    let handles = driver
        .open
        .iter()
        .filter(|f| matches!(f, ParsedName::Table(_)))
        .count();
    let mut later_failed = 0;
    for k in [0usize, 80, 160, 5000, 3000] {
        let r = call(&mut driver, &mut engine, 1000 + k as u64, get(&key(k)));
        if !matches!(r, Ok(Response::Value(Some(_)))) {
            later_failed += 1;
        }
    }
    (unanswered, handles, later_failed)
}

#[test]
fn regression_eng13_open_failure_with_queued_reopen_does_not_leak_a_handle() {
    let (_, baseline_handles, _) = open_failure_scenario(false);
    let (unanswered, handles, later_failed) = open_failure_scenario(true);
    assert_eq!(unanswered, 0);
    assert!(
        handles <= baseline_handles,
        "host holds {handles} table handles, a clean run holds {baseline_handles}"
    );
    assert_eq!(later_failed, 0);
}
