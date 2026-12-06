use super::{cold, key, submit};
use crate::engine::IterId;
use crate::engine::core::{Engine, IterStep, Output, Request, Response};
use crate::engine::driver::{MemHost, call, open};
use crate::versions::filename::ParsedName;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn new_iter(driver: &mut MemHost, engine: &mut Engine) -> IterId {
    match call(driver, engine, 5000, Request::new_iterator(None)).unwrap() {
        Response::Iterator(id) => id,
        o => panic!("{o:?}"),
    }
}

fn fail_table_reads(
    driver: &mut MemHost,
    engine: &mut Engine,
    id: u64,
    request: Request,
) -> Vec<Output> {
    driver.defer = true;
    submit(engine, id, request);
    let mut outs = driver.run(engine);
    let backup = driver.files.clone();
    driver
        .files
        .retain(|f, _| !matches!(f, ParsedName::Table(_)));
    outs.extend(driver.complete_all_deferred(engine));
    driver.files = backup;
    driver.defer = false;
    outs
}

fn assert_next_is_error_or_page(driver: &mut MemHost, engine: &mut Engine, it: IterId, id: u64) {
    let step = Request::step(
        it,
        IterStep::Next {
            max_entries: 3,
            max_bytes: 1 << 20,
        },
    );
    let result = catch_unwind(AssertUnwindSafe(|| call(driver, engine, id, step)))
        .unwrap_or_else(|_| panic!("the step after a failed step panicked"));
    match result {
        Ok(Response::Entries(page)) => {
            assert!(
                !page.is_empty(),
                "silently exhausted page after a failed step: {}",
                page.exhausted
            )
        }
        Ok(other) => panic!("{other:?}"),
        Err(_) => {}
    }
}

#[test]
fn regression_eng1_iter_io_error_then_next() {
    let mut driver = MemHost::new();
    let mut engine = cold(&mut driver, 200);
    let it = new_iter(&mut driver, &mut engine);
    let outs = fail_table_reads(
        &mut driver,
        &mut engine,
        1,
        Request::step(it, IterStep::SeekFirst),
    );
    assert!(outs.iter().any(|o| matches!(o, Output::Done(_, Err(_)))));
    assert_next_is_error_or_page(&mut driver, &mut engine, it, 3);
}

#[test]
fn regression_sim1_iter_seek_error_then_next_from_forward() {
    let mut driver = MemHost::new();
    let mut engine = cold(&mut driver, 200);
    let it = new_iter(&mut driver, &mut engine);
    call(
        &mut driver,
        &mut engine,
        2,
        Request::step(it, IterStep::SeekFirst),
    )
    .unwrap();
    let outs = fail_table_reads(&mut driver, &mut engine, 3, Request::seek(it, key(150)));
    assert!(outs.iter().any(|o| matches!(o, Output::Done(_, Err(_)))));
    assert_next_is_error_or_page(&mut driver, &mut engine, it, 4);
}

#[test]
fn regression_sim3_iter_next_error_then_next() {
    let mut driver = MemHost::new();
    let mut engine = cold(&mut driver, 400);
    let it = new_iter(&mut driver, &mut engine);
    let first = Request::step(
        it,
        IterStep::Next {
            max_entries: 1,
            max_bytes: 1,
        },
    );
    call(&mut driver, &mut engine, 2, first).unwrap();
    let outs = fail_table_reads(
        &mut driver,
        &mut engine,
        3,
        Request::step(it, IterStep::Seek(key(150))),
    );
    assert!(outs.iter().any(|o| matches!(o, Output::Done(_, Err(_)))));
    for id in 10..13 {
        assert_next_is_error_or_page(&mut driver, &mut engine, it, id);
    }
}

#[test]
fn regression_fuzz_iterator_bounds_directions_tombstones() {
    use std::collections::BTreeMap;
    let mut seed: u64 = 0x1234_5678_9abc_def1;
    let mut rnd = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    for round in 0..6 {
        let mut opt = super::small_buffer();
        opt.write_buffer_size = 2048;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut op = 0u64;
        for _ in 0..1500 {
            op += 1;
            let k = key(rnd(120) as usize);
            if rnd(3) == 0 {
                model.remove(&k);
                call(
                    &mut driver,
                    &mut engine,
                    op,
                    Request::delete(&k, Default::default()),
                )
                .unwrap();
            } else {
                let v = format!("v{op}").into_bytes();
                model.insert(k.clone(), v.clone());
                call(
                    &mut driver,
                    &mut engine,
                    op,
                    Request::put(&k, &v, Default::default()),
                )
                .unwrap();
            }
        }
        for trial in 0..40 {
            let lower = (rnd(3) != 0).then(|| key(rnd(130) as usize));
            let upper = (rnd(3) != 0).then(|| key(rnd(130) as usize));
            op += 1;
            let request = Request::NewIterator {
                snapshot: None,
                bounds: crate::cursor::Bounds::range((
                    lower
                        .clone()
                        .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Included),
                    upper
                        .clone()
                        .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded),
                )),
                options: Default::default(),
            };
            let it = match call(&mut driver, &mut engine, op, request).unwrap() {
                Response::Iterator(i) => i,
                o => panic!("{o:?}"),
            };
            let keys: Vec<Vec<u8>> = model
                .keys()
                .filter(|k| {
                    lower.as_ref().is_none_or(|l| *k >= l) && upper.as_ref().is_none_or(|u| *k < u)
                })
                .cloned()
                .collect();
            let mut pos: Option<usize> = None;
            let mut hist = Vec::new();
            for _ in 0..60 {
                op += 1;
                let choice = if pos.is_some() { rnd(6) } else { rnd(3) };
                let (step, expect): (IterStep, Option<usize>) = match choice {
                    0 => (IterStep::SeekFirst, (!keys.is_empty()).then_some(0)),
                    1 => (IterStep::SeekLast, keys.len().checked_sub(1)),
                    2 => {
                        let t = key(rnd(130) as usize);
                        let e = keys.iter().position(|k| *k >= t);
                        hist.push(format!("seek {}", String::from_utf8_lossy(&t)));
                        (IterStep::Seek(t), e)
                    }
                    3 | 4 => (
                        IterStep::Next {
                            max_entries: 1,
                            max_bytes: 1,
                        },
                        pos.and_then(|p| (p + 1 < keys.len()).then_some(p + 1)),
                    ),
                    _ => (
                        IterStep::Prev {
                            max_entries: 1,
                            max_bytes: 1,
                        },
                        pos.and_then(|p| p.checked_sub(1)),
                    ),
                };
                hist.push(format!("{step:?}"));
                let r = call(&mut driver, &mut engine, op, Request::step(it, step)).unwrap();
                let got = match r {
                    Response::Entry(e) => e.map(|(k, _)| k.to_vec()),
                    Response::Entries(p) => p.get(0).map(|(k, _)| k.to_vec()),
                    o => panic!("{o:?}"),
                };
                let want = expect.map(|i| keys[i].clone());
                assert_eq!(
                    got.as_ref().map(|k| String::from_utf8_lossy(k).to_string()),
                    want.as_ref()
                        .map(|k| String::from_utf8_lossy(k).to_string()),
                    "round {round} trial {trial} bounds {lower:?}..{upper:?} hist {hist:?}"
                );
                pos = expect;
            }
            op += 1;
            call(&mut driver, &mut engine, op, Request::CloseIterator(it)).unwrap();
        }
    }
}
