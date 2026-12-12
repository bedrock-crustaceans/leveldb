use crate::engine::Time;
use crate::engine::core::{Engine, IterId, IterStep, Request, Response};
use crate::engine::driver::{MemHost, call, get, open, opts};
use crate::engine::write_batch::WriteBatch;
use crate::options::Options;
use crate::util::error::Result;
use std::collections::BTreeMap;

type Entry = (Vec<u8>, Vec<u8>);

fn owned((key, value): crate::cursor::Entry) -> Entry {
    (key.to_vec(), value.to_vec())
}

fn small_buffer() -> Options {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    opt
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn step(
    driver: &mut MemHost,
    engine: &mut Engine,
    id: IterId,
    step: IterStep,
) -> Result<Option<Entry>> {
    match call(driver, engine, 90_000, Request::Iter { id, step })? {
        Response::Entry(entry) => Ok(entry.map(owned)),
        Response::Entries(page) => Ok(page.into_entries().next().map(owned)),
        other => panic!("unexpected {other:?}"),
    }
}

fn new_iter(driver: &mut MemHost, engine: &mut Engine) -> IterId {
    new_bounded_iter(driver, engine, None, None)
}

fn new_bounded_iter(
    driver: &mut MemHost,
    engine: &mut Engine,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
) -> IterId {
    match call(
        driver,
        engine,
        91_000,
        Request::NewIterator {
            bounds: crate::cursor::Bounds::range((
                lower.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Included),
                upper.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded),
            )),
            snapshot: None,
            options: crate::ReadOptions::default(),
        },
    )
    .unwrap()
    {
        Response::Iterator(id) => id,
        other => panic!("unexpected {other:?}"),
    }
}

fn write(driver: &mut MemHost, engine: &mut Engine, id: u64, ops: &[(usize, Option<u8>)]) {
    let mut batch = WriteBatch::new();
    for (i, value) in ops {
        match value {
            Some(byte) => batch.put(&key(*i), &[*byte; 40]),
            None => batch.delete(&key(*i)),
        }
    }
    call(driver, engine, id, Request::Write { batch, sync: false }).unwrap();
}

fn populate(driver: &mut MemHost, engine: &mut Engine) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut model = BTreeMap::new();
    let mut state = 11_u32;
    for round in 0..400_u64 {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        let i = usize::try_from((state >> 8) % 120).unwrap();
        let delete = (state >> 4).is_multiple_of(5);
        let byte = b'a' + u8::try_from(round % 26).unwrap();
        if delete {
            write(driver, engine, round, &[(i, None)]);
            model.remove(&key(i));
        } else {
            write(driver, engine, round, &[(i, Some(byte))]);
            model.insert(key(i), vec![byte; 40]);
        }
    }
    model
}

fn scan_forward(driver: &mut MemHost, engine: &mut Engine, id: IterId) -> Vec<Entry> {
    let mut out = Vec::new();
    let mut next = step(driver, engine, id, IterStep::SeekFirst).unwrap();
    while let Some(entry) = next {
        out.push(entry);
        next = step(
            driver,
            engine,
            id,
            IterStep::Next {
                max_entries: 1,
                max_bytes: 1,
            },
        )
        .unwrap();
    }
    out
}

fn scan_backward(driver: &mut MemHost, engine: &mut Engine, id: IterId) -> Vec<Entry> {
    let mut out = Vec::new();
    let mut next = step(driver, engine, id, IterStep::SeekLast).unwrap();
    while let Some(entry) = next {
        out.push(entry);
        next = step(
            driver,
            engine,
            id,
            IterStep::Prev {
                max_entries: 1,
                max_bytes: 1,
            },
        )
        .unwrap();
    }
    out.reverse();
    out
}

#[test]
fn test_iterator_matches_a_model_across_memtables_and_tables() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let model = populate(&mut driver, &mut engine);
    assert!(engine.level_file_count() >= 1);
    let expected: Vec<_> = model.into_iter().collect();

    let id = new_iter(&mut driver, &mut engine);
    assert_eq!(scan_forward(&mut driver, &mut engine, id), expected);
    assert_eq!(scan_backward(&mut driver, &mut engine, id), expected);
}

fn single(driver: &mut MemHost, engine: &mut Engine, id: IterId, step: IterStep) -> Option<Entry> {
    match call(driver, engine, 90_000, Request::Iter { id, step }) {
        Ok(Response::Entry(entry)) => entry.map(owned),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn test_single_steps_answer_with_one_entry_and_match_the_model() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let model = populate(&mut driver, &mut engine);
    let expected: Vec<_> = model.into_iter().collect();
    let id = new_iter(&mut driver, &mut engine);

    let mut forward = Vec::new();
    let mut next = single(&mut driver, &mut engine, id, IterStep::SeekFirst);
    while let Some(entry) = next {
        forward.push(entry);
        next = single(&mut driver, &mut engine, id, IterStep::Next1);
    }
    assert_eq!(forward, expected);

    let mut backward = Vec::new();
    let mut next = single(&mut driver, &mut engine, id, IterStep::SeekLast);
    while let Some(entry) = next {
        backward.push(entry);
        next = single(&mut driver, &mut engine, id, IterStep::Prev1);
    }
    backward.reverse();
    assert_eq!(backward, expected);

    let mid = expected.len() / 2;
    let at = single(
        &mut driver,
        &mut engine,
        id,
        IterStep::Seek(expected[mid].0.clone()),
    );
    assert_eq!(at.as_ref(), Some(&expected[mid]));
    let after = single(&mut driver, &mut engine, id, IterStep::Next1);
    assert_eq!(after.as_ref(), expected.get(mid + 1));
    let back = single(&mut driver, &mut engine, id, IterStep::Prev1);
    assert_eq!(back.as_ref(), Some(&expected[mid]));
    let before = single(&mut driver, &mut engine, id, IterStep::Prev1);
    assert_eq!(before.as_ref(), expected.get(mid - 1));
}

#[test]
fn test_iterator_over_cold_caches_after_a_reopen_matches_the_model() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let model = populate(&mut driver, &mut engine);
    drop(engine);
    driver.locked = false;
    let mut engine = open(&mut driver, small_buffer());
    let expected: Vec<_> = model.into_iter().collect();
    let id = new_iter(&mut driver, &mut engine);
    assert_eq!(scan_forward(&mut driver, &mut engine, id), expected);
    assert_eq!(scan_backward(&mut driver, &mut engine, id), expected);
}

#[test]
fn test_iterator_seek_and_direction_changes() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let model = populate(&mut driver, &mut engine);
    let keys: Vec<Vec<u8>> = model.keys().cloned().collect();
    let id = new_iter(&mut driver, &mut engine);

    let target = key(57);
    let at = keys.iter().position(|k| *k >= target).unwrap();
    let found = step(&mut driver, &mut engine, id, IterStep::Seek(target)).unwrap();
    assert_eq!(found.map(|(k, _)| k), Some(keys[at].clone()));
    let next = step(
        &mut driver,
        &mut engine,
        id,
        IterStep::Next {
            max_entries: 1,
            max_bytes: 1,
        },
    )
    .unwrap();
    assert_eq!(next.map(|(k, _)| k), Some(keys[at + 1].clone()));
    let back = step(
        &mut driver,
        &mut engine,
        id,
        IterStep::Prev {
            max_entries: 1,
            max_bytes: 1,
        },
    )
    .unwrap();
    assert_eq!(back.map(|(k, _)| k), Some(keys[at].clone()));
    let before = step(
        &mut driver,
        &mut engine,
        id,
        IterStep::Prev {
            max_entries: 1,
            max_bytes: 1,
        },
    )
    .unwrap();
    assert_eq!(before.map(|(k, _)| k), Some(keys[at - 1].clone()));
    let past = step(
        &mut driver,
        &mut engine,
        id,
        IterStep::Seek(b"zzz".to_vec()),
    )
    .unwrap();
    assert_eq!(past, None);
}

fn page(
    driver: &mut MemHost,
    engine: &mut Engine,
    id: IterId,
    forward: bool,
    max_entries: usize,
    max_bytes: usize,
) -> (Vec<Entry>, bool) {
    let step = if forward {
        IterStep::Next {
            max_entries,
            max_bytes,
        }
    } else {
        IterStep::Prev {
            max_entries,
            max_bytes,
        }
    };
    match call(driver, engine, 92_000, Request::Iter { id, step }).unwrap() {
        Response::Entries(page) => {
            let exhausted = page.exhausted;
            (page.into_entries().map(owned).collect(), exhausted)
        }
        other => panic!("unexpected {other:?}"),
    }
}

fn paged_scan(
    driver: &mut MemHost,
    engine: &mut Engine,
    id: IterId,
    forward: bool,
    max_entries: usize,
    max_bytes: usize,
) -> Vec<Entry> {
    let first = if forward {
        IterStep::SeekFirst
    } else {
        IterStep::SeekLast
    };
    let mut out: Vec<Entry> = step(driver, engine, id, first)
        .unwrap()
        .into_iter()
        .collect();
    loop {
        let (entries, exhausted) = page(driver, engine, id, forward, max_entries, max_bytes);
        assert!(entries.len() <= max_entries.max(1));
        assert!(!entries.is_empty() || exhausted);
        out.extend(entries);
        if exhausted {
            break;
        }
    }
    if !forward {
        out.reverse();
    }
    out
}

#[test]
fn test_batched_steps_match_single_steps_in_both_directions() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let model = populate(&mut driver, &mut engine);
    assert!(engine.level_file_count() >= 1);
    let expected: Vec<_> = model.into_iter().collect();

    for (max_entries, max_bytes) in [(1, 0), (2, usize::MAX), (7, usize::MAX), (1000, 300)] {
        for forward in [true, false] {
            let id = new_iter(&mut driver, &mut engine);
            let scanned = paged_scan(
                &mut driver,
                &mut engine,
                id,
                forward,
                max_entries,
                max_bytes,
            );
            assert_eq!(scanned, expected, "{max_entries} {max_bytes} {forward}");
        }
    }
}

#[test]
fn test_a_batch_stops_at_max_bytes_and_leaves_the_iterator_on_its_last_entry() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let model = populate(&mut driver, &mut engine);
    let keys: Vec<Vec<u8>> = model.keys().cloned().collect();
    let id = new_iter(&mut driver, &mut engine);
    step(&mut driver, &mut engine, id, IterStep::SeekFirst).unwrap();
    let (entries, exhausted) = page(&mut driver, &mut engine, id, true, 1000, 100);
    assert!(!exhausted);
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].0, keys[1]);
    let back = step(
        &mut driver,
        &mut engine,
        id,
        IterStep::Prev {
            max_entries: 1,
            max_bytes: 1,
        },
    )
    .unwrap();
    assert_eq!(back.map(|(k, _)| k), Some(keys[2].clone()));
    let (more, _) = page(&mut driver, &mut engine, id, true, 3, usize::MAX);
    assert_eq!(more[0].0, keys[3]);
}

#[test]
fn test_a_batch_that_runs_out_reports_it_and_stays_exhausted() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    write(
        &mut driver,
        &mut engine,
        1,
        &[(1, Some(b'a')), (2, Some(b'b'))],
    );
    let id = new_iter(&mut driver, &mut engine);
    let (entries, exhausted) = page(&mut driver, &mut engine, id, true, 10, usize::MAX);
    assert_eq!(entries.len(), 2);
    assert!(exhausted);
    let (entries, exhausted) = page(&mut driver, &mut engine, id, true, 10, usize::MAX);
    assert_eq!(entries, Vec::<Entry>::new());
    assert!(exhausted);
    let (entries, exhausted) = page(&mut driver, &mut engine, id, false, 10, usize::MAX);
    assert_eq!(entries, Vec::<Entry>::new());
    assert!(exhausted);
}

#[test]
fn test_bounded_iterators_yield_exactly_the_keys_inside_the_bounds() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    let model = populate(&mut driver, &mut engine);
    assert!(engine.level_file_count() >= 1);
    let bounds = [
        (None, Some(key(40))),
        (Some(key(70)), None),
        (Some(key(30)), Some(key(90))),
        (Some(key(31)), Some(key(32))),
        (Some(b"key00031x".to_vec()), Some(b"key00031y".to_vec())),
        (Some(key(90)), Some(key(30))),
        (Some(key(500)), None),
        (None, Some(b"a".to_vec())),
    ];
    for (lower, upper) in bounds {
        let expected: Vec<_> = model
            .iter()
            .filter(|(k, _)| {
                lower.as_ref().is_none_or(|l| *k >= l) && upper.as_ref().is_none_or(|u| *k < u)
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (max_entries, max_bytes) in [(1, 0), (5, usize::MAX)] {
            for forward in [true, false] {
                let id = new_bounded_iter(&mut driver, &mut engine, lower.clone(), upper.clone());
                let scanned = paged_scan(
                    &mut driver,
                    &mut engine,
                    id,
                    forward,
                    max_entries,
                    max_bytes,
                );
                assert_eq!(scanned, expected, "{lower:?} {upper:?} {forward}");
            }
        }
        let id = new_bounded_iter(&mut driver, &mut engine, lower.clone(), upper.clone());
        let first = step(&mut driver, &mut engine, id, IterStep::Seek(b"".to_vec())).unwrap();
        assert_eq!(first, expected.first().cloned());
        let id = new_bounded_iter(&mut driver, &mut engine, lower, upper);
        let last = step(
            &mut driver,
            &mut engine,
            id,
            IterStep::Seek(b"zzz".to_vec()),
        )
        .unwrap();
        assert_eq!(last, None);
    }
}

#[test]
fn test_the_overlapping_range_of_a_level_matches_a_filter_over_every_file() {
    use super::{overlapping_range, within_lower, within_upper};
    use crate::util::cmp::{BytewiseComparator, KeyOrder};
    use crate::util::key_types::{InternalKeyBuf, ValueType};
    use crate::util::types::{FileNum, SequenceNumber};
    use crate::versions::files::{FileMetaData, NewFile};
    use std::ops::Bound;
    use std::sync::Arc;

    let files: Vec<_> = (0..200_usize)
        .map(|i| {
            Arc::new(FileMetaData::from(NewFile {
                num: FileNum::of(i as u64 + 1),
                size: 1000,
                smallest: InternalKeyBuf::new(
                    &key(i * 10),
                    SequenceNumber::of(5),
                    ValueType::Value,
                ),
                largest: InternalKeyBuf::new(
                    &key(i * 10 + 7),
                    SequenceNumber::of(5),
                    ValueType::Value,
                ),
            }))
        })
        .collect();
    let cmp = KeyOrder::new(BytewiseComparator);
    let probes: Vec<Vec<u8>> = (0..2100).step_by(3).map(key).collect();
    let bounds = |probe: &Vec<u8>| {
        [
            Bound::Included(probe.clone()),
            Bound::Excluded(probe.clone()),
            Bound::Unbounded,
        ]
    };
    for low in &probes {
        for high in probes.iter().step_by(7) {
            for lower in bounds(low) {
                for upper in bounds(high) {
                    let range = overlapping_range(&cmp, &files, &lower, &upper);
                    let expected: Vec<usize> = (0..files.len())
                        .filter(|&i| {
                            let smallest = files[i].smallest.as_key().user_key();
                            let largest = files[i].largest.as_key().user_key();
                            within_lower(&cmp, &lower, largest.as_bytes())
                                && within_upper(&cmp, &upper, smallest.as_bytes())
                        })
                        .collect();
                    assert_eq!(range.collect::<Vec<_>>(), expected, "{lower:?} {upper:?}");
                }
            }
        }
    }
    let narrow = overlapping_range(
        &cmp,
        &files,
        &Bound::Included(key(1000)),
        &Bound::Excluded(key(1030)),
    );
    assert_eq!(narrow, 100..103);
}

#[test]
fn test_a_bounded_iterator_reads_only_the_tables_that_overlap_its_bounds() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    for i in 0..600 {
        write(&mut driver, &mut engine, i as u64, &[(i, Some(b'v'))]);
    }
    call(&mut driver, &mut engine, 80_000, Request::Flush).unwrap();
    drop(engine);
    driver.locked = false;
    let mut engine = open(&mut driver, small_buffer());
    let tables = driver
        .files
        .keys()
        .filter(|f| matches!(f, crate::engine::io::FileId::Table(_)))
        .count();
    assert!(tables >= 6, "{tables} tables");
    driver.reads.clear();

    let id = new_bounded_iter(&mut driver, &mut engine, Some(key(100)), Some(key(110)));
    let scanned = paged_scan(&mut driver, &mut engine, id, true, 4, usize::MAX);
    assert_eq!(scanned.len(), 10);
    let touched: std::collections::HashSet<_> = driver.reads.iter().map(|(f, _)| *f).collect();
    assert!(touched.len() <= 2, "{touched:?} of {tables} tables");

    driver.reads.clear();
    let id = new_bounded_iter(&mut driver, &mut engine, Some(key(100)), Some(key(110)));
    let scanned = paged_scan(&mut driver, &mut engine, id, false, 4, usize::MAX);
    assert_eq!(scanned.len(), 10);
    let touched: std::collections::HashSet<_> = driver.reads.iter().map(|(f, _)| *f).collect();
    assert!(touched.len() <= 2, "{touched:?} of {tables} tables");
}

#[test]
fn test_snapshot_iterators_and_gets_ignore_later_writes() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    write(
        &mut driver,
        &mut engine,
        1,
        &[(1, Some(b'a')), (2, Some(b'a'))],
    );
    let snapshot = match call(
        &mut driver,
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
    write(
        &mut driver,
        &mut engine,
        3,
        &[(1, Some(b'b')), (3, Some(b'b'))],
    );
    for round in 0..200_u64 {
        let at = 50 + usize::try_from(round).unwrap();
        write(&mut driver, &mut engine, 10 + round, &[(at, Some(b'c'))]);
    }

    let request = Request::Get {
        key: key(1),
        snapshot: Some(snapshot),
        options: crate::ReadOptions::default(),
    };
    assert_eq!(
        call(&mut driver, &mut engine, 5, request).unwrap(),
        Response::Value(Some(vec![b'a'; 40]))
    );
    assert_eq!(
        call(&mut driver, &mut engine, 6, get(&key(1))).unwrap(),
        Response::Value(Some(vec![b'b'; 40]))
    );

    let request = Request::NewIterator {
        bounds: crate::cursor::Bounds::all(),
        snapshot: Some(snapshot),
        options: crate::ReadOptions::default(),
    };
    let id = match call(&mut driver, &mut engine, 7, request).unwrap() {
        Response::Iterator(id) => id,
        other => panic!("unexpected {other:?}"),
    };
    let seen = scan_forward(&mut driver, &mut engine, id);
    assert_eq!(
        seen,
        vec![(key(1), vec![b'a'; 40]), (key(2), vec![b'a'; 40])]
    );
}

#[test]
fn test_a_foreign_snapshot_is_rejected() {
    let mut first = MemHost::new();
    let mut other = MemHost::new();
    let mut engine = open(&mut first, small_buffer());
    let mut elsewhere = open(&mut other, small_buffer());
    let snapshot = match call(
        &mut other,
        &mut elsewhere,
        1,
        Request::GetSnapshot {
            options: crate::ReadOptions::default(),
        },
    )
    .unwrap()
    {
        Response::Snapshot(snapshot) => snapshot,
        unexpected => panic!("unexpected {unexpected:?}"),
    };
    let request = Request::NewIterator {
        bounds: crate::cursor::Bounds::all(),
        snapshot: Some(snapshot),
        options: crate::ReadOptions::default(),
    };
    assert!(call(&mut first, &mut engine, 2, request).is_err());
}

#[test]
fn test_closing_an_iterator_answers_its_step_in_flight() {
    use crate::engine::core::{Input, OpId, Output};
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, small_buffer());
    populate(&mut driver, &mut engine);
    drop(engine);
    driver.locked = false;
    let mut engine = open(&mut driver, small_buffer());
    let id = new_iter(&mut driver, &mut engine);

    engine.handle(
        Time::ZERO,
        Input::Request(
            OpId(1),
            Request::Iter {
                id,
                step: IterStep::SeekFirst,
            },
        ),
    );
    let mut pending = Vec::new();
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(io, request, _) => pending.push((io, request)),
            Output::Done(OpId(1), _) => panic!("the step finished before the close"),
            _ => {}
        }
    }
    assert!(!pending.is_empty());

    engine.handle(
        Time::ZERO,
        Input::Request(OpId(2), Request::CloseIterator(id)),
    );
    let mut answered = Vec::new();
    while let Some(output) = engine.poll() {
        if let Output::Done(op, result) = output {
            answered.push((op, result.is_ok()));
        }
    }
    assert!(answered.contains(&(OpId(1), false)));
    assert!(answered.contains(&(OpId(2), true)));

    for (io, request) in pending {
        let result = driver.execute_for_test(request);
        engine.handle(Time::ZERO, Input::Completed(io, result));
    }
    let late = driver.run(&mut engine);
    assert!(
        late.iter()
            .all(|output| !matches!(output, Output::Done(OpId(1), _)))
    );
}

fn close_iter(driver: &mut MemHost, engine: &mut Engine, id: IterId) {
    call(driver, engine, 92_000 + id.0, Request::CloseIterator(id)).unwrap();
}

fn new_iter_at(
    driver: &mut MemHost,
    engine: &mut Engine,
    snapshot: Option<crate::Snapshot>,
) -> IterId {
    match call(
        driver,
        engine,
        93_000,
        Request::NewIterator {
            bounds: crate::cursor::Bounds::all(),
            snapshot,
            options: crate::ReadOptions::default(),
        },
    )
    .unwrap()
    {
        Response::Iterator(id) => id,
        other => panic!("unexpected {other:?}"),
    }
}

fn snapshot(driver: &mut MemHost, engine: &mut Engine) -> crate::Snapshot {
    match call(
        driver,
        engine,
        94_000,
        Request::GetSnapshot {
            options: crate::ReadOptions::default(),
        },
    )
    .unwrap()
    {
        Response::Snapshot(snapshot) => snapshot,
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn test_an_iterator_pins_the_memtable_it_reads_until_it_is_closed() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    write(&mut driver, &mut engine, 1, &[(1, Some(1)), (2, Some(2))]);
    assert_eq!(engine.memtable_pins(), (0, 0));
    let id = new_iter(&mut driver, &mut engine);
    assert_eq!(engine.memtable_pins(), (1, 0));
    close_iter(&mut driver, &mut engine, id);
    assert_eq!(engine.memtable_pins(), (0, 0));
}

#[test]
fn test_an_iterator_keeps_a_flushed_memtable_readable_and_releases_it_on_close() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    write(&mut driver, &mut engine, 1, &[(1, Some(1)), (2, Some(2))]);
    let id = new_iter(&mut driver, &mut engine);
    write(&mut driver, &mut engine, 2, &[(3, Some(3))]);
    call(&mut driver, &mut engine, 3, Request::Flush).unwrap();
    assert_eq!(engine.memtable_pins(), (1, 1));
    let seen = scan_forward(&mut driver, &mut engine, id);
    assert_eq!(
        seen.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
        [key(1), key(2)]
    );
    close_iter(&mut driver, &mut engine, id);
    assert_eq!(engine.memtable_pins(), (0, 0));
}

#[test]
fn test_each_of_several_iterators_holds_its_own_pin() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    write(&mut driver, &mut engine, 1, &[(1, Some(1))]);
    let first = new_iter(&mut driver, &mut engine);
    let second = new_iter_at(&mut driver, &mut engine, None);
    assert_eq!(engine.memtable_pins(), (2, 0));
    call(&mut driver, &mut engine, 2, Request::Flush).unwrap();
    assert_eq!(engine.memtable_pins(), (2, 1));
    close_iter(&mut driver, &mut engine, first);
    assert_eq!(engine.memtable_pins(), (1, 1));
    close_iter(&mut driver, &mut engine, second);
    assert_eq!(engine.memtable_pins(), (0, 0));
}

#[test]
fn test_closing_an_iterator_twice_does_not_release_a_pin_it_does_not_hold() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    write(&mut driver, &mut engine, 1, &[(1, Some(1))]);
    let first = new_iter(&mut driver, &mut engine);
    let second = new_iter(&mut driver, &mut engine);
    close_iter(&mut driver, &mut engine, first);
    close_iter(&mut driver, &mut engine, first);
    assert_eq!(engine.memtable_pins(), (1, 0));
    close_iter(&mut driver, &mut engine, second);
    assert_eq!(engine.memtable_pins(), (0, 0));
}

#[test]
fn test_a_released_snapshot_stops_pinning_even_with_an_iterator_open_on_it() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    write(&mut driver, &mut engine, 1, &[(1, Some(1))]);
    assert!(!engine.has_snapshots());
    let held = snapshot(&mut driver, &mut engine);
    assert!(engine.has_snapshots());
    let id = new_iter_at(&mut driver, &mut engine, Some(held));
    call(
        &mut driver,
        &mut engine,
        95_000,
        Request::ReleaseSnapshot(held),
    )
    .unwrap();
    assert!(!engine.has_snapshots());
    close_iter(&mut driver, &mut engine, id);
}

#[test]
fn test_a_snapshot_pins_no_memtable_and_reads_through_a_flush() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    write(&mut driver, &mut engine, 1, &[(1, Some(1))]);
    let held = snapshot(&mut driver, &mut engine);
    write(&mut driver, &mut engine, 2, &[(1, Some(9))]);
    call(&mut driver, &mut engine, 3, Request::Flush).unwrap();
    assert_eq!(engine.memtable_pins(), (0, 0));
    let request = Request::Get {
        key: key(1),
        snapshot: Some(held),
        options: crate::ReadOptions::default(),
    };
    match call(&mut driver, &mut engine, 4, request).unwrap() {
        Response::Value(value) => assert_eq!(value, Some(vec![1; 40])),
        other => panic!("unexpected {other:?}"),
    }
    call(&mut driver, &mut engine, 5, Request::ReleaseSnapshot(held)).unwrap();
    assert!(!engine.has_snapshots());
}

fn cold_engine(driver: &mut MemHost) -> Engine {
    let mut engine = open(driver, small_buffer());
    populate(driver, &mut engine);
    drop(engine);
    driver.locked = false;
    open(driver, small_buffer())
}

fn fail_step(driver: &mut MemHost, engine: &mut Engine, id: IterId, step: IterStep) -> bool {
    use crate::engine::core::{Input, OpId, Output};
    use crate::versions::filename::ParsedName;
    driver.defer = true;
    engine.handle(
        Time::ZERO,
        Input::Request(OpId(7), Request::Iter { id, step }),
    );
    let mut outputs = driver.run(engine);
    let tables = driver.files.clone();
    driver
        .files
        .retain(|name, _| !matches!(name, ParsedName::Table(_)));
    outputs.extend(driver.complete_all_deferred(engine));
    driver.files = tables;
    driver.defer = false;
    outputs
        .iter()
        .any(|output| matches!(output, Output::Done(OpId(7), Err(_))))
}

fn next(driver: &mut MemHost, engine: &mut Engine, id: IterId) -> Result<Option<Entry>> {
    step(
        driver,
        engine,
        id,
        IterStep::Next {
            max_entries: 3,
            max_bytes: 1 << 20,
        },
    )
}

#[test]
fn test_a_failed_seek_stops_the_iterator_for_good() {
    let mut driver = MemHost::new();
    let mut engine = cold_engine(&mut driver);
    let id = new_iter(&mut driver, &mut engine);
    assert!(fail_step(&mut driver, &mut engine, id, IterStep::SeekFirst));
    assert!(next(&mut driver, &mut engine, id).is_err());
    assert!(step(&mut driver, &mut engine, id, IterStep::SeekFirst).is_err());
    assert!(next(&mut driver, &mut engine, id).is_err());
}

#[test]
fn test_a_failed_seek_from_a_valid_position_does_not_resume_the_old_one() {
    let mut driver = MemHost::new();
    let mut options = small_buffer();
    options.block_size = 128;
    let mut engine = open(&mut driver, options.clone());
    for i in 0..400 {
        write(&mut driver, &mut engine, i as u64, &[(i, Some(b'v'))]);
    }
    drop(engine);
    driver.locked = false;
    let mut engine = open(&mut driver, options);
    let id = new_iter(&mut driver, &mut engine);
    step(&mut driver, &mut engine, id, IterStep::SeekFirst).unwrap();
    assert!(fail_step(
        &mut driver,
        &mut engine,
        id,
        IterStep::Seek(key(390))
    ));
    assert!(next(&mut driver, &mut engine, id).is_err());
    let backwards = IterStep::Prev {
        max_entries: 3,
        max_bytes: 1 << 20,
    };
    assert!(step(&mut driver, &mut engine, id, backwards).is_err());
}

#[test]
fn test_a_failed_next_is_not_reported_as_the_end() {
    let mut driver = MemHost::new();
    let mut engine = cold_engine(&mut driver);
    let id = new_iter(&mut driver, &mut engine);
    step(&mut driver, &mut engine, id, IterStep::SeekFirst).unwrap();
    let far = IterStep::Next {
        max_entries: 1000,
        max_bytes: 1 << 20,
    };
    assert!(fail_step(&mut driver, &mut engine, id, far));
    for _ in 0..3 {
        assert!(next(&mut driver, &mut engine, id).is_err());
    }
    call(&mut driver, &mut engine, 8, Request::CloseIterator(id)).unwrap();
    assert!(call(&mut driver, &mut engine, 9, get(&key(0))).is_ok());
}

fn tombstones(driver: &mut MemHost, engine: &mut Engine, count: usize) {
    let mut batch = WriteBatch::new();
    for i in 0..count {
        batch.put(&key(i), b"v");
    }
    call(driver, engine, 1, Request::Write { batch, sync: false }).unwrap();
    let mut batch = WriteBatch::new();
    for i in 0..count {
        batch.delete(&key(i));
    }
    batch.put(&key(count), b"live");
    call(driver, engine, 2, Request::Write { batch, sync: false }).unwrap();
}

#[test]
fn test_a_step_over_many_deleted_entries_yields_in_bounded_slices() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts().write_buffer_size(64 << 20));
    tombstones(&mut driver, &mut engine, 5000);
    let id = new_iter(&mut driver, &mut engine);
    let before = driver.continues;
    let first = step(&mut driver, &mut engine, id, IterStep::SeekFirst).unwrap();
    assert_eq!(first, Some((key(5000), b"live".to_vec())));
    let slices = driver.continues - before;
    assert!(
        (4..=10).contains(&slices),
        "{slices} continuations for 10000 entries"
    );
}

#[test]
fn test_a_write_between_slices_does_not_change_the_step() {
    use crate::engine::core::{Input, OpId, Output};
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts().write_buffer_size(64 << 20));
    tombstones(&mut driver, &mut engine, 3000);
    let id = new_iter(&mut driver, &mut engine);
    let now = Time::ZERO;
    let seek = Request::Iter {
        id,
        step: IterStep::SeekFirst,
    };
    engine.handle(now, Input::Request(OpId(10), seek));
    let mut answer = None;
    let mut wrote = false;
    while answer.is_none() {
        let mut continued = false;
        while let Some(output) = engine.poll() {
            match output {
                Output::Continue => continued = true,
                Output::Done(OpId(10), result) => answer = Some(result.unwrap()),
                Output::Io(io, request, _) => {
                    let result = driver.execute_for_test(request);
                    engine.handle(now, Input::Completed(io, result));
                }
                _ => {}
            }
        }
        if !wrote {
            let mut batch = WriteBatch::new();
            batch.put(&key(0), b"late");
            engine.handle(
                now,
                Input::Request(OpId(11), Request::Write { batch, sync: false }),
            );
            wrote = true;
        }
        if continued {
            engine.handle(now, Input::Continue);
        }
    }
    assert!(matches!(
        answer,
        Some(Response::Entry(Some((k, v)))) if k == key(3000) && v == b"live"[..]
    ));
}
