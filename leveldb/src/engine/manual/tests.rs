use crate::engine::Time;
use crate::engine::core::{Input, OpId, Output, Request, Response};
use crate::engine::io::FileId;
use crate::engine::machine::Engine;
use crate::engine::test_host::{MemHost, call, get, open, opts};
use crate::engine::write_batch::WriteBatch;
use crate::options::Options;

fn small_buffer() -> Options {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    opt
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn put_many(host: &mut MemHost, engine: &mut Engine, op: u64, keys: std::ops::Range<usize>) {
    let mut batch = WriteBatch::new();
    for i in keys {
        batch.put(key(i), [b'v'; 100]);
    }
    call(host, engine, op, Request::Write { batch, sync: false }).unwrap();
}

fn compact(
    host: &mut MemHost,
    engine: &mut Engine,
    op: u64,
    from: Option<usize>,
    to: Option<usize>,
) {
    let request = Request::CompactRange {
        from: from.map(key),
        to: to.map(key),
    };
    assert_eq!(
        call(host, engine, op, request).unwrap(),
        Response::Compacted
    );
}

fn assert_all_readable(host: &mut MemHost, engine: &mut Engine, keys: std::ops::Range<usize>) {
    for i in keys {
        assert_eq!(
            call(host, engine, 1 << 30, get(&key(i))).unwrap(),
            Response::Value(Some(vec![b'v'; 100])),
            "key {i}"
        );
    }
}

#[test]
fn compacting_an_empty_database_answers_at_once() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    compact(&mut host, &mut engine, 1, None, None);
    assert_eq!(engine.level_file_count(), 0);
}

#[test]
fn a_manual_compaction_flushes_the_memtable_first() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    put_many(&mut host, &mut engine, 1, 0..50);
    assert_eq!(engine.level_file_count(), 0);
    compact(&mut host, &mut engine, 2, None, None);
    assert!(engine.level_file_count() > 0);
    assert_all_readable(&mut host, &mut engine, 0..50);
}

#[test]
fn a_full_manual_compaction_empties_level_zero_and_keeps_every_key() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, small_buffer());
    for round in 0..6 {
        put_many(&mut host, &mut engine, round, 0..300);
        call(&mut host, &mut engine, 100 + round, Request::Flush).unwrap();
    }
    compact(&mut host, &mut engine, 200, None, None);
    let counts = engine.level_file_counts();
    assert_eq!(counts[0], 0, "{counts:?}");
    assert!(counts[1..].iter().any(|n| *n > 0), "{counts:?}");
    assert_all_readable(&mut host, &mut engine, 0..300);
}

#[test]
fn a_bounded_manual_compaction_leaves_tables_outside_the_range_alone() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    for (round, keys) in [(0, 0..100), (1, 0..100), (2, 5000..5100)] {
        put_many(&mut host, &mut engine, round, keys);
        call(&mut host, &mut engine, 10 + round, Request::Flush).unwrap();
    }
    let before = engine.version_files();
    let untouched = before.iter().copied().max().unwrap();
    compact(&mut host, &mut engine, 5, Some(0), Some(99));
    let after = engine.version_files();
    assert!(after.contains(&untouched), "{before:?} {after:?}");
    assert_ne!(after, before);
    assert_eq!(engine.level_file_counts()[0], 0);
    assert_all_readable(&mut host, &mut engine, 0..100);
    assert_all_readable(&mut host, &mut engine, 5000..5100);
}

#[test]
fn queued_manual_compactions_are_all_answered_in_order() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    put_many(&mut host, &mut engine, 1, 0..50);
    for op in [10, 11, 12] {
        let request = Request::CompactRange {
            from: None,
            to: None,
        };
        engine.handle(Time::ZERO, Input::Request(OpId(op), request));
    }
    let outputs = host.run(&mut engine);
    let answered: Vec<u64> = outputs
        .iter()
        .filter_map(|output| match output {
            Output::Done(OpId(op), Ok(Response::Compacted)) => Some(*op),
            _ => None,
        })
        .collect();
    assert_eq!(answered, [10, 11, 12]);
}

#[test]
fn a_manual_compaction_over_a_range_with_no_data_does_nothing() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    put_many(&mut host, &mut engine, 1, 0..50);
    call(&mut host, &mut engine, 2, Request::Flush).unwrap();
    let before = engine.version_files();
    compact(&mut host, &mut engine, 3, Some(9000), Some(9100));
    assert_eq!(engine.version_files(), before);
}

#[test]
fn regression_a_manual_compaction_ends_and_lets_writes_through_while_writes_keep_coming() {
    let mut opt = small_buffer();
    opt.max_file_size = 4096;
    opt.level_base_bytes = 16 << 10;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt);
    for i in (0..1500).map(|i| i * 7919 % 1500) {
        put_many(&mut host, &mut engine, 1, i..i + 1);
    }
    host.defer = true;
    let request = Request::CompactRange {
        from: None,
        to: None,
    };
    engine.handle(Time::ZERO, Input::Request(OpId(0), request));
    let mut outputs = host.run(&mut engine);
    let (mut write, mut submitted_at, mut longest_wait) = (0, 0, 0);
    let mut answered = true;
    let mut finished_at = None;
    for step in 0..20_000 {
        if answered {
            answered = false;
            submitted_at = step;
            write += 1;
            let mut batch = WriteBatch::new();
            for i in 0..4 {
                batch.put(key((write * 577 + i * 331) % 1500), [b'v'; 100]);
            }
            let request = Request::Write { batch, sync: false };
            engine.handle(Time::ZERO, Input::Request(OpId(write as u64), request));
            outputs.extend(host.run(&mut engine));
        }
        outputs.extend(host.complete_deferred(&mut engine, 0));
        for output in outputs.drain(..) {
            match output {
                Output::Done(OpId(0), result) => {
                    result.unwrap();
                    finished_at = Some(step);
                }
                Output::Done(_, result) => {
                    result.unwrap();
                    answered = true;
                    longest_wait = longest_wait.max(step - submitted_at);
                }
                _ => {}
            }
        }
        if finished_at.is_some() {
            break;
        }
    }
    let finished_at = finished_at.expect("the compaction ended");
    assert!(
        longest_wait * 4 < finished_at,
        "a write waited {longest_wait} of {finished_at} steps"
    );
    host.complete_all_deferred(&mut engine);
    host.defer = false;
    assert_all_readable(&mut host, &mut engine, 0..1500);
}

#[test]
fn a_compaction_refuses_a_table_whose_index_checksum_does_not_match() {
    for verify in [true, false] {
        let opt = opts().verify_checksums(false).verify_compactions(verify);
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opt.clone());
        for _ in 0..2 {
            put_many(&mut host, &mut engine, 1, 0..40);
            call(&mut host, &mut engine, 2, Request::Flush).unwrap();
        }
        let newest = engine.version_files().into_iter().max().unwrap();
        call(&mut host, &mut engine, 3, Request::Close { flush: true }).unwrap();
        let table = host.files.get_mut(&FileId::Table(newest)).unwrap();
        let index_checksum = table.len() - 48 - 1;
        table[index_checksum] ^= 1;

        let mut engine = open(&mut host, opt);
        assert_all_readable(&mut host, &mut engine, 0..40);
        let result = call(
            &mut host,
            &mut engine,
            5,
            Request::CompactRange {
                from: None,
                to: None,
            },
        );
        assert_eq!(result.is_err(), verify);
    }
}

#[test]
fn reads_of_overlapping_tables_after_a_reopen_do_not_start_a_compaction() {
    let mut opt = opts();
    opt.block_cache_capacity = 0;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt.clone());
    for _ in 0..3 {
        put_many(&mut host, &mut engine, 1, 0..100);
        call(&mut host, &mut engine, 2, Request::Flush).unwrap();
    }
    call(&mut host, &mut engine, 3, Request::Close { flush: true }).unwrap();
    let mut engine = open(&mut host, opt);
    let before = engine.level_file_counts();
    for i in 0..300 {
        call(&mut host, &mut engine, 4, get(&key(i % 100))).unwrap();
    }
    call(&mut host, &mut engine, 5, Request::WaitIdle).unwrap();
    assert_eq!(engine.level_file_counts(), before);
}
