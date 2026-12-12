#![allow(clippy::cast_possible_truncation, clippy::type_complexity)]

use super::*;
use crate::options::{self};
use crate::table::block_builder::BlockBuilder as Builder;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::ErrorKind;
use crate::util::test_util::{CursorIter, test_iterator_matches_model, test_iterator_properties};

type Pair = (Vec<u8>, Vec<u8>);

const SAMPLE: [(&[u8], &[u8]); 6] = [
    (b"apple", b"red"),
    (b"banana-with-a-rather-long-name-indeed-yes", b"y"),
    (b"cherry pie filling", b"sweet one"),
    (b"user/0001", b"x"),
    (b"user/0002", b"x"),
    (b"user/0003", b"x"),
];

fn pair(k: &[u8], v: &[u8]) -> Pair {
    (k.to_vec(), v.to_vec())
}

fn comparator() -> KeyOrder {
    crate::options::for_test().cmp
}

fn build_contents(entries: &[(&[u8], &[u8])], restart_interval: usize) -> BlockContents {
    let mut opts = options::for_test();
    opts.block_restart_interval = restart_interval;
    let mut builder = Builder::new(opts);
    for (k, v) in entries {
        builder.add(k, v);
    }
    builder.finish().unwrap()
}

fn build_block(entries: &[(&[u8], &[u8])], restart_interval: usize) -> Block {
    Block::new(comparator(), build_contents(entries, restart_interval)).unwrap()
}

fn open(bytes: Vec<u8>) -> Result<Block> {
    Block::new(comparator(), BlockContents::new(bytes))
}

fn with_trailer(mut body: Vec<u8>, restarts: &[u32]) -> Vec<u8> {
    for r in restarts {
        body.extend_from_slice(&r.to_le_bytes());
    }
    body.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    body
}

fn expect_corruption(cur: &BlockIter, needle: &str) {
    let err = cur.failure().expect_err("status should carry an error");
    assert_eq!(err.kind(), ErrorKind::Corruption);
    assert!(err.message().contains(needle), "unexpected message: {err}");
}

fn expect_bad_entry(cur: &BlockIter) {
    expect_corruption(cur, "bad entry in block");
}

fn drain(cur: &mut BlockIter) -> Vec<Pair> {
    let mut out = Vec::new();
    while let Some(p) = cur.next_entry() {
        out.push(p);
    }
    out
}

#[test]
fn generic_iterator_contract_holds() {
    let block = build_block(&SAMPLE[..4], 2);
    test_iterator_properties(block.iter());
}

#[test]
fn builder_output_of_nothing_is_a_bare_trailer() {
    let contents = build_contents(&[], 16);
    assert_eq!(contents.len(), 8);
    assert_eq!(*contents, vec![0, 0, 0, 0, 1, 0, 0, 0]);

    let block = Block::new(comparator(), contents).unwrap();
    assert_eq!(CursorIter::wrap(&mut block.iter()).count(), 0);
}

#[test]
fn rejects_malformed_block_contents() {
    let mut first_restart_off =
        with_trailer(vec![0, 1, 1, b'a', b'v', 0, 1, 1, b'b', b'v'], &[100; 10]);
    let len = first_restart_off.len();
    first_restart_off.truncate(len - 4);
    first_restart_off.extend_from_slice(&10u32.to_le_bytes());

    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("empty", vec![]),
        ("one byte", vec![9]),
        ("two bytes", vec![9, 8]),
        ("three bytes", vec![9, 8, 7]),
        ("zero restarts and no data", vec![0, 0, 0, 0]),
        (
            "restart count too large",
            vec![0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff],
        ),
        ("restart array not starting at zero", first_restart_off),
        (
            "entries but no restarts",
            with_trailer(vec![0, 1, 1, b'a', b'v', 0, 1, 1, b'b', b'v'], &[]),
        ),
    ];

    for (name, bytes) in cases {
        let err = open(bytes)
            .err()
            .unwrap_or_else(|| panic!("{name}: accepted"));
        assert_eq!(err.kind(), ErrorKind::Corruption, "{name}");
        assert!(
            err.message().contains("bad block contents"),
            "{name}: {err}"
        );
    }
}

#[test]
fn bad_entry_after_good_one_poisons_the_iterator() {
    let bytes = with_trailer(vec![0, 1, 1, b'q', b'v', 0, 1, 200, b'r'], &[0]);
    let block = open(bytes).unwrap();
    let mut cur = block.iter();

    assert!(cur.step_forward());
    assert_eq!(cur.entry_to_vecs().unwrap().0, b"q");
    assert!(cur.failure().is_ok());

    assert!(!cur.step_forward());
    expect_bad_entry(&cur);

    cur.rewind();
    assert!(!cur.step_forward());
    cur.seek_ge(b"q");
    assert!(!cur.is_valid());
    cur.seek_last();
    assert!(!cur.is_valid());
    expect_bad_entry(&cur);
}

#[test]
fn prev_into_restart_entry_that_shares_a_prefix_is_corruption() {
    let mut body = vec![0, 2, 1, b'a', b'a', b'x'];
    body.extend_from_slice(&[1, 1, 1, b'b', b'y']);
    body.extend_from_slice(&[0, 2, 1, b'z', b'z', b'w']);
    let block = open(with_trailer(body, &[0, 6])).unwrap();
    let mut cur = block.iter();

    assert!(cur.step_forward() && cur.step_forward() && cur.step_forward());
    assert_eq!(cur.entry_to_vecs().unwrap().0, b"zz");
    assert!(!cur.step_back());
    expect_bad_entry(&cur);
}

#[test]
fn seek_through_a_corrupt_restart_entry_fails() {
    let body = vec![0, 1, 1, b'a', b'v', 0, 100, 1, b'b', b'v'];
    let block = open(with_trailer(body, &[0, 5])).unwrap();
    let mut cur = block.iter();

    cur.seek_ge(b"b");
    assert!(!cur.is_valid());
    expect_bad_entry(&cur);
}

#[test]
fn single_entry_corruptions_are_detected_by_every_operation() {
    struct Case {
        name: &'static str,
        entry: &'static [u8],
        probe: &'static [u8],
        check_prev: bool,
    }

    let cases = [
        Case {
            name: "key length beyond buffer",
            entry: &[0, 200, 0],
            probe: b"anything",
            check_prev: true,
        },
        Case {
            name: "value length beyond buffer",
            entry: &[0, 1, 200, b'k'],
            probe: b"k",
            check_prev: false,
        },
        Case {
            name: "shared longer than previous key",
            entry: &[5, 1, 0, b'k'],
            probe: b"k",
            check_prev: false,
        },
        Case {
            name: "varint cut off",
            entry: &[0x80],
            probe: b"anything",
            check_prev: true,
        },
    ];

    for case in cases {
        let block = open(with_trailer(case.entry.to_vec(), &[0])).unwrap();
        let mut cur = block.iter();

        assert_eq!(cur.next_entry(), None, "{}", case.name);
        assert!(!cur.is_valid(), "{}", case.name);
        cur.seek_ge(case.probe);
        assert!(!cur.is_valid(), "{}", case.name);
        cur.seek_last();
        assert!(!cur.is_valid(), "{}", case.name);
        if case.check_prev {
            assert!(!cur.step_back(), "{}", case.name);
        }
        expect_bad_entry(&cur);
    }
}

#[test]
fn healthy_blocks_never_report_errors() {
    let block = build_block(&SAMPLE, 16);
    let mut cur = block.iter();
    drain(&mut cur);
    cur.seek_ge(b"zzz");
    cur.seek_last();
    while cur.step_back() {}
    assert!(cur.failure().is_ok());

    let empty = build_block(&[], 16);
    let mut cur = empty.iter();
    assert!(!cur.step_forward());
    cur.seek_last();
    assert!(!cur.is_valid());
    cur.seek_ge(b"a");
    assert!(!cur.is_valid());
    assert!(cur.failure().is_ok());
}

#[test]
fn forward_scan_yields_every_entry_in_order() {
    let block = build_block(&SAMPLE, 16);
    let mut cur = block.iter();
    assert!(!cur.is_valid());

    let got = drain(&mut cur);
    let want: Vec<Pair> = SAMPLE.iter().map(|(k, v)| pair(k, v)).collect();
    assert_eq!(got, want);
}

#[test]
fn zero_length_key_is_an_ordinary_entry() {
    let block = build_block(&[(b"", b"first"), (b"z", b"second")], 16);
    let mut cur = block.iter();

    assert_eq!(cur.next_entry(), Some(pair(b"", b"first")));
    assert_eq!(cur.next_entry(), Some(pair(b"z", b"second")));
    assert_eq!(cur.next_entry(), None);

    cur.seek_ge(b"");
    assert_eq!(cur.entry_to_vecs(), Some(pair(b"", b"first")));
    cur.seek_last();
    assert!(cur.step_back());
    assert_eq!(cur.entry_to_vecs(), Some(pair(b"", b"first")));
}

#[test]
fn stepping_backwards_across_restart_boundaries() {
    let block = build_block(&SAMPLE, 3);
    let mut cur = block.iter();

    assert!(!cur.is_valid());
    assert_eq!(cur.next_entry(), Some(pair(b"apple", b"red")));
    assert!(cur.is_valid());
    cur.next_entry();
    assert!(cur.is_valid());
    cur.step_back();
    assert!(cur.is_valid());
    assert_eq!(cur.entry_to_vecs(), Some(pair(b"apple", b"red")));
    cur.step_back();
    assert!(!cur.is_valid());

    cur.seek_last();
    assert!(cur.step_back());
    assert_eq!(cur.entry_to_vecs(), Some(pair(b"user/0002", b"x")));
}

#[test]
fn full_reverse_walk_matches_forward_walk() {
    for interval in [1, 2, 3, 4, 16] {
        let block = build_block(&SAMPLE, interval);
        let mut cur = block.iter();
        let forward = drain(&mut cur);

        cur.seek_last();
        let mut backward = vec![cur.entry_to_vecs().unwrap()];
        while cur.step_back() {
            backward.push(cur.entry_to_vecs().unwrap());
        }
        backward.reverse();
        assert_eq!(backward, forward, "restart interval {interval}");
    }
}

#[test]
fn prev_fails_after_exhaustion_or_reset() {
    let block = build_block(&[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")], 16);
    let mut cur = block.iter();

    drain(&mut cur);
    assert!(!cur.step_back());
    assert!(!cur.is_valid());

    cur.seek_ge(b"c");
    cur.rewind();
    assert!(!cur.step_back());
    assert!(!cur.is_valid());
}

#[test]
fn seek_lands_on_first_key_not_less_than_target() {
    let block = build_block(&SAMPLE, 3);
    let mut cur = block.iter();

    let hits: [(&[u8], Option<(&[u8], &[u8])>); 7] = [
        (b"user/0002", Some((b"user/0002", b"x"))),
        (b"user/0000", Some((b"user/0001", b"x"))),
        (b"apple", Some((b"apple", b"red"))),
        (b"user/0003", Some((b"user/0003", b"x"))),
        (b"", Some((b"apple", b"red"))),
        (b"cherry", Some((b"cherry pie filling", b"sweet one"))),
        (b"user/0009", None),
    ];

    for (target, expected) in hits {
        cur.seek_ge(target);
        let want = expected.map(|(k, v)| pair(k, v));
        assert_eq!(cur.is_valid(), want.is_some(), "target {target:?}");
        assert_eq!(cur.entry_to_vecs(), want, "target {target:?}");
    }
}

#[test]
fn seek_to_last_is_independent_of_restart_interval() {
    for interval in [1, 2, 6, 10, 100] {
        let block = build_block(&SAMPLE, interval);
        let mut cur = block.iter();
        cur.seek_last();
        assert!(cur.is_valid(), "interval {interval}");
        assert_eq!(
            cur.entry_to_vecs(),
            Some(pair(b"user/0003", b"x")),
            "interval {interval}"
        );
    }
}

#[test]
fn randomized_blocks_agree_with_a_btreemap() {
    use crate::rand::rngs::StdRng;
    use crate::rand::{Rng, SeedableRng};
    use std::collections::BTreeMap;

    let mut rng = StdRng::seed_from_u64(0xb10c_5eed);

    for interval in [1usize, 2, 16] {
        for count in [0usize, 1, 3, 10, 50, 200] {
            let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            for _ in 0..count {
                let key_len = 1 + rng.next_u32() as usize % 8;
                let val_len = rng.next_u32() as usize % 12;
                let key = (0..key_len)
                    .map(|_| b'a' + (rng.next_u32() % 4) as u8)
                    .collect();
                let val = (0..val_len).map(|_| rng.next_u32() as u8).collect();
                model.insert(key, val);
            }

            let mut opts = options::for_test();
            opts.block_restart_interval = interval;
            let mut builder = Builder::new(opts.clone());
            for (k, v) in &model {
                builder.add(k.as_slice(), v.as_slice());
            }
            let block = Block::new(opts.cmp, builder.finish().unwrap()).unwrap();

            test_iterator_matches_model(&model, || block.iter(), &mut rng);
        }
    }
}
