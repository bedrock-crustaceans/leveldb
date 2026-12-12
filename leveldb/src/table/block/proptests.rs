use super::*;
use crate::options;
use proptest::prelude::*;
use std::collections::BTreeMap;

const STEP_LIMIT: usize = 100_000;

fn tamper(
    entries: &BTreeMap<Vec<u8>, Vec<u8>>,
    interval: usize,
    restart_edits: &[(u8, u32)],
    flips: &[(prop::sample::Index, u8)],
) -> Block {
    let mut opt = options::for_test();
    opt.block_restart_interval = interval;
    let mut builder = opt.table_options().data_block_builder();
    for (k, v) in entries {
        builder.add(k, v);
    }
    let mut data = builder.finish().unwrap().to_vec();
    let restarts = Restarts::locate(&data).unwrap();
    let total = u32::try_from(data.len()).unwrap();
    let entries_len = u32::try_from(restarts.start).unwrap();
    for (index, &(kind, noise)) in (1..restarts.count).zip(restart_edits) {
        let value = match kind {
            0 => 0,
            1 => noise % (entries_len + 1),
            2 => entries_len,
            3 => u32::MAX,
            4 => total + noise % 16,
            5 => noise,
            _ => continue,
        };
        let at = restarts.start + RESTART_WIDTH * index;
        data[at..at + RESTART_WIDTH].copy_from_slice(&value.to_le_bytes());
    }
    if restarts.start > 0 {
        for (position, mask) in flips {
            data[position.index(restarts.start)] ^= mask;
        }
    }
    Block::new(opt.cmp, BlockContents::new(data)).unwrap()
}

fn check_invariants(it: &BlockCursor) {
    if let Place::On(entry) = it.cursor.place {
        assert!(entry.start < entry.value || entry.value == entry.end);
        assert!(entry.value <= entry.end && entry.end <= it.cursor.restarts.start);
        assert!(it.entry().is_some());
    } else {
        assert!(it.entry().is_none());
    }
}

fn drain(it: &mut BlockCursor) {
    let mut steps = 0;
    while it.step_forward() {
        steps += 1;
        assert!(steps <= STEP_LIMIT, "forward walk did not end");
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn arbitrary_bytes_never_panic(
        data in proptest::collection::vec(any::<u8>(), 0..1024),
        target in proptest::collection::vec(any::<u8>(), 0..64),
    ) {
        let Ok(block) = Block::new(options::for_test().cmp, BlockContents::new(data)) else {
            return Ok(());
        };
        let mut it = block.iter();
        drain(&mut it);
        it.seek_ge(&target);
        drain(&mut it);
        it.seek_last();
        let mut steps = 0;
        while it.step_back() {
            steps += 1;
            assert!(steps <= STEP_LIMIT, "backward walk did not end");
        }
        let _ = it.last_key_and_entries();
        let _ = block.seek_with(&target, |k, v| (k.len(), v.len()));
    }

    #[test]
    fn tampered_blocks_keep_the_cursor_consistent(
        entries in proptest::collection::btree_map(
            proptest::collection::vec(b'a'..=b'd', 1..6),
            proptest::collection::vec(any::<u8>(), 0..6),
            0..24,
        ),
        interval in 1usize..=3,
        restart_edits in proptest::collection::vec((0u8..7, any::<u32>()), 0..24),
        flips in proptest::collection::vec((any::<prop::sample::Index>(), 1u8..=255), 0..=3),
        ops in proptest::collection::vec(
            (0u8..5, proptest::collection::vec(b'a'..=b'd', 0..6)),
            0..60,
        ),
    ) {
        let block = tamper(&entries, interval, &restart_edits, &flips);
        let mut it = block.iter();
        for (op, key) in ops {
            match op {
                0 => {
                    it.step_forward();
                }
                1 => {
                    if it.step_back() {
                        assert!(it.is_valid());
                    }
                }
                2 => it.seek_ge(&key),
                3 => it.seek_last(),
                _ => it.rewind(),
            }
            check_invariants(&it);
        }
    }

    #[test]
    fn built_blocks_read_back_in_order(
        pairs in proptest::collection::btree_map(
            proptest::collection::vec(any::<u8>(), 1..64),
            proptest::collection::vec(any::<u8>(), 0..64),
            0..50,
        ),
        interval in 1usize..20,
    ) {
        let mut opt = options::for_test();
        opt.block_restart_interval = interval;
        let mut builder = opt.table_options().data_block_builder();
        for (k, v) in &pairs {
            builder.add(k, v);
        }
        let block = Block::new(opt.cmp, builder.finish().unwrap()).unwrap();
        let mut it = block.iter();
        let mut seen = Vec::new();
        while let Some(pair) = it.next_entry() {
            seen.push(pair);
        }
        assert!(it.failure().is_ok());
        assert!(seen.into_iter().eq(pairs.clone()));
        let expected = pairs.keys().next_back().map(|k| (k.clone(), pairs.len()));
        assert_eq!(it.last_key_and_entries(), expected);
    }
}
