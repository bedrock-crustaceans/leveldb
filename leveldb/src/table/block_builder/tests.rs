use super::*;
use crate::options;
use crate::table::block::{Block, BlockContents};
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};

fn sample() -> Vec<(&'static [u8], &'static [u8])> {
    vec![
        (b"alpha", b"one"),
        (b"alpha-beta-gamma-delta-epsilon-zeta-eta-theta", b"two"),
        (b"beta", b"a longer value than the others"),
        (b"stem_a", b"x"),
        (b"stem_b", b"x"),
        (b"stem_c", b"x"),
    ]
}

fn interval(n: usize) -> BlockBuilder {
    let mut opt = options::for_test();
    opt.block_restart_interval = n;
    opt.table_options().data_block_builder()
}

#[test]
fn restarts_are_cut_every_interval_and_sizes_add_up() {
    let mut builder = interval(3);
    for (k, v) in sample() {
        builder.add(k, v);
        assert!(builder.since_restart <= 3);
        assert_eq!(builder.last_key(), k);
    }
    assert_eq!(builder.entries(), 6);
    assert_eq!(builder.restart_offsets.len(), 2);
    assert_eq!(builder.size_estimate(), 126);
    assert_eq!(builder.finish().unwrap().len(), 126);
}

#[test]
fn prefix_lengths() {
    assert_eq!(common_prefix_len(b"", b"abc"), 0);
    assert_eq!(common_prefix_len(b"abc", b"abd"), 2);
    assert_eq!(common_prefix_len(b"abc", b"abcde"), 3);
    assert_eq!(common_prefix_len(b"abcde", b"abc"), 3);
}

#[test]
fn reset_then_reuse_matches_a_fresh_builder() {
    let opt = options::for_test().table_options();
    let mut reused = opt.data_block_builder();
    for (k, v) in sample() {
        reused.add(k, v);
    }
    reused.finish_in_place().unwrap();
    reused.reset();
    assert_eq!((reused.entries(), reused.size_estimate()), (0, 8));
    assert_eq!(reused.last_key(), b"");

    let mut fresh = opt.data_block_builder();
    for builder in [&mut reused, &mut fresh] {
        builder.add(b"x", b"1");
        builder.add(b"y", b"2");
    }
    let reused_bytes = reused.finish_in_place().unwrap().to_vec();
    assert_eq!(reused_bytes, &*fresh.finish().unwrap());

    let block = Block::new(opt.cmp, BlockContents::new(reused_bytes)).unwrap();
    let mut it = block.iter();
    it.seek_ge(b"y");
    assert_eq!(it.entry_to_vecs(), Some((b"y".to_vec(), b"2".to_vec())));
    it.seek_last();
    assert_eq!(it.entry_to_vecs(), Some((b"y".to_vec(), b"2".to_vec())));
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "keys must be added in strictly increasing order")]
fn repeated_key_is_rejected_in_debug_builds() {
    let mut builder = options::for_test().table_options().data_block_builder();
    builder.add(b"prefix_key1", b"a");
    builder.add(b"prefix_key1", b"b");
}
