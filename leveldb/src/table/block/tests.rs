use super::*;
use crate::options;
use crate::table::block_builder::BlockBuilder;
use crate::util::error::ErrorKind;
use crate::util::iterator::LdbIterator;
use crate::util::test_util::{LdbIteratorIter, test_iterator_properties};

fn get_data() -> Vec<(&'static [u8], &'static [u8])> {
    vec![
        (b"key1", b"value1"),
        (b"loooooooooooooooooooooooooooooooooongerkey1", b"shrtvl1"),
        ("medium length key 1".as_bytes(), "some value 2".as_bytes()),
        (b"prefix_key1", b"value"),
        (b"prefix_key2", b"value"),
        (b"prefix_key3", b"value"),
    ]
}

#[test]
fn test_block_iterator_properties() {
    let o = options::for_test();
    let mut builder = BlockBuilder::new(o.clone());
    let mut data = get_data();
    data.truncate(4);
    for &(k, v) in &data {
        builder.add(k, v);
    }
    let block_contents = builder.finish().unwrap();

    let block = Block::new(o.cmp.clone(), block_contents).unwrap().iter();
    test_iterator_properties(block);
}

#[test]
fn test_block_empty() {
    let mut o = options::for_test();
    o.block_restart_interval = 16;
    let builder = BlockBuilder::new(o);

    let blockc = builder.finish().unwrap();
    assert_eq!(blockc.len(), 8);
    assert_eq!(*blockc, vec![0, 0, 0, 0, 1, 0, 0, 0]);

    let block = Block::new(test_cmp(), blockc).unwrap();

    assert_eq!(
        LdbIteratorIter::wrap(&mut block.iter()).count(),
        0,
        "expected 0 iterations"
    );
}

fn test_cmp() -> Comparator {
    options::for_test().cmp
}

fn assert_bad_contents(data: Vec<u8>) {
    let e = Block::new(test_cmp(), BlockContents::new(data))
        .err()
        .expect("a corrupt block must be rejected");
    assert_eq!(e.kind(), ErrorKind::Corruption);
    assert!(e.message().contains("bad block contents"), "{e}");
}

#[test]
fn test_cpp_port_block_zero_restart_points() {
    assert_bad_contents(vec![0, 0, 0, 0]);
}

#[test]
fn test_block_corrupt_too_short() {
    for bad in [vec![], vec![0u8], vec![0u8, 1], vec![0u8, 1, 2]] {
        assert_bad_contents(bad);
    }
}

#[test]
fn test_block_corrupt_absurd_restart_count() {
    assert_bad_contents(vec![0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff]);
}

#[test]
fn test_block_corrupt_first_restart_not_at_zero() {
    let mut data: Vec<u8> = vec![0, 1, 1, b'a', b'v', 0, 1, 1, b'b', b'v'];
    for _ in 0..10 {
        data.extend_from_slice(&100u32.to_le_bytes());
    }
    data.extend_from_slice(&10u32.to_le_bytes());
    assert_bad_contents(data);
}

#[test]
fn test_block_corrupt_zero_restarts_with_entries() {
    let mut data: Vec<u8> = vec![0, 1, 1, b'a', b'v', 0, 1, 1, b'b', b'v'];
    data.extend_from_slice(&0u32.to_le_bytes());
    assert_bad_contents(data);
}

fn assert_status(it: &BlockIter, msg: &str) {
    let e = it
        .status()
        .expect_err("a corrupt block must report an error");
    assert_eq!(e.kind(), ErrorKind::Corruption);
    assert!(e.message().contains(msg), "{e}");
}

fn assert_bad_entry(it: &BlockIter) {
    assert_status(it, "bad entry in block");
}

#[test]
fn test_block_corrupt_entry_is_sticky() {
    let mut data: Vec<u8> = vec![0, 1, 1, b'a', b'v', 0, 1, 200, b'b'];
    data.extend_from_slice(&0u32.to_le_bytes());
    data.extend_from_slice(&1u32.to_le_bytes());
    let block = Block::new(test_cmp(), BlockContents::new(data)).unwrap();
    let mut it = block.iter();

    assert!(it.advance());
    assert_eq!(it.current().unwrap().0, b"a");
    assert!(it.status().is_ok());
    assert!(!it.advance());
    assert_bad_entry(&it);

    it.reset();
    assert!(!it.advance());
    it.seek(b"a");
    assert!(!it.valid());
    it.seek_to_last();
    assert!(!it.valid());
    assert_bad_entry(&it);
}

#[test]
fn test_block_prev_onto_restart_with_shared_prefix_is_corrupt() {
    let mut data: Vec<u8> = vec![0, 2, 1, b'a', b'a', b'x'];
    data.extend_from_slice(&[1, 1, 1, b'b', b'y']);
    data.extend_from_slice(&[0, 2, 1, b'z', b'z', b'w']);
    data.extend_from_slice(&0u32.to_le_bytes());
    data.extend_from_slice(&6u32.to_le_bytes());
    data.extend_from_slice(&2u32.to_le_bytes());
    let block = Block::new(test_cmp(), BlockContents::new(data)).unwrap();
    let mut it = block.iter();

    for _ in 0..3 {
        assert!(it.advance());
    }
    assert_eq!(it.current().unwrap().0, b"zz");
    assert!(!it.prev());
    assert_bad_entry(&it);
}

#[test]
fn test_block_seek_corrupt_restart_entry() {
    let mut data: Vec<u8> = vec![0, 1, 1, b'a', b'v', 0, 100, 1, b'b', b'v'];
    data.extend_from_slice(&0u32.to_le_bytes());
    data.extend_from_slice(&5u32.to_le_bytes());
    data.extend_from_slice(&2u32.to_le_bytes());
    let block = Block::new(test_cmp(), BlockContents::new(data)).unwrap();
    let mut it = block.iter();

    it.seek(b"b");
    assert!(!it.valid());
    assert_bad_entry(&it);
}

#[test]
fn test_block_intact_status_ok() {
    let o = options::for_test();
    let mut builder = BlockBuilder::new(o.clone());
    for (k, v) in get_data() {
        builder.add(k, v);
    }
    let block = Block::new(o.cmp.clone(), builder.finish().unwrap()).unwrap();
    let mut it = block.iter();
    while it.advance() {}
    it.seek(b"zzz");
    it.seek_to_last();
    while it.prev() {}
    assert!(it.status().is_ok());

    let empty = Block::new(o.cmp.clone(), BlockBuilder::new(o).finish().unwrap()).unwrap();
    let mut it = empty.iter();
    assert!(!it.advance());
    it.seek_to_last();
    assert!(!it.valid());
    it.seek(b"a");
    assert!(!it.valid());
    assert!(it.status().is_ok());
}

fn make_block_with_raw_entry(entry_header: &[u8], body: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(entry_header);
    buf.extend_from_slice(body);
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&1u32.to_le_bytes());
    buf
}

#[test]
fn test_block_corrupt_entry_non_shared_past_buffer() {
    let blockc = make_block_with_raw_entry(&[0, 200, 0], &[]);
    let block = Block::new(test_cmp(), BlockContents::new(blockc)).unwrap();

    let mut it = block.iter();
    assert_eq!(it.next(), None);
    assert!(!it.valid());

    it.seek(b"anything");
    assert!(!it.valid());
    it.seek_to_last();
    assert!(!it.valid());
    assert!(!it.prev());
    assert_bad_entry(&it);
}

#[test]
fn test_block_corrupt_entry_valsize_past_buffer() {
    let blockc = make_block_with_raw_entry(&[0, 1, 200], b"k");
    let block = Block::new(test_cmp(), BlockContents::new(blockc)).unwrap();

    let mut it = block.iter();
    assert_eq!(it.next(), None);
    assert!(!it.valid());

    it.seek(b"k");
    assert!(!it.valid());
    it.seek_to_last();
    assert!(!it.valid());
    assert_bad_entry(&it);
}

#[test]
fn test_block_corrupt_entry_shared_exceeds_key() {
    let blockc = make_block_with_raw_entry(&[5, 1, 0], b"k");
    let block = Block::new(test_cmp(), BlockContents::new(blockc)).unwrap();

    let mut it = block.iter();
    assert_eq!(it.next(), None);
    assert!(!it.valid());

    it.seek(b"k");
    assert!(!it.valid());
    it.seek_to_last();
    assert!(!it.valid());
    assert_bad_entry(&it);
}

#[test]
fn test_block_corrupt_entry_truncated_varint() {
    let blockc = make_block_with_raw_entry(&[0x80], &[]);
    let block = Block::new(test_cmp(), BlockContents::new(blockc)).unwrap();

    let mut it = block.iter();
    assert_eq!(it.next(), None);
    assert!(!it.valid());

    it.seek(b"anything");
    assert!(!it.valid());
    it.seek_to_last();
    assert!(!it.valid());
    assert!(!it.prev());
    assert_bad_entry(&it);
}

#[test]
fn test_block_build_iterate() {
    let data = get_data();
    let mut builder = BlockBuilder::new(options::for_test());

    for &(k, v) in &data {
        builder.add(k, v);
    }

    let block_contents = builder.finish().unwrap();
    let mut block = Block::new(test_cmp(), block_contents).unwrap().iter();
    let mut i = 0;

    assert!(!block.valid());

    for (k, v) in LdbIteratorIter::wrap(&mut block) {
        assert_eq!(&k[..], data[i].0);
        assert_eq!(v, data[i].1);
        i += 1;
    }
    assert_eq!(i, data.len());
}

#[test]
fn test_block_empty_key_is_valid_entry() {
    let o = options::for_test();
    let mut builder = BlockBuilder::new(o.clone());
    builder.add(b"", b"v0");
    builder.add(b"a", b"v1");
    let block = Block::new(o.cmp, builder.finish().unwrap()).unwrap();
    let mut it = block.iter();

    assert_eq!(it.next(), Some((b"".to_vec(), b"v0".to_vec())));
    assert_eq!(it.next(), Some((b"a".to_vec(), b"v1".to_vec())));
    assert_eq!(it.next(), None);

    it.seek(b"");
    assert_eq!(it.current(), Some((b"".to_vec(), b"v0".to_vec())));
    it.seek_to_last();
    assert!(it.prev());
    assert_eq!(it.current(), Some((b"".to_vec(), b"v0".to_vec())));
}

#[test]
fn test_block_iterate_reverse() {
    let mut o = options::for_test();
    o.block_restart_interval = 3;
    let data = get_data();
    let mut builder = BlockBuilder::new(o.clone());

    for &(k, v) in &data {
        builder.add(k, v);
    }

    let block_contents = builder.finish().unwrap();
    let mut block = Block::new(o.cmp.clone(), block_contents).unwrap().iter();

    assert!(!block.valid());
    assert_eq!(block.next(), Some((b"key1".to_vec(), b"value1".to_vec())));
    assert!(block.valid());
    block.next();
    assert!(block.valid());
    block.prev();
    assert!(block.valid());
    assert_eq!(
        block.current(),
        Some((b"key1".to_vec(), b"value1".to_vec()))
    );
    block.prev();
    assert!(!block.valid());

    block.seek_to_last();
    assert!(block.prev());
    assert_eq!(
        block.current(),
        Some((b"prefix_key2".to_vec(), b"value".to_vec()))
    );
}

#[test]
fn test_block_prev_after_reset_or_exhaustion() {
    let o = options::for_test();
    let mut builder = BlockBuilder::new(o.clone());
    builder.add(b"a", b"1");
    builder.add(b"b", b"2");
    builder.add(b"c", b"3");
    let block = Block::new(o.cmp, builder.finish().unwrap()).unwrap();
    let mut it = block.iter();

    while it.advance() {}
    assert!(!it.prev());
    assert!(!it.valid());

    it.seek(b"c");
    it.reset();
    assert!(!it.prev());
    assert!(!it.valid());
}

#[test]
fn test_block_seek() {
    let mut o = options::for_test();
    o.block_restart_interval = 3;

    let data = get_data();
    let mut builder = BlockBuilder::new(o.clone());

    for &(k, v) in &data {
        builder.add(k, v);
    }

    let block_contents = builder.finish().unwrap();

    let mut block = Block::new(o.cmp.clone(), block_contents).unwrap().iter();

    block.seek(b"prefix_key2");
    assert!(block.valid());
    assert_eq!(
        block.current(),
        Some((b"prefix_key2".to_vec(), b"value".to_vec()))
    );

    block.seek(b"prefix_key0");
    assert!(block.valid());
    assert_eq!(
        block.current(),
        Some((b"prefix_key1".to_vec(), b"value".to_vec()))
    );

    block.seek(b"key1");
    assert!(block.valid());
    assert_eq!(
        block.current(),
        Some((b"key1".to_vec(), b"value1".to_vec()))
    );

    block.seek(b"prefix_key3");
    assert!(block.valid());
    assert_eq!(
        block.current(),
        Some((b"prefix_key3".to_vec(), b"value".to_vec()))
    );

    block.seek(b"prefix_key8");
    assert!(!block.valid());
    assert_eq!(block.current(), None);
}

#[test]
fn test_block_seek_to_last() {
    let mut o = options::for_test();

    for block_restart_interval in [2, 6, 10] {
        o.block_restart_interval = block_restart_interval;

        let data = get_data();
        let mut builder = BlockBuilder::new(o.clone());

        for &(k, v) in &data {
            builder.add(k, v);
        }

        let block_contents = builder.finish().unwrap();

        let mut block = Block::new(o.cmp.clone(), block_contents).unwrap().iter();

        block.seek_to_last();
        assert!(block.valid());
        assert_eq!(
            block.current(),
            Some((b"prefix_key3".to_vec(), b"value".to_vec()))
        );
    }
}

#[test]
fn test_cpp_port_block_randomized_model() {
    use crate::rand::rngs::StdRng;
    use crate::rand::{Rng, SeedableRng};
    use crate::util::test_util::test_iterator_matches_model;
    use std::collections::BTreeMap;

    let mut rnd = StdRng::seed_from_u64(0x5eed_1234);

    for &restart_interval in &[1usize, 2, 16] {
        for &num_entries in &[0usize, 1, 3, 10, 50, 200] {
            let mut opt = options::for_test();
            opt.block_restart_interval = restart_interval;

            let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            for _ in 0..num_entries {
                let klen = 1 + (rnd.next_u32() % 8) as usize;
                let vlen = (rnd.next_u32() % 12) as usize;
                let key: Vec<u8> = (0..klen)
                    .map(|_| b'a' + (rnd.next_u32() % 4) as u8)
                    .collect();
                let val: Vec<u8> = (0..vlen).map(|_| rnd.next_u32().to_le_bytes()[0]).collect();
                model.insert(key, val);
            }

            let mut builder = BlockBuilder::new(opt.clone());
            for (k, v) in &model {
                builder.add(k, v);
            }
            let block_contents = builder.finish().unwrap();
            let block = Block::new(opt.cmp, block_contents).unwrap();

            test_iterator_matches_model(&model, || block.iter(), &mut rnd);
        }
    }
}
