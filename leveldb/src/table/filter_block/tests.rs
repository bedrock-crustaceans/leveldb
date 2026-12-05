use super::FILTER_BASE_LOG2;
use super::get_filter_index;
use super::*;
use crate::table::filter::BloomPolicy;
use std::sync::Arc;

#[test]
fn test_filter_index() {
    assert_eq!(get_filter_index(3777, FILTER_BASE_LOG2), 1);
    assert_eq!(get_filter_index(10000, FILTER_BASE_LOG2), 4);
    assert_eq!(get_filter_index(1 << 45, FILTER_BASE_LOG2), 1 << 34);
}

fn get_keys() -> Vec<&'static [u8]> {
    vec![b"abcd", b"efgh", b"ijkl", b"mnopqrstuvwxyz"]
}

fn produce_filter_block() -> Vec<u8> {
    let keys = get_keys();
    let mut bld = FilterBlockBuilder::new(Arc::new(BloomPolicy::new(32)));

    bld.start_block(0).unwrap();

    for k in &keys {
        bld.add_key(k);
    }

    bld.start_block(5000).unwrap();

    for k in &keys {
        bld.add_key(k);
    }

    bld.finish().unwrap()
}

#[test]
fn test_filter_block_builder() {
    let result = produce_filter_block();
    assert_eq!(result.len(), 2 * (get_keys().len() * 4 + 1) + (3 * 4) + 5);
    assert_eq!(
        result,
        vec![
            234, 195, 25, 155, 61, 141, 173, 140, 221, 28, 222, 92, 220, 112, 234, 227, 22, 234,
            195, 25, 155, 61, 141, 173, 140, 221, 28, 222, 92, 220, 112, 234, 227, 22, 0, 0, 0, 0,
            17, 0, 0, 0, 17, 0, 0, 0, 34, 0, 0, 0, 11,
        ]
    );
}

#[test]
fn test_filter_block_build_read() {
    let result = produce_filter_block();
    let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), result);

    assert_eq!(
        reader.offset_of(usize::try_from(get_filter_index(5121, FILTER_BASE_LOG2)).unwrap()),
        Some(17)
    );

    let unknown_keys: [&[u8]; 3] = [b"xsb", b"9sad", b"assssaaaass"];

    for block_offset in [0, 1024, 5000, 6025] {
        for key in &get_keys() {
            assert!(
                reader.key_may_match(block_offset, key),
                "{block_offset} {key:?} "
            );
        }
        for key in &unknown_keys {
            assert!(!reader.key_may_match(block_offset, key));
        }
    }
}

#[test]
fn test_filter_block_reader_empty_or_short() {
    for data in [vec![], vec![0u8], vec![0u8; 4]] {
        let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), data);
        assert_eq!(reader.num(), 0);
        for off in [0, 1024, 5000] {
            assert!(reader.key_may_match(off, b"anything"));
            assert!(reader.key_may_match(off, b""));
        }
    }
}

#[test]
fn test_filter_block_reader_corrupt_last_word() {
    let mut data = produce_filter_block();
    let n = data.len();
    data[n - 5..n - 1].copy_from_slice(&0xffff_ffff_u32.encode_fixed_light());

    let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), data);
    assert_eq!(reader.num(), 0);
    for off in [0, 1024, 5000, 6025] {
        for key in &get_keys() {
            assert!(reader.key_may_match(off, key));
        }
        assert!(reader.key_may_match(off, b"somerandomkey"));
    }
}

#[test]
fn test_filter_block_reader_corrupt_base_lg() {
    let mut data = produce_filter_block();
    *data.last_mut().unwrap() = 0xff;

    let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), data);
    assert_eq!(reader.num(), 0);
    assert!(reader.key_may_match(5000, b"somerandomkey"));
}

fn test_hash(data: &[u8], seed: u32) -> u32 {
    let mut h: u32 = seed ^ 0x811c_9dc5;
    for &b in data {
        h ^= u32::from(b);
        h = h.wrapping_mul(16_777_619);
    }
    h
}

struct TestHashFilter;
impl crate::table::filter::FilterPolicy for TestHashFilter {
    fn name(&self) -> &'static str {
        "TestHashFilter"
    }
    fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
        for key in keys {
            dst.extend_from_slice(&test_hash(key, 1).to_le_bytes());
        }
    }
    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
        let h = test_hash(key, 1);
        let mut i = 0;
        while i + 4 <= filter.len() {
            let v = u32::from_le_bytes(filter[i..i + 4].try_into().unwrap());
            if v == h {
                return true;
            }
            i += 4;
        }
        false
    }
}

#[test]
fn test_cpp_port_filter_block_empty_builder() {
    let builder = FilterBlockBuilder::new(Arc::new(TestHashFilter));
    let block = builder.finish().unwrap();
    assert_eq!(block, vec![0, 0, 0, 0, 0x0b]);

    let reader = FilterBlockReader::new_owned(Arc::new(TestHashFilter), block);
    assert!(reader.key_may_match(0, b"foo"));
    assert!(reader.key_may_match(100_000, b"foo"));
}

#[test]
fn test_cpp_port_filter_block_single_chunk() {
    let mut builder = FilterBlockBuilder::new(Arc::new(TestHashFilter));
    builder.start_block(100).unwrap();
    builder.add_key(b"foo");
    builder.add_key(b"bar");
    builder.add_key(b"box");
    builder.start_block(200).unwrap();
    builder.add_key(b"box");
    builder.start_block(300).unwrap();
    builder.add_key(b"hello");
    let block = builder.finish().unwrap();

    let reader = FilterBlockReader::new_owned(Arc::new(TestHashFilter), block);
    assert!(reader.key_may_match(100, b"foo"));
    assert!(reader.key_may_match(100, b"bar"));
    assert!(reader.key_may_match(100, b"box"));
    assert!(reader.key_may_match(100, b"hello"));
    assert!(reader.key_may_match(100, b"foo"));
    assert!(!reader.key_may_match(100, b"missing"));
    assert!(!reader.key_may_match(100, b"other"));
}

#[test]
fn test_cpp_port_filter_block_multi_chunk() {
    let mut builder = FilterBlockBuilder::new(Arc::new(TestHashFilter));

    builder.start_block(0).unwrap();
    builder.add_key(b"foo");
    builder.start_block(2000).unwrap();
    builder.add_key(b"bar");

    builder.start_block(3100).unwrap();
    builder.add_key(b"box");

    builder.start_block(9000).unwrap();
    builder.add_key(b"box");
    builder.add_key(b"hello");

    let block = builder.finish().unwrap();
    let reader = FilterBlockReader::new_owned(Arc::new(TestHashFilter), block);

    assert!(reader.key_may_match(0, b"foo"));
    assert!(reader.key_may_match(2000, b"bar"));
    assert!(!reader.key_may_match(0, b"box"));
    assert!(!reader.key_may_match(0, b"hello"));

    assert!(reader.key_may_match(3100, b"box"));
    assert!(!reader.key_may_match(3100, b"foo"));
    assert!(!reader.key_may_match(3100, b"bar"));
    assert!(!reader.key_may_match(3100, b"hello"));

    assert!(!reader.key_may_match(4100, b"foo"));
    assert!(!reader.key_may_match(4100, b"bar"));
    assert!(!reader.key_may_match(4100, b"box"));
    assert!(!reader.key_may_match(4100, b"hello"));

    assert!(reader.key_may_match(9000, b"box"));
    assert!(reader.key_may_match(9000, b"hello"));
    assert!(!reader.key_may_match(9000, b"foo"));
    assert!(!reader.key_may_match(9000, b"bar"));
}

#[test]
fn test_filter_block_reader_index_out_of_range() {
    let result = produce_filter_block();
    let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), result);
    let n = reader.num();
    assert!(n > 0);

    let n = u64::try_from(n).unwrap();
    let huge_offset = (n + 100) << FILTER_BASE_LOG2;
    assert!(get_filter_index(huge_offset, FILTER_BASE_LOG2) >= n);
    let wrapping_offset = ((1 << 32) + 1) << FILTER_BASE_LOG2;
    assert!(reader.key_may_match(wrapping_offset, b"somerandomkey"));
    assert!(reader.key_may_match(huge_offset, b"abcd"));
    assert!(reader.key_may_match(huge_offset, b"somerandomkey"));
}
