use super::FILTER_BASE_LOG2;
use super::*;
use crate::table::filter::{BloomPolicy, FilterPolicy};
use std::sync::Arc;

const BLOCK_KEYS: [&[u8]; 3] = [b"red", b"green", b"blue-ish"];
const NOT_PRESENT: [&[u8]; 3] = [b"pq", b"w1w1", b"nothing-here"];
const PROBE_OFFSETS: [u64; 4] = [0, 700, 4999, 6100];

fn bloom() -> SharedFilterPolicy {
    Arc::new(BloomPolicy::new(32))
}

fn two_filter_block() -> Vec<u8> {
    let mut builder = FilterBlockBuilder::new(bloom());
    for offset in [0, 4096] {
        builder.start_block(offset).unwrap();
        for key in BLOCK_KEYS {
            builder.add_key(key);
        }
    }
    builder.finish().unwrap()
}

fn reader_over(policy: SharedFilterPolicy, bytes: Vec<u8>) -> FilterBlockReader {
    FilterBlockReader::new_owned(policy, bytes)
}

#[test]
fn builder_output_layout() {
    let bytes = two_filter_block();
    let filter_len = BLOCK_KEYS.len() * 4 + 1;
    assert_eq!(bytes.len(), 2 * filter_len + 3 * 4 + 5);

    let (first, rest) = bytes.split_at(filter_len);
    assert_eq!(first, &rest[..filter_len]);
    assert_eq!(
        first,
        [123, 80, 44, 69, 125, 197, 87, 189, 148, 75, 181, 255, 22]
    );

    let trailer = &rest[filter_len..];
    let word = |i: usize| u32::from_le_bytes(trailer[i * 4..i * 4 + 4].try_into().unwrap());
    let flen = u32::try_from(filter_len).unwrap();
    assert_eq!(
        [word(0), word(1), word(2), word(3)],
        [0, flen, flen, 2 * flen]
    );
    assert_eq!(*trailer.last().unwrap(), FILTER_BASE_LOG2);
}

#[test]
fn reader_finds_inserted_keys_and_rejects_others() {
    let reader = reader_over(bloom(), two_filter_block());
    assert_eq!(reader.num(), 3);
    for offset in PROBE_OFFSETS {
        for key in BLOCK_KEYS {
            assert!(
                reader.key_may_match(offset, key),
                "offset={offset} key={key:?}"
            );
        }
        for key in NOT_PRESENT {
            assert!(
                !reader.key_may_match(offset, key),
                "offset={offset} key={key:?}"
            );
        }
    }
}

#[test]
fn reader_accepts_everything_when_block_is_too_short() {
    let cases: [&[u8]; 3] = [&[], &[0], &[0, 0, 0, 0]];
    for bytes in cases {
        let reader = reader_over(bloom(), bytes.to_vec());
        assert_eq!(reader.num(), 0, "bytes={bytes:?}");
        for offset in [0, 2048, 9999] {
            for key in [b"whatever".as_slice(), b""] {
                assert!(reader.key_may_match(offset, key));
            }
        }
    }
}

#[test]
fn reader_ignores_block_with_bad_offset_array_position() {
    let mut bytes = two_filter_block();
    let at = bytes.len() - 5;
    bytes[at..at + 4].fill(0xff);
    let reader = reader_over(bloom(), bytes);
    assert_eq!(reader.num(), 0);
    for offset in [0, 2048, 4096, 8000] {
        for key in BLOCK_KEYS.iter().chain(&NOT_PRESENT) {
            assert!(reader.key_may_match(offset, key));
        }
    }
}

#[test]
fn reader_ignores_block_with_bad_base_lg() {
    let mut bytes = two_filter_block();
    *bytes.last_mut().unwrap() = 0xff;
    let reader = reader_over(bloom(), bytes);
    assert_eq!(reader.num(), 0);
    assert!(reader.key_may_match(4096, b"unseen"));
}

fn fnv_with_seed(data: &[u8], seed: u32) -> u32 {
    data.iter().fold(seed ^ 0x811c_9dc5, |h, &b| {
        (h ^ u32::from(b)).wrapping_mul(16_777_619)
    })
}

struct HashListPolicy;

impl HashListPolicy {
    fn digest(key: &[u8]) -> u32 {
        fnv_with_seed(key, 1)
    }
}

impl FilterPolicy for HashListPolicy {
    fn name(&self) -> &'static str {
        "HashListPolicy"
    }

    fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
        dst.extend(keys.iter().flat_map(|k| Self::digest(k).to_le_bytes()));
    }

    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
        let wanted = Self::digest(key);
        filter
            .as_chunks::<4>()
            .0
            .iter()
            .any(|chunk| u32::from_le_bytes(*chunk) == wanted)
    }
}

fn hash_list_reader(blocks: &[(usize, &[&[u8]])]) -> FilterBlockReader {
    let mut builder = FilterBlockBuilder::new(Arc::new(HashListPolicy));
    for (offset, keys) in blocks {
        builder.start_block(*offset).unwrap();
        for key in *keys {
            builder.add_key(key);
        }
    }
    reader_over(Arc::new(HashListPolicy), builder.finish().unwrap())
}

#[test]
fn builder_without_blocks_yields_minimal_block() {
    let block = FilterBlockBuilder::new(Arc::new(HashListPolicy))
        .finish()
        .unwrap();
    assert_eq!(block, [0, 0, 0, 0, FILTER_BASE_LOG2]);

    let reader = reader_over(Arc::new(HashListPolicy), block);
    for offset in [0, 100_000] {
        assert!(reader.key_may_match(offset, b"foo"));
    }
}

#[test]
fn keys_in_one_range_share_a_single_filter() {
    let reader = hash_list_reader(&[
        (100, &[b"cat", b"dog", b"eel"]),
        (200, &[b"eel"]),
        (300, &[b"fox"]),
    ]);
    for key in [b"cat".as_slice(), b"dog", b"eel", b"fox"] {
        assert!(reader.key_may_match(100, key), "key={key:?}");
    }
    for key in [b"gnu".as_slice(), b"hen"] {
        assert!(!reader.key_may_match(100, key), "key={key:?}");
    }
}

#[test]
fn each_filter_covers_its_own_offset_range() {
    let reader = hash_list_reader(&[
        (0, &[b"cat"]),
        (2000, &[b"dog"]),
        (3100, &[b"eel"]),
        (9000, &[b"eel", b"fox"]),
    ]);
    let all: [&[u8]; 4] = [b"cat", b"dog", b"eel", b"fox"];
    let expectations: [(u64, &[&[u8]]); 4] = [
        (0, &[b"cat", b"dog"]),
        (3100, &[b"eel"]),
        (4100, &[]),
        (9000, &[b"eel", b"fox"]),
    ];
    for (offset, present) in expectations {
        for key in all {
            assert_eq!(
                reader.key_may_match(offset, key),
                present.contains(&key),
                "offset={offset} key={key:?}"
            );
        }
    }
}

#[test]
fn filter_boundaries_follow_base_log2() {
    let base = 1u64 << FILTER_BASE_LOG2;
    let reader = hash_list_reader(&[
        (0, &[b"first"]),
        (usize::try_from(base).unwrap(), &[b"second"]),
        (usize::try_from(3 * base).unwrap(), &[b"fourth"]),
    ]);
    let table: [(u64, &[u8], bool); 8] = [
        (base - 1, b"first", true),
        (base - 1, b"second", false),
        (base, b"second", true),
        (base, b"first", false),
        (2 * base - 1, b"second", true),
        (2 * base, b"second", false),
        (3 * base, b"fourth", true),
        (3 * base + base - 1, b"fourth", true),
    ];
    for (offset, key, expected) in table {
        assert_eq!(
            reader.key_may_match(offset, key),
            expected,
            "offset={offset} key={key:?}"
        );
    }
}

#[test]
fn offsets_past_the_last_filter_match_everything() {
    let reader = reader_over(bloom(), two_filter_block());
    let count = u64::try_from(reader.num()).unwrap();
    assert!(count > 0);

    let beyond = (count + 100) << FILTER_BASE_LOG2;
    let wrapped_u32 = ((1u64 << 32) + 1) << FILTER_BASE_LOG2;
    let enormous = 1u64 << 45;
    for offset in [beyond, wrapped_u32, enormous] {
        for key in [b"red".as_slice(), b"never-inserted"] {
            assert!(
                reader.key_may_match(offset, key),
                "offset={offset} key={key:?}"
            );
        }
    }
}
