use super::write_kv;
use crate::engine::driver::{MemHost, call, open, opts};
use crate::engine::write_batch::WriteBatch;
use crate::engine::{FromResponse, Request, Response};
use crate::util::cmp::{Cmp, DefaultCmp};
use crate::util::error::ErrorKind;
use crate::util::key_types::{InternalKeyBuf, ValueType, cmp_internal_key};
use crate::util::types::SequenceNumber;
use std::cmp::Ordering;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[test]
fn regression_fmt3_default_cmp_separator_matches_upstream() {
    assert_eq!(DefaultCmp.find_shortest_sep(b"abcz", b"b"), b"abcz");
}

#[test]
fn regression_fmt4_internal_key_order_compares_the_type_byte() {
    let seq = SequenceNumber::new(5).unwrap();
    let put = InternalKeyBuf::new(&b"k"[..], seq, ValueType::TypeValue);
    let delete = InternalKeyBuf::new(&b"k"[..], seq, ValueType::TypeDeletion);
    assert_eq!(
        cmp_internal_key(&DefaultCmp, put.as_key(), delete.as_key()),
        Ordering::Less
    );
}

#[test]
fn regression_api12_from_response_rejects_a_mismatched_response() {
    let unit = <() as FromResponse>::from_response(Response::Value(Some(vec![1])));
    let value = <Option<Vec<u8>> as FromResponse>::from_response(Response::Written);
    assert_eq!(unit.unwrap_err().kind(), ErrorKind::Internal);
    assert_eq!(value.unwrap_err().kind(), ErrorKind::Internal);
}

#[test]
fn regression_api22_put_on_a_batch_with_a_full_record_count_does_not_panic() {
    let mut batch = WriteBatch::new();
    batch.put(b"a", b"1");
    let mut raw = batch.as_bytes().to_vec();
    raw[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    let result = catch_unwind(AssertUnwindSafe(|| {
        let mut b = WriteBatch::new();
        if b.set_contents(&raw).is_ok() {
            b.put(b"x", b"y");
        }
    }));
    assert!(result.is_ok(), "put overflowed the record count");
}

struct LenFirst;

impl Cmp for LenFirst {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        a.len().cmp(&b.len()).then_with(|| a.cmp(b))
    }
    fn find_shortest_sep(&self, from: &[u8], _to: &[u8]) -> Vec<u8> {
        from.to_vec()
    }
    fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
        key.to_vec()
    }
    fn id(&self) -> &'static str {
        "known_bugs.LenFirst"
    }
}

fn scan_keys(
    driver: &mut MemHost,
    engine: &mut crate::engine::Engine,
    bounds: &crate::cursor::Bounds,
) -> Vec<String> {
    let request = Request::new_bounded_iterator(None, bounds, crate::ReadOptions::default());
    let Response::Iterator(id) = call(driver, engine, 7_000_000, request).unwrap() else {
        panic!()
    };
    let mut keys = Vec::new();
    let mut r = call(
        driver,
        engine,
        7_000_001,
        Request::step(id, crate::engine::IterStep::SeekFirst),
    )
    .unwrap();
    let mut n = 7_000_002;
    while let Response::Entry(Some((k, _))) = r {
        keys.push(String::from_utf8_lossy(&k).into_owned());
        let step = Request::step(
            id,
            crate::engine::IterStep::Next {
                max_entries: 1,
                max_bytes: 1,
            },
        );
        let Response::Entries(p) = call(driver, engine, n, step).unwrap() else {
            panic!()
        };
        n += 1;
        match p.get(0) {
            Some((k, v)) => r = Response::Entry(Some((k.to_vec(), v.to_vec()))),
            None => break,
        }
    }
    keys
}

#[test]
fn regression_eng12_bounds_follow_the_user_comparator() {
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts().comparator(LenFirst));
    for k in ["a", "b", "c", "d", "aa", "ab", "ac", "ba", "bb", "ca"] {
        write_kv(&mut driver, &mut engine, 0, k, "v");
    }
    let incl = scan_keys(
        &mut driver,
        &mut engine,
        &crate::cursor::Bounds::range(b"b".as_slice()..=b"c".as_slice()),
    );
    let excl = scan_keys(
        &mut driver,
        &mut engine,
        &crate::cursor::Bounds::range((
            std::ops::Bound::Excluded(b"d".to_vec()),
            std::ops::Bound::Included(b"ab".to_vec()),
        )),
    );
    let backward = scan_keys_back(
        &mut driver,
        &mut engine,
        &crate::cursor::Bounds::range(b"b".as_slice()..=b"ab".as_slice()),
    );
    assert_eq!(incl, vec!["b", "c"]);
    assert_eq!(excl, vec!["aa", "ab"]);
    assert_eq!(backward, vec!["ab", "aa", "d", "c", "b"]);
    let prefix = Request::new_bounded_iterator(
        None,
        &crate::cursor::Bounds::prefix(b"a"),
        crate::ReadOptions::default(),
    );
    let refused = call(&mut driver, &mut engine, 7_100_000, prefix).unwrap_err();
    assert_eq!(
        refused.kind(),
        crate::util::error::ErrorKind::InvalidArgument
    );
}

fn scan_keys_back(
    driver: &mut MemHost,
    engine: &mut crate::engine::Engine,
    bounds: &crate::cursor::Bounds,
) -> Vec<String> {
    let request = Request::new_bounded_iterator(None, bounds, crate::ReadOptions::default());
    let Response::Iterator(id) = call(driver, engine, 7_200_000, request).unwrap() else {
        panic!()
    };
    let last = Request::step(id, crate::engine::IterStep::SeekLast);
    let mut keys = Vec::new();
    let mut entry = match call(driver, engine, 7_200_001, last).unwrap() {
        Response::Entry(entry) => entry,
        other => panic!("{other:?}"),
    };
    let mut n = 7_200_002;
    while let Some((k, _)) = entry {
        keys.push(String::from_utf8_lossy(&k).into_owned());
        let step = Request::step(
            id,
            crate::engine::IterStep::Prev {
                max_entries: 1,
                max_bytes: 1,
            },
        );
        let Response::Entries(p) = call(driver, engine, n, step).unwrap() else {
            panic!()
        };
        n += 1;
        entry = p.get(0).map(|(k, v)| (k.to_vec(), v.to_vec()));
    }
    keys
}

#[cfg(all(feature = "zstd", feature = "zlib"))]
#[test]
fn regression_api16_zstd_feature_does_not_shadow_zlib_id2() {
    use crate::options::Options;
    use crate::util::compressor::{Compressor, ZlibCompressor};
    let block: Vec<u8> = (0..4000).map(|i| (i % 7) as u8).collect();
    let zlib = ZlibCompressor::default().encode(&block).unwrap();
    assert!(Options::default().compressor_list.get(2).is_err());
    let decoded = Options::default()
        .register_compressor(ZlibCompressor::default())
        .compressor_list
        .get(2)
        .unwrap()
        .decode(&zlib, crate::compressor::DEFAULT_MAX_BLOCK_SIZE);
    assert_eq!(decoded.unwrap(), block);
}

#[test]
fn regression_api22_a_write_of_a_saturated_batch_is_refused() {
    let mut batch = WriteBatch::new();
    batch.put(b"a", b"1");
    let mut raw = batch.as_bytes().to_vec();
    raw[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut full = WriteBatch::new();
    full.set_contents(&raw).unwrap();
    full.put(b"x", b"y");
    assert_eq!(full.count(), u32::MAX);
    let mut driver = MemHost::new();
    let mut engine = open(&mut driver, opts());
    let request = Request::Write {
        batch: full,
        sync: false,
    };
    let refused = call(&mut driver, &mut engine, 1, request).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
}
