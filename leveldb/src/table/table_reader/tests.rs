use crate::options::Options;
use crate::table::format::{FULL_FOOTER_LENGTH, TABLE_BLOCK_CKSUM_LEN, TABLE_BLOCK_COMPRESS_LEN};
use crate::table::table_builder::TableBuilder;
use crate::table::{block, filter, filter::BloomPolicy};
use crate::util::key_types::LookupKey;
use crate::util::poll_cursor::ReadRequest;
use crate::util::test_util::{
    CursorIter, Pair, pair, test_iterator_matches_model, test_iterator_properties,
};
use crate::util::types::SequenceNumber;
use crate::util::{
    entry_cursor::{BlockingCursor, EntryCursor},
    error::ErrorKind,
};
use crate::{compressor, options};

use super::*;

const ZOO: [(&str, &str); 7] = [
    ("ant", "red"),
    ("ape", "tan"),
    ("bee", "blu"),
    ("bug", "grn"),
    ("cow", "pnk"),
    ("cub", "gry"),
    ("yak", "wht"),
];

fn assert_unfiltered(table: &Table) {
    assert!(table.filters.is_none(), "no filter expected");
}

fn zoo_pairs() -> Vec<Pair> {
    ZOO.iter()
        .map(|(k, v)| pair(k.as_bytes(), v.as_bytes()))
        .collect()
}

fn small_blocks() -> Options {
    let mut cfg = options::for_test();
    cfg.block_restart_interval = 2;
    cfg.block_size = 32;
    cfg.write_compressor = Some(std::sync::Arc::new(compressor::SnappyCompressor));
    cfg
}

#[allow(clippy::needless_pass_by_value)]
fn encode<K: AsRef<[u8]>, V: AsRef<[u8]>>(
    cfg: Options,
    entries: impl IntoIterator<Item = (K, V)>,
) -> Vec<u8> {
    let mut out = Vec::new();
    let mut builder = TableBuilder::new(Arc::new(cfg.table_options()), &mut out);
    for (k, v) in entries {
        builder.add(k.as_ref(), v.as_ref()).unwrap();
    }
    builder.finish().unwrap();
    out
}

fn encode_zoo() -> Vec<u8> {
    encode(small_blocks(), ZOO)
}

#[allow(clippy::needless_pass_by_value)]
fn open_with(bytes: Vec<u8>, cfg: Options) -> Arc<Table> {
    let len = bytes.len();
    Table::new(
        FileNum::of(7),
        Arc::new(cfg.table_options()),
        Bytes::from(bytes),
        len,
    )
    .unwrap()
}

fn open(bytes: Vec<u8>) -> Arc<Table> {
    open_with(bytes, options::for_test())
}

fn fetch(table: &Table, key: &[u8]) -> Result<Option<Pair>> {
    table.get_with(key, |k, v| Some(pair(k, v)))
}

fn expect_all_present(table: &Table, expected: &[Pair]) {
    for (k, v) in expected {
        assert_eq!(
            fetch(table, k).unwrap().as_ref(),
            Some(&(k.clone(), v.clone()))
        );
    }
}

fn offset_of(handle: &BlockHandle) -> usize {
    usize::try_from(handle.offset()).unwrap()
}

fn data_handle(table: &Table, n: usize) -> BlockHandle {
    let mut index = table.indexblock.iter();
    for _ in 0..=n {
        assert!(index.step_forward());
    }
    BlockHandle::decode(&index.entry_to_vecs().unwrap().1)
        .unwrap()
        .0
}

fn poison_restart_count(bytes: &mut [u8], block: &BlockHandle) {
    let end = offset_of(block) + usize::try_from(block.size()).unwrap();
    bytes[end - 4..end].copy_from_slice(&u32::MAX.to_le_bytes());
}

fn zoo_with_flipped_block(n: usize) -> Vec<u8> {
    let mut bytes = encode_zoo();
    let at = offset_of(&data_handle(&open(bytes.clone()), n));
    bytes[at] ^= 0xff;
    bytes
}

fn replace_index_with_bogus(table: &mut Arc<Table>) {
    let mut cfg = options::for_test();
    cfg.block_size = 32;
    let mut bb = cfg.table_options().data_block_builder();
    bb.add(b"zzz", &[0xff]);
    let bogus = block::Block::new(cfg.cmp, bb.finish().unwrap()).unwrap();
    Arc::get_mut(table).unwrap().indexblock = bogus;
}

fn halted_error(cur: &TableCursor) -> Error {
    assert!(!cur.is_valid());
    cur.failure()
        .expect_err("a broken block must surface an error")
}

fn assert_halted_on_corruption(cur: &TableCursor) {
    let e = halted_error(cur);
    assert_eq!(e.kind(), ErrorKind::Corruption, "{e}");
}

fn keys_of(cur: &mut TableCursor) -> Vec<Vec<u8>> {
    CursorIter::wrap(cur).map(|(k, _)| k).collect()
}

fn byte_keys(keys: &[&str]) -> Vec<Vec<u8>> {
    keys.iter().map(|k| k.as_bytes().to_vec()).collect()
}

#[test]
fn approx_offset_on_large_values() {
    let mut cfg = options::for_test();
    cfg.block_size = 1024;
    cfg.write_compressor = None;

    let entries: [(&[u8], usize); 7] = [
        (b"m01", 5),
        (b"m02", 9),
        (b"m03", 8_000),
        (b"m04", 120_000),
        (b"m05", 250_000),
        (b"m06", 3),
        (b"m07", 90_000),
    ];
    let bytes = encode(
        cfg.clone(),
        entries.iter().map(|&(k, n)| (k, vec![b'q'; n])),
    );
    let table = open_with(bytes, cfg);

    let probes: [(&[u8], usize, usize); 11] = [
        (b"a", 0, 0),
        (b"m01", 0, 0),
        (b"m01z", 0, 0),
        (b"m02", 0, 0),
        (b"m03", 0, 0),
        (b"m04", 8_000, 9_000),
        (b"m04z", 128_000, 129_000),
        (b"m05", 128_000, 129_000),
        (b"m06", 378_000, 379_000),
        (b"m07", 378_000, 379_000),
        (b"zzz", 468_000, 470_000),
    ];
    for (key, low, high) in probes {
        let got = table.approx_offset_of(key);
        assert!(
            (low..=high).contains(&got),
            "{:?} mapped to {got}, wanted {low}..={high}",
            String::from_utf8_lossy(key)
        );
    }
}

#[test]
fn approx_offset_follows_block_boundaries() {
    let table = open(encode_zoo());
    let mut cur = table.iter();
    let per_key = [0, 0, 0, 43, 43, 43, 87];

    let seen: Vec<usize> = CursorIter::wrap(&mut cur)
        .map(|(k, _)| table.approx_offset_of(&k))
        .collect();
    assert_eq!(seen, per_key);
    assert_eq!(table.approx_offset_of(b"zzzz"), 133);
}

#[test]
fn approx_offset_and_get_cope_with_a_damaged_index() {
    let mut table = open(encode_zoo());
    replace_index_with_bogus(&mut table);

    assert_eq!(
        table.approx_offset_of(b"ant"),
        offset_of(&table.footer.meta_index)
    );
    assert!(fetch(&table, b"ant").is_err());
}

#[test]
fn open_rejects_buffers_shorter_than_a_footer() {
    for len in [0, 1, 10, FULL_FOOTER_LENGTH - 1] {
        let kind = Table::new(
            FileNum::of(1),
            Arc::new(options::for_test().table_options()),
            Bytes::from(vec![0u8; len]),
            len,
        )
        .err()
        .map(|e| e.kind());
        assert_eq!(kind, Some(ErrorKind::Corruption), "buffer of {len} bytes");
    }
}

#[test]
fn iterator_walks_forward_then_backward() {
    let expected = zoo_pairs();
    let table = open(encode_zoo());
    let mut cur = table.iter();

    let mut forward = Vec::new();
    while let Some(entry) = cur.next_entry() {
        forward.push(entry);
    }
    assert_eq!(forward, expected);
    assert!(!cur.is_valid());
    assert!(cur.next_entry().is_none());

    cur.rewind();
    while cur.next_entry().is_some_and(|(k, _)| k != b"yak") {}
    assert!(cur.is_valid());

    let mut backward = Vec::new();
    while cur.step_back() {
        backward.push(cur.entry_to_vecs().unwrap());
    }
    backward.reverse();
    assert_eq!(backward, expected[..6]);
}

#[test]
fn table_without_filter_block_and_filterless_reader() {
    let mut no_filter = options::for_test();
    no_filter.filter_policy = None;
    let bytes = encode(no_filter.clone(), ZOO);
    let footer = read_footer(&bytes, bytes.len()).unwrap();
    let meta = block_io::read_table_block(
        &no_filter.table_options(),
        true,
        &bytes,
        &footer.meta_index,
        bytes.len(),
    )
    .unwrap();
    assert_eq!(CursorIter::wrap(&mut meta.iter()).count(), 0);

    let table = open(bytes);
    assert_unfiltered(&table);
    expect_all_present(&table, &zoo_pairs());

    let filtered_file = encode_zoo();
    let table = open_with(filtered_file, no_filter);
    assert_unfiltered(&table);
    assert!(fetch(&table, b"ant").unwrap().is_some());
}

#[test]
fn every_iterator_flavour_holds_a_table_reference() {
    let table = open(encode_zoo());
    let held = [table.iter(), table.verifying_iter()];
    assert_eq!(Arc::strong_count(&table), held.len() + 1);
}

#[test]
fn filter_matches_stored_keys_only() {
    let table = open(encode_zoo());
    let filter = table.filters.clone().expect("filters should load");
    let mut cur = table.iter();
    while let Some((k, _)) = cur.next_entry() {
        let at = cur.current_handle.as_ref().unwrap().offset();
        assert!(filter.may_contain(at, &k));
        assert!(!filter.may_contain(at, b"not-in-the-table"));
    }
}

#[test]
fn filter_from_a_different_policy_is_not_used() {
    struct Never;
    impl filter::FilterPolicy for Never {
        fn name(&self) -> &'static str {
            "zzz.never"
        }
        fn build_filter(&self, _: &[&[u8]], _: &mut Vec<u8>) {}
        fn may_contain(&self, _: &[u8], _: &[u8]) -> bool {
            false
        }
    }

    let mut cfg = options::for_test();
    cfg.filter_policy = Some(Arc::new(Never));
    let table = open_with(encode_zoo(), cfg);

    assert_unfiltered(&table);
    assert_eq!(fetch(&table, b"ant").unwrap(), Some(pair(b"ant", b"red")));
}

#[test]
fn iterator_state_transitions() {
    let table = open(encode_zoo());
    let mut cur = table.iter();

    assert!(!cur.is_valid() && cur.entry_to_vecs().is_none());
    assert!(!cur.step_back());

    assert!(cur.step_forward());
    let head = cur.entry_to_vecs();
    assert!(head.is_some() && cur.is_valid());

    assert!(cur.step_forward());
    assert!(cur.step_back());
    assert!(cur.is_valid());

    cur.rewind();
    assert!(!cur.is_valid() && cur.entry_to_vecs().is_none());
    assert_eq!(cur.next_entry(), head);
}

#[test]
fn iterator_satisfies_generic_properties() {
    let four: Vec<_> = ZOO[..4].to_vec();
    let table = open(encode(small_blocks(), four));
    test_iterator_properties(table.iter());
}

#[test]
fn prev_after_two_advances_returns_the_earlier_entry() {
    let expected = zoo_pairs();
    let table = open(encode_zoo());
    let mut cur = table.iter();

    for (i, want) in expected[..expected.len() - 1].iter().enumerate() {
        cur.rewind();
        for _ in 0..i + 2 {
            assert!(cur.step_forward());
        }
        assert!(cur.step_back());
        assert_eq!(
            cur.entry_to_vecs().as_ref(),
            Some(want),
            "after stepping back to {i}"
        );
    }
}

#[test]
fn seek_lands_on_first_key_at_or_after_target() {
    let table = open(encode_zoo());
    let mut cur = table.iter();

    let cases: [(&[u8], Option<&[u8]>); 6] = [
        (b"bee", Some(b"bee")),
        (b"ant", Some(b"ant")),
        (b"bbb", Some(b"bee")),
        (b"beef", Some(b"bug")),
        (b"cubs", Some(b"yak")),
        (b"zzz", None),
    ];
    for (target, landed) in cases {
        cur.seek_ge(target);
        assert_eq!(
            cur.entry_to_vecs().map(|(k, _)| k),
            landed.map(<[u8]>::to_vec),
            "seek {:?}",
            String::from_utf8_lossy(target)
        );
        assert_eq!(cur.is_valid(), landed.is_some());
    }
}

#[test]
fn forward_scan_halts_at_flipped_block() {
    let table = open(zoo_with_flipped_block(1));
    let mut cur = table.iter();

    assert_eq!(keys_of(&mut cur), byte_keys(&["ant", "ape", "bee"]));
    assert_halted_on_corruption(&cur);

    cur.seek_first();
    assert_halted_on_corruption(&cur);
    cur.seek_ge(b"yak");
    assert_halted_on_corruption(&cur);
    cur.seek_last();
    assert_halted_on_corruption(&cur);

    let mut inside = table.iter();
    inside.seek_ge(b"bug");
    assert_halted_on_corruption(&inside);

    let mut before = table.iter();
    before.seek_ge(b"ape");
    assert_eq!(before.entry_to_vecs().unwrap().0, b"ape");
    assert!(before.failure().is_ok());
}

#[test]
fn backward_scan_halts_at_flipped_block() {
    let table = open(zoo_with_flipped_block(1));
    let mut cur = table.iter();
    cur.seek_last();
    assert_eq!(cur.entry_to_vecs().unwrap().0, b"yak");
    assert!(!cur.step_back());
    assert_halted_on_corruption(&cur);

    let table = open(zoo_with_flipped_block(2));
    let mut cur = table.iter();
    cur.seek_last();
    assert_halted_on_corruption(&cur);
}

#[test]
fn verifying_iterator_reports_checksum_mismatch_even_when_table_does_not_verify() {
    let mut lax = options::for_test();
    lax.verify_checksums = false;
    let table = open_with(zoo_with_flipped_block(1), lax);

    let mut cur = table.verifying_iter();
    while cur.step_forward() {}
    let e = cur.failure().unwrap_err();
    assert!(e.message().contains("checksum"), "{e}");
}

#[test]
fn iterator_reports_a_malformed_entry() {
    let mut cfg = small_blocks();
    cfg.write_compressor = None;
    cfg.verify_checksums = false;
    let mut bytes = encode(cfg.clone(), ZOO);
    let first = offset_of(&data_handle(&open_with(bytes.clone(), cfg.clone()), 0));
    bytes[first + 1] = 0x7f;

    let table = open_with(bytes, cfg);
    let mut cur = table.iter();
    assert!(!cur.step_forward());
    let e = cur.failure().unwrap_err();
    assert!(e.message().contains("bad entry in block"), "{e}");
    assert!(fetch(&table, b"ant").is_err());
}

#[test]
fn damaged_metaindex_disables_filters_but_not_reads() {
    let mut bytes = encode_zoo();
    let meta = read_footer(&bytes, bytes.len()).unwrap().meta_index;
    bytes[offset_of(&meta)] ^= 0x01;

    for policy in [None, options::for_test().filter_policy] {
        let cfg = Options {
            filter_policy: policy,
            ..options::for_test()
        };
        assert!(cfg.verify_checksums);
        let table = open_with(bytes.clone(), cfg);
        assert_unfiltered(&table);
        expect_all_present(&table, &zoo_pairs());
    }
}

#[test]
fn metaindex_with_absurd_restart_count_disables_filters() {
    let mut cfg = options::for_test();
    cfg.write_compressor = None;
    cfg.verify_checksums = false;
    let mut bytes = encode(cfg.clone(), ZOO);
    let meta = read_footer(&bytes, bytes.len()).unwrap().meta_index;
    poison_restart_count(&mut bytes, &meta);

    let table = open_with(bytes, cfg);
    assert_unfiltered(&table);
    expect_all_present(&table, &zoo_pairs());
}

#[test]
fn data_block_with_absurd_restart_count_is_corruption() {
    let mut cfg = options::for_test();
    cfg.block_size = 32;
    cfg.verify_checksums = false;
    let mut bytes = encode_zoo();
    let handle = data_handle(&open_with(bytes.clone(), cfg.clone()), 0);
    poison_restart_count(&mut bytes, &handle);

    let table = open_with(bytes, cfg);
    let mut cur = table.iter();
    assert!(!cur.step_forward());
    let e = cur.failure().unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Corruption);
    assert!(e.message().contains("bad block contents"), "{e}");
    assert!(fetch(&table, b"ant").is_err());
}

#[test]
fn point_lookups_hit_and_miss() {
    let table = open(encode_zoo());
    let twin = table.clone();

    let mut cur = table.iter();
    for (k, v) in CursorIter::wrap(&mut cur) {
        assert_eq!(fetch(&twin, &k), Ok(Some((k, v))));
    }

    for absent in [
        &b"a"[..],
        b"anta",
        b"an",
        b"antx",
        b"apd",
        b"yaj",
        b"yaa",
        b"yb",
    ] {
        assert_eq!(fetch(&table, absent), Ok(None), "{absent:?}");
    }
}

#[test]
fn internal_key_tables_lookup_and_filter_on_user_keys() {
    let mut cfg = options::for_test();
    cfg.block_restart_interval = 1;
    cfg.block_size = 32;
    cfg.filter_policy = Some(Arc::new(BloomPolicy::new(4)));

    let keyed: Vec<(Vec<u8>, &str)> = ZOO
        .iter()
        .enumerate()
        .map(|(i, (k, v))| {
            let seq = SequenceNumber::of(i as u64 + 2);
            (
                LookupKey::new(k.as_bytes(), seq)
                    .internal_key()
                    .as_bytes()
                    .to_vec(),
                *v,
            )
        })
        .collect();
    let mut bytes = Vec::new();
    {
        let mut builder = TableBuilder::new(cfg.internal_table_options(), &mut bytes);
        for (k, v) in &keyed {
            builder.add(k, v.as_bytes()).unwrap();
        }
        builder.finish().unwrap();
    }
    let len = bytes.len();
    let table = Table::new(
        FileNum::of(1),
        options::for_test().internal_table_options(),
        Bytes::from(bytes),
        len,
    )
    .unwrap();
    let filter = table.filters.clone().unwrap();

    let mut cur = table.iter();
    for (k, v) in CursorIter::wrap(&mut cur) {
        assert_eq!(k.len(), 3 + 8);
        assert_eq!(fetch(&table, &k).unwrap(), Some((k, v)));
    }

    let newer = LookupKey::new(b"ant", SequenceNumber::of(5000));
    assert!(
        fetch(&table, newer.internal_key().as_bytes())
            .unwrap()
            .is_some()
    );

    let mut cur = table.iter();
    while let Some((k, _)) = cur.next_entry() {
        let probe = LookupKey::new(&k, SequenceNumber::of(99));
        let at = cur.current_handle.as_ref().unwrap().offset();
        assert!(filter.may_contain(at, probe.user_key().as_bytes()));
        assert!(!filter.may_contain(at, b"not-in-the-table"));
    }
}

#[test]
fn flipped_first_block_yields_nothing_and_keeps_filters() {
    let mut bytes = encode_zoo();
    bytes[10] ^= 0x01;
    let table = open(bytes);

    assert_eq!(table.filters.as_ref().map(FilterBlockReader::num), Some(1));

    let mut cur = table.iter();
    assert_eq!(keys_of(&mut cur).len(), 0);
    assert_halted_on_corruption(&cur);
}

#[test]
fn read_table_block_honours_the_verify_flag() {
    let mut bytes = encode_zoo();
    let index = read_footer(&bytes, bytes.len()).unwrap().index;
    let crc_at =
        offset_of(&index) + usize::try_from(index.size()).unwrap() + TABLE_BLOCK_COMPRESS_LEN;
    bytes[crc_at] = bytes[crc_at].wrapping_add(1);

    for verify in [true, false] {
        let mut cfg = options::for_test();
        cfg.verify_checksums = verify;
        cfg.write_compressor = Some(std::sync::Arc::new(compressor::SnappyCompressor));
        let outcome =
            block_io::read_table_block(&cfg.table_options(), verify, &bytes, &index, bytes.len());
        match (verify, outcome) {
            (true, Err(e)) => assert_eq!(e.kind(), ErrorKind::Corruption),
            (true, Ok(_)) => panic!("checksum mismatch went unnoticed"),
            (false, outcome) => assert!(outcome.is_ok(), "{:?}", outcome.err()),
        }
    }
}

#[test]
fn a_damaged_filter_block_is_always_ignored() {
    let mut bytes = encode_zoo();
    let meta = read_footer(&bytes, bytes.len()).unwrap().meta_index;
    let base_lg = offset_of(&meta) - TABLE_BLOCK_COMPRESS_LEN - TABLE_BLOCK_CKSUM_LEN - 1;
    bytes[base_lg - 5] ^= 0xff;

    let table = open_with(bytes, options::for_test().verify_checksums(false));
    assert_unfiltered(&table);
    expect_all_present(&table, &zoo_pairs());
}

#[test]
fn a_damaged_index_block_fails_the_open_with_either_checking_option() {
    let mut bytes = encode_zoo();
    let index = read_footer(&bytes, bytes.len()).unwrap().index;
    let crc_at =
        offset_of(&index) + usize::try_from(index.size()).unwrap() + TABLE_BLOCK_COMPRESS_LEN;
    bytes[crc_at] ^= 1;

    let open = |cfg: Options| {
        let len = bytes.len();
        Table::new(
            FileNum::of(7),
            Arc::new(cfg.table_options()),
            Bytes::from(bytes.clone()),
            len,
        )
    };
    let unchecked = options::for_test().verify_checksums(false);
    assert!(open(unchecked.clone()).is_ok());
    for cfg in [
        unchecked.clone().paranoid_checks(true),
        unchecked.verify_checksums(true),
    ] {
        assert_eq!(open(cfg).err().unwrap().kind(), ErrorKind::Corruption);
    }
}

#[test]
fn index_block_keeps_every_entry_as_a_restart_point() {
    let mut cfg = options::for_test();
    cfg.block_size = 100;
    cfg.block_restart_interval = 16;
    cfg.write_compressor = None;
    let bytes = encode(
        cfg.clone(),
        (0..40).map(|i| (format!("row{i:04}"), [b'z'; 50])),
    );
    let table = open_with(bytes, cfg);

    let raw = table.indexblock.contents();
    let tail: [u8; 4] = raw[raw.len() - 4..].try_into().unwrap();
    let restarts = u32::from_le_bytes(tail) as usize;
    let entries = CursorIter::wrap(&mut table.indexblock.iter()).count();
    assert!(entries > 16);
    assert_eq!(restarts, entries);
}

fn leading_block_compression(bytes: &[u8]) -> u8 {
    let footer = read_footer(bytes, bytes.len()).unwrap();
    let cfg = options::for_test();
    let index = block_io::read_table_block(
        &cfg.table_options(),
        true,
        bytes,
        &footer.index,
        bytes.len(),
    )
    .unwrap();
    let first = index.iter().next_entry().unwrap().1;
    let (handle, _) = BlockHandle::decode(&first).unwrap();
    bytes[offset_of(&handle) + usize::try_from(handle.size()).unwrap()]
}

fn noisy_entries() -> Vec<Pair> {
    let mut seed: u32 = 0x00c0_ffee;
    let mut draw = move || {
        seed = seed.wrapping_mul(22_695_477).wrapping_add(1);
        (seed >> 23).to_le_bytes()[0]
    };
    let mut out: Vec<Pair> = (0..300)
        .map(|_| {
            (
                (0..10).map(|_| draw()).collect(),
                (0..48).map(|_| draw()).collect(),
            )
        })
        .collect();
    out.sort();
    out.dedup_by(|a, b| a.0 == b.0);
    out
}

fn repetitive_entries() -> Vec<Pair> {
    (0..300u32)
        .map(|i| (format!("id{i:07}").into_bytes(), vec![b'm'; 160]))
        .collect()
}

#[test]
fn block_compression_choice_depends_on_payload() {
    let cases: [(&str, Vec<Pair>, u8); 2] = [
        (
            "random payload",
            noisy_entries(),
            crate::util::compressor::NO_COMPRESSION,
        ),
        (
            "repetitive payload",
            repetitive_entries(),
            compressor::SnappyCompressor::ID.get(),
        ),
    ];

    for (label, entries, expected_tag) in cases {
        let mut cfg = options::for_test();
        cfg.write_compressor = Some(std::sync::Arc::new(compressor::SnappyCompressor));
        cfg.block_size = 1 << 20;
        let bytes = encode(cfg.clone(), entries.iter().map(|(k, v)| (k, v)));
        assert_eq!(leading_block_compression(&bytes), expected_tag, "{label}");

        let table = open_with(bytes, cfg);
        for (k, v) in &entries {
            let found = fetch(&table, k).unwrap().map(|(_, found)| found);
            assert_eq!(found.as_ref(), Some(v), "{label}");
        }
    }
}

#[test]
fn iterator_agrees_with_a_btreemap_model() {
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::collections::BTreeMap;

    let mut rng = StdRng::seed_from_u64(0x5eed_f00d);

    for block_size in [48usize, 300] {
        for count in [0usize, 1, 4, 12, 60, 150] {
            let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            for _ in 0..count {
                let key_len = 1 + (rng.next_u32() % 7) as usize;
                let val_len = (rng.next_u32() % 24) as usize;
                let key = (0..key_len)
                    .map(|_| b'p' + (rng.next_u32() % 5) as u8)
                    .collect();
                let val = (0..val_len)
                    .map(|_| rng.next_u32().to_le_bytes()[1])
                    .collect();
                model.insert(key, val);
            }

            let mut cfg = options::for_test();
            cfg.block_size = block_size;
            cfg.write_compressor = None;
            let table = open_with(encode(cfg.clone(), &model), cfg);

            test_iterator_matches_model(&model, || table.iter(), &mut rng);
        }
    }
}

fn run_open(
    file: &[u8],
    mut state: TableOpen,
    inject_failure_at: Option<usize>,
) -> (Vec<ReadRequest>, Result<TableMeta>) {
    let mut asked = Vec::new();
    loop {
        let req = state.request();
        let reply = if inject_failure_at == Some(asked.len()) {
            Err(Error::new(ErrorKind::Io, "disk went away"))
        } else {
            let from = usize::try_from(req.offset).unwrap();
            Ok(Bytes::copy_from_slice(&file[from..from + req.len]))
        };
        asked.push(req);
        match state.supply(reply) {
            Ok(Opening::Pending(next)) => state = next,
            Ok(Opening::Done(meta)) => return (asked, Ok(meta)),
            Err(e) => return (asked, Err(e)),
        }
    }
}

fn bloom_options() -> Options {
    let mut cfg = options::for_test();
    cfg.filter_policy = Some(Arc::new(BloomPolicy::new(10)));
    cfg
}

fn staged_open(
    file: &[u8],
    tail: usize,
    fail_at: Option<usize>,
) -> (Vec<ReadRequest>, Result<TableMeta>) {
    let state =
        TableOpen::start_with_tail(Arc::new(bloom_options().table_options()), file.len(), tail)
            .unwrap();
    run_open(file, state, fail_at)
}

#[test]
fn open_with_whole_file_as_tail_needs_one_read() {
    let bytes = encode_zoo();
    let state = TableOpen::start(Arc::new(bloom_options().table_options()), bytes.len()).unwrap();
    let (asked, meta) = run_open(&bytes, state, None);
    assert_eq!(asked.len(), 1);
    assert_eq!((asked[0].offset, asked[0].len), (0, bytes.len()));
    assert!(meta.unwrap().filters.is_some());
}

#[test]
fn open_with_footer_only_tail_reads_each_block_separately() {
    let bytes = encode_zoo();
    let (asked, meta) = staged_open(&bytes, FULL_FOOTER_LENGTH, None);
    assert_eq!(asked.len(), 4);
    assert_eq!(asked[0].offset, (bytes.len() - FULL_FOOTER_LENGTH) as u64);
    assert!(meta.unwrap().filters.is_some());
}

#[test]
fn open_with_mid_sized_tail_skips_blocks_already_covered() {
    let bytes = encode_zoo();
    let baseline = staged_open(&bytes, FULL_FOOTER_LENGTH, None).0;
    let covered = bytes.len() - usize::try_from(baseline[1].offset).unwrap();
    let (asked, meta) = staged_open(&bytes, covered, None);
    assert!(asked.len() < baseline.len());
    assert!(meta.unwrap().filters.is_some());
}

#[test]
fn open_reports_corruption_for_a_mangled_footer() {
    let mut bytes = encode_zoo();
    *bytes.last_mut().unwrap() ^= 0xff;
    let state = TableOpen::start(Arc::new(bloom_options().table_options()), bytes.len()).unwrap();
    let (_, outcome) = run_open(&bytes, state, None);
    assert_eq!(outcome.err().map(|e| e.kind()), Some(ErrorKind::Corruption));
}

#[test]
fn open_treats_index_read_failure_as_fatal_and_filter_failure_as_benign() {
    let bytes = encode_zoo();
    let outcomes: Vec<_> = (0..4)
        .map(|n| staged_open(&bytes, FULL_FOOTER_LENGTH, Some(n)).1)
        .collect();

    assert!(outcomes[0].is_err());
    assert!(outcomes[1].is_err());
    for degraded in &outcomes[2..] {
        assert!(degraded.as_ref().unwrap().filters.is_none());
    }
}

#[test]
fn planned_block_reads_match_get_with() {
    let bytes = encode_zoo();
    let table = open(bytes.clone());

    let mut probes: Vec<Vec<u8>> = ZOO.iter().map(|(k, _)| k.as_bytes().to_vec()).collect();
    probes.extend([b"yak".to_vec(), Vec::new(), b"ape".to_vec()]);

    for probe in probes {
        let direct = fetch(&table, &probe).unwrap();

        let staged = table.locate_block(&probe).unwrap().and_then(|handle| {
            let req = table.plan_block(&handle).unwrap();
            let from = usize::try_from(req.offset).unwrap();
            let raw = Bytes::copy_from_slice(&bytes[from..from + req.len]);
            let decoded = table
                .decode_block(req, raw, true, &mut Scratch::default())
                .unwrap();
            table
                .get_in_block(&decoded, &probe, |k, v| Some(pair(k, v)))
                .unwrap()
        });
        assert_eq!(staged, direct, "probe {probe:?}");
    }
}

fn drain(it: &mut TableCursor, reverse: bool) -> (Vec<Pair>, usize) {
    let step = |it: &mut TableCursor| {
        if reverse {
            it.poll_step_back()
        } else {
            it.poll_step_forward()
        }
    };
    let mut collected = Vec::new();
    let first = if reverse {
        it.poll_seek_last()
    } else {
        it.poll_step_forward()
    };
    let mut rounds = it.drive(first);
    while let Some(entry) = it.entry_to_vecs() {
        collected.push(entry);
        let next = step(it);
        rounds += it.drive(next);
    }
    (collected, rounds)
}

#[test]
fn polled_iteration_equals_blocking_iteration() {
    let bytes = encode_zoo();
    let fresh = || open(bytes.clone());

    let reference_table = fresh();
    let mut reference = Vec::new();
    let mut blocking = reference_table.iter();
    while blocking.step_forward() {
        reference.push(blocking.entry_to_vecs().unwrap());
    }
    assert_ne!(reference.len(), 0);

    let (forward, rounds) = drain(&mut fresh().iter(), false);
    assert_eq!(forward, reference);
    assert!(rounds > 0);

    let (mut reversed, _) = drain(&mut fresh().iter(), true);
    reversed.reverse();
    assert_eq!(reversed, reference);

    for (key, _) in &reference {
        let mut sync_iter = reference_table.iter();
        sync_iter.seek_ge(key);
        let mut async_iter = fresh().iter();
        let poll = async_iter.poll_seek_ge(key);
        async_iter.drive(poll);
        assert_eq!(
            sync_iter.entry_to_vecs(),
            async_iter.entry_to_vecs(),
            "seek {key:?}"
        );
    }
}

fn replace_index_with(table: &mut Arc<Table>, value: &[u8]) {
    let mut cfg = options::for_test();
    cfg.block_size = 32;
    let mut bb = cfg.table_options().data_block_builder();
    bb.add(b"zzz", value);
    let block = block::Block::new(cfg.cmp, bb.finish().unwrap()).unwrap();
    Arc::get_mut(table).unwrap().indexblock = block;
}

fn encoded_handle(offset: u64, size: u64) -> Vec<u8> {
    let mut scratch = [0_u8; BlockHandle::MAX_ENCODED_LEN];
    BlockHandle::new(offset, size)
        .encode_to(&mut scratch)
        .to_vec()
}

fn with_metaindex(bytes: &[u8], entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let cfg = options::for_test();
    let body = bytes.len() - FULL_FOOTER_LENGTH;
    let footer = read_footer(bytes, bytes.len()).unwrap();
    let mut builder = cfg.table_options().data_block_builder();
    for (key, value) in entries {
        builder.add(key, value);
    }
    let payload = builder.finish().unwrap().to_vec();
    let mut digest = crate::util::crc::digest();
    digest.update(&payload);
    digest.update(&[0]);
    let crc = crate::util::crc::mask_crc(digest.finalize()).to_le_bytes();

    let mut out = bytes[..body].to_vec();
    let meta = BlockHandle::new(out.len() as u64, payload.len() as u64);
    out.extend_from_slice(&payload);
    out.push(0);
    out.extend_from_slice(&crc);
    out.extend_from_slice(&Footer::new(meta, footer.index).encode());
    out
}

fn filter_key() -> Vec<u8> {
    format!("filter.{}", bloom_options().filter_policy.unwrap().name()).into_bytes()
}

#[test]
fn unusable_filter_metadata_falls_back_to_unfiltered_reads() {
    let zoo = encode_zoo();
    let mut moved_metaindex = zoo.clone();
    let footer = read_footer(&moved_metaindex, moved_metaindex.len()).unwrap();
    let start = moved_metaindex.len() - FULL_FOOTER_LENGTH;
    let relocated = Footer::new(BlockHandle::new(zoo.len() as u64, 10), footer.index).encode();
    moved_metaindex[start..].copy_from_slice(&relocated);

    let cases = [
        (
            "undecodable filter handle",
            with_metaindex(&zoo, &[(filter_key(), vec![0x80])]),
        ),
        (
            "filter handle past the end of the file",
            with_metaindex(
                &zoo,
                &[(filter_key(), encoded_handle(zoo.len() as u64, 10))],
            ),
        ),
        (
            "empty filter handle",
            with_metaindex(&zoo, &[(filter_key(), encoded_handle(0, 0))]),
        ),
        (
            "no filter entry in the metaindex",
            with_metaindex(&zoo, &[(b"stats.other".to_vec(), encoded_handle(0, 1))]),
        ),
        ("metaindex handle past the end of the file", moved_metaindex),
    ];
    for (name, bytes) in cases {
        let (_, meta) = staged_open(&bytes, FULL_FOOTER_LENGTH, None);
        assert!(meta.unwrap().filters.is_none(), "{name}");
        let table = open_with(bytes, bloom_options());
        assert_unfiltered(&table);
        expect_all_present(&table, &zoo_pairs());
    }
}

#[test]
fn open_reports_a_footer_read_that_comes_back_short() {
    let bytes = encode_zoo();
    let state = TableOpen::start(Arc::new(bloom_options().table_options()), bytes.len()).unwrap();
    let short = Bytes::copy_from_slice(&bytes[bytes.len() - 5..]);
    let e = state.supply(Ok(short)).err().unwrap();
    assert_eq!(e.kind(), ErrorKind::Corruption);
    assert!(e.message().contains("truncated table footer"), "{e}");
}

#[test]
fn a_bad_index_handle_halts_iteration_and_lookups_on_corruption() {
    for (name, value) in [
        ("undecodable", vec![0x80]),
        ("past the end", encoded_handle(1 << 30, 10)),
    ] {
        let mut table = open(encode_zoo());
        replace_index_with(&mut table, &value);
        let mut cur = table.iter();
        cur.seek_first();
        assert_halted_on_corruption(&cur);
        cur.seek_ge(b"ant");
        assert_halted_on_corruption(&cur);
        cur.seek_last();
        assert_halted_on_corruption(&cur);
        assert!(fetch(&table, b"ant").is_err(), "{name}");
    }
}
