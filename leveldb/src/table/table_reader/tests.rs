use crate::table::block;
use crate::table::filter::BloomPolicy;
use crate::table::table_builder::TableBuilder;
use crate::util::iterator::LdbIterator;
use crate::util::key_types::LookupKey;
use crate::util::test_util::{LdbIteratorIter, test_iterator_properties};
use crate::util::types::SequenceNumber;
use crate::{compressor, options};

use super::*;

fn build_data() -> Vec<(&'static str, &'static str)> {
    vec![
        ("abc", "def"),
        ("abd", "dee"),
        ("bcd", "asa"),
        ("bsr", "a00"),
        ("xyz", "xxx"),
        ("xzz", "yyy"),
        ("zzz", "111"),
    ]
}

fn build_table(data: &[(&'static str, &'static str)]) -> (Vec<u8>, usize) {
    let mut d = Vec::with_capacity(512);
    let mut opt = options::for_test();
    opt.block_restart_interval = 2;
    opt.block_size = 32;
    opt.compressor = Some(compressor::SnappyCompressor::ID);

    {
        let mut b = TableBuilder::new_raw(opt, &mut d);

        for &(k, v) in data {
            b.add(k.as_bytes(), v.as_bytes()).unwrap();
        }

        b.finish().unwrap();
    }

    let size = d.len();
    (d, size)
}

fn build_internal_table() -> (Vec<u8>, usize) {
    let mut d = Vec::with_capacity(512);
    let mut opt = options::for_test();
    opt.block_restart_interval = 1;
    opt.block_size = 32;
    opt.filter_policy = Some(Arc::new(BloomPolicy::new(4)));

    let mut i = 1_u64;
    let data: Vec<(Vec<u8>, &'static str)> = build_data()
        .into_iter()
        .map(|(k, v)| {
            i += 1;
            (
                LookupKey::new(k.as_bytes(), SequenceNumber::of(i))
                    .internal_key()
                    .as_bytes()
                    .to_vec(),
                v,
            )
        })
        .collect();

    {
        let mut b = TableBuilder::new(opt, &mut d);

        for (k, v) in &data {
            b.add(k.as_slice(), v.as_bytes()).unwrap();
        }

        b.finish().unwrap();
    }

    let size = d.len();

    (d, size)
}

fn next_entry(table: &Table, key: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
    table.get_with(key, |k, v| Some((k.to_vec(), v.to_vec())))
}

fn wrap_buffer(src: Vec<u8>) -> Bytes {
    Bytes::from(src)
}

fn ix(n: u64) -> usize {
    usize::try_from(n).unwrap()
}

fn build_table_with_corrupt_block(n: usize) -> (Vec<u8>, usize) {
    let (mut src, size) = build_table(&build_data());
    let table = Table::new_raw(
        FileNum::of(1),
        options::for_test(),
        wrap_buffer(src.clone()),
        size,
    )
    .unwrap();
    let mut index = table.indexblock.iter();
    for _ in 0..=n {
        assert!(index.advance());
    }
    let (handle, _) = BlockHandle::decode(&index.current().unwrap().1).unwrap();
    src[ix(handle.offset())] ^= 0xff;
    (src, size)
}

#[test]
fn test_cpp_port_table_approximate_offset_of_plain() {
    fn between(off: usize, low: usize, high: usize) {
        assert!(
            off >= low && off <= high,
            "offset {off} not in [{low}, {high}]"
        );
    }

    let mut d = Vec::new();
    let mut opt = options::for_test();
    opt.block_size = 1024;
    opt.compressor = None;

    let data: Vec<(&[u8], Vec<u8>)> = vec![
        (&b"k01"[..], b"hello".to_vec()),
        (&b"k02"[..], b"hello2".to_vec()),
        (&b"k03"[..], vec![b'x'; 10000]),
        (&b"k04"[..], vec![b'x'; 200_000]),
        (&b"k05"[..], vec![b'x'; 300_000]),
        (&b"k06"[..], b"hello3".to_vec()),
        (&b"k07"[..], vec![b'x'; 100_000]),
    ];
    {
        let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
        for (k, v) in &data {
            b.add(k, v).unwrap();
        }
        b.finish().unwrap();
    }
    let size = d.len();
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();

    between(table.approx_offset_of(b"abc"), 0, 0);
    between(table.approx_offset_of(b"k01"), 0, 0);
    between(table.approx_offset_of(b"k01a"), 0, 0);
    between(table.approx_offset_of(b"k02"), 0, 0);
    between(table.approx_offset_of(b"k03"), 0, 0);
    between(table.approx_offset_of(b"k04"), 10000, 11000);
    between(table.approx_offset_of(b"k04a"), 210_000, 211_000);
    between(table.approx_offset_of(b"k05"), 210_000, 211_000);
    between(table.approx_offset_of(b"k06"), 510_000, 511_000);
    between(table.approx_offset_of(b"k07"), 510_000, 511_000);
    between(table.approx_offset_of(b"xyz"), 610_000, 612_000);
}

#[test]
fn test_table_approximate_offset() {
    let (src, size) = build_table(&build_data());
    let mut opt = options::for_test();
    opt.block_size = 32;
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
    let mut iter = table.iter();

    let expected_offsets = [0, 0, 0, 42, 42, 42, 86];
    for (i, (k, _)) in LdbIteratorIter::wrap(&mut iter).enumerate() {
        assert_eq!(expected_offsets[i], table.approx_offset_of(&k));
    }

    assert_eq!(132, table.approx_offset_of("{aa".as_bytes()));
}

#[test]
fn test_table_approx_offset_corrupt_index() {
    use crate::table::block_builder::BlockBuilder;

    let (src, size) = build_table(&build_data());
    let mut opt = options::for_test();
    opt.block_size = 32;
    let mut table = Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src), size).unwrap();

    let mut bb = BlockBuilder::new(opt.clone());
    bb.add(b"zzz", &[0xff]);
    let corrupt_index = block::Block::new(opt.cmp, bb.finish().unwrap()).unwrap();
    Arc::get_mut(&mut table).unwrap().indexblock = corrupt_index;

    let fallback = ix(table.footer.meta_index.offset());
    assert_eq!(table.approx_offset_of(b"abc"), fallback);
}

#[test]
fn test_table_get_corrupt_index_errors() {
    use crate::table::block_builder::BlockBuilder;

    let (src, size) = build_table(&build_data());
    let mut opt = options::for_test();
    opt.block_size = 32;
    let mut table = Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src), size).unwrap();

    let mut bb = BlockBuilder::new(opt.clone());
    bb.add(b"zzz", &[0xff]);
    let corrupt_index = block::Block::new(opt.cmp, bb.finish().unwrap()).unwrap();
    Arc::get_mut(&mut table).unwrap().indexblock = corrupt_index;

    assert!(next_entry(&table, b"abc").is_err());
}

#[test]
fn test_table_open_file_shorter_than_footer() {
    use crate::util::error::ErrorKind;

    for len in [0, 1, 10, crate::table::format::FULL_FOOTER_LENGTH - 1] {
        match Table::new_raw(
            FileNum::of(1),
            options::for_test(),
            wrap_buffer(vec![0; len]),
            len,
        ) {
            Err(e) => assert_eq!(e.kind(), ErrorKind::Corruption, "len {len}"),
            Ok(_) => panic!("opened a {len}-byte table"),
        }
    }
}

#[test]
fn test_table_iterator_fwd_bwd() {
    let (src, size) = build_table(&build_data());
    let data = build_data();

    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    let mut iter = table.iter();
    let mut i = 0;

    while let Some((k, v)) = iter.next() {
        assert_eq!(
            (data[i].0.as_bytes(), data[i].1.as_bytes()),
            (k.as_ref(), v.as_ref())
        );
        i += 1;
    }

    assert_eq!(i, data.len());
    assert!(!iter.valid());

    assert!(iter.next().is_none());
    iter.reset();

    while let Some((key, _)) = iter.next() {
        if key.as_slice() == b"zzz" {
            break;
        }
    }

    assert!(iter.valid());
    let mut j = 0;

    while iter.prev() {
        if let Some((k, v)) = iter.current() {
            j += 1;
            assert_eq!(
                (
                    data[data.len() - 1 - j].0.as_bytes(),
                    data[data.len() - 1 - j].1.as_bytes()
                ),
                (k.as_ref(), v.as_ref())
            );
        } else {
            break;
        }
    }

    assert_eq!(j, 6);
}

#[test]
fn test_table_without_filter_policy() {
    let mut opt = options::for_test();
    opt.filter_policy = None;
    let mut src = Vec::new();
    {
        let mut b = TableBuilder::new_raw(opt.clone(), &mut src);
        for (k, v) in build_data() {
            b.add(k.as_bytes(), v.as_bytes()).unwrap();
        }
        b.finish().unwrap();
    }
    let size = src.len();
    let footer = read_footer(&src, size).unwrap();
    let metaindex = table_block::read_table_block(
        Comparator::Bytewise,
        &opt.compressor_list,
        true,
        &src,
        &footer.meta_index,
        size,
    )
    .unwrap();
    assert!(metaindex.iter().next().is_none());

    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    assert!(table.filters.is_none());
    for (k, v) in build_data() {
        let got = next_entry(&table, k.as_bytes()).unwrap();
        assert_eq!(got, Some((k.as_bytes().to_vec(), v.as_bytes().to_vec())));
    }

    let (src, size) = build_table(&build_data());
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
    assert!(table.filters.is_none());
    assert!(next_entry(&table, b"abc").unwrap().is_some());
}

#[test]
fn test_table_iterators_share_the_table() {
    let (src, size) = build_table(&build_data());
    let opt = options::for_test();
    let table = Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src), size).unwrap();
    let iters = [table.iter(), table.verifying_iter(), table.salvage_iter()];
    assert_eq!(Arc::strong_count(&table), 1 + iters.len());
}

#[test]
fn test_table_iterator_filter() {
    let (src, size) = build_table(&build_data());

    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    assert!(table.filters.is_some());
    let filter_reader = table.filters.clone().unwrap();
    let mut iter = table.iter();
    while let Some((k, _)) = iter.next() {
        assert!(filter_reader.key_may_match(iter.current_handle.as_ref().unwrap().offset(), &k));
        assert!(!filter_reader.key_may_match(
            iter.current_handle.as_ref().unwrap().offset(),
            b"somerandomkey"
        ));
    }
}

#[test]
fn test_table_ignores_filter_of_other_policy() {
    struct RejectAll;
    impl filter::FilterPolicy for RejectAll {
        fn name(&self) -> &'static str {
            "aaa.reject-all"
        }
        fn create_filter(&self, _: &[&[u8]], _: &mut Vec<u8>) {}
        fn key_may_match(&self, _: &[u8], _: &[u8]) -> bool {
            false
        }
    }

    let (src, size) = build_table(&build_data());
    let mut opt = options::for_test();
    opt.filter_policy = Some(Arc::new(RejectAll));
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();

    assert!(table.filters.is_none());
    assert_eq!(
        next_entry(&table, b"abc").unwrap(),
        Some((b"abc".to_vec(), b"def".to_vec()))
    );
}

#[test]
fn test_table_iterator_state_behavior() {
    let (src, size) = build_table(&build_data());

    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    let mut iter = table.iter();

    assert!(!iter.valid());
    assert!(iter.current().is_none());
    assert!(!iter.prev());

    assert!(iter.advance());
    let first = iter.current();
    assert!(iter.valid());
    assert!(iter.current().is_some());

    assert!(iter.advance());
    assert!(iter.prev());
    assert!(iter.valid());

    iter.reset();
    assert!(!iter.valid());
    assert!(iter.current().is_none());
    assert_eq!(first, iter.next());
}

#[test]
fn test_table_iterator_behavior_standard() {
    let mut data = build_data();
    data.truncate(4);
    let (src, size) = build_table(&data);
    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    test_iterator_properties(table.iter());
}

#[test]
fn test_table_iterator_values() {
    let (src, size) = build_table(&build_data());
    let data = build_data();

    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    let mut iter = table.iter();
    let mut i = 0;

    iter.next();
    iter.next();

    loop {
        iter.prev();

        if let Some((k, v)) = iter.current() {
            assert_eq!(
                (data[i].0.as_bytes(), data[i].1.as_bytes()),
                (k.as_ref(), v.as_ref())
            );
        } else {
            break;
        }

        i += 1;
        if iter.next().is_none() || iter.next().is_none() {
            break;
        }
    }

    assert_eq!(i, 6);
}

#[test]
fn test_table_iterator_seek() {
    let (src, size) = build_table(&build_data());

    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    let mut iter = table.iter();

    iter.seek(b"bcd");
    assert!(iter.valid());
    assert_eq!(iter.current(), Some((b"bcd".to_vec(), b"asa".to_vec())));
    iter.seek(b"abc");
    assert!(iter.valid());
    assert_eq!(iter.current(), Some((b"abc".to_vec(), b"def".to_vec())));

    iter.seek("{{{".as_bytes());
    assert!(!iter.valid());
    iter.seek(b"bbb");
    assert!(iter.valid());
}

#[test]
fn test_table_iterator_seek_past_block_end() {
    let (src, size) = build_table(&build_data());
    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    let mut iter = table.iter();

    iter.seek(b"bcde");
    assert_eq!(iter.current().map(|(k, _)| k), Some(b"bsr".to_vec()));
    iter.seek(b"xzzz");
    assert_eq!(iter.current().map(|(k, _)| k), Some(b"zzz".to_vec()));
}

fn assert_stopped(iter: &TableIterator) {
    assert!(!iter.valid());
    assert_corruption(iter);
}

fn assert_corruption(iter: &TableIterator) {
    let e = iter
        .status()
        .expect_err("an unreadable block must be reported");
    assert_eq!(e.kind(), error::ErrorKind::Corruption, "{e}");
}

#[test]
fn test_table_iterator_stops_at_unreadable_block() {
    let (src, size) = build_table_with_corrupt_block(1);
    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

    let mut iter = table.iter();
    let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
    assert_eq!(keys, vec![&b"abc"[..], b"abd", b"bcd"]);
    assert_stopped(&iter);

    iter.seek_to_first();
    assert_stopped(&iter);
    iter.seek(b"zzz");
    assert_stopped(&iter);
    iter.seek_to_last();
    assert_stopped(&iter);

    let mut iter = table.iter();
    iter.seek(b"bsr");
    assert_stopped(&iter);

    let mut iter = table.iter();
    iter.seek(b"abd");
    assert_eq!(iter.current().unwrap().0, b"abd");
    assert!(iter.status().is_ok());
}

#[test]
fn test_table_iterator_backward_stops_at_unreadable_block() {
    let (src, size) = build_table_with_corrupt_block(1);
    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

    let mut iter = table.iter();
    iter.seek_to_last();
    assert_eq!(iter.current().unwrap().0, b"zzz");
    assert!(!iter.prev());
    assert_stopped(&iter);

    let (src, size) = build_table_with_corrupt_block(2);
    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

    let mut iter = table.iter();
    iter.seek_to_last();
    assert_stopped(&iter);
}

#[test]
fn test_table_verifying_iter_checks_checksums() {
    let (src, size) = build_table_with_corrupt_block(1);
    let mut opt = options::for_test();
    opt.verify_checksums = false;
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();

    let mut iter = table.verifying_iter();
    while iter.advance() {}
    let e = iter.status().unwrap_err();
    assert!(e.message().contains("checksum"), "{e}");
}

#[test]
fn test_table_salvage_iter_skips_unreadable_block() {
    let (src, size) = build_table_with_corrupt_block(1);
    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

    let mut iter = table.salvage_iter();
    let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
    assert_eq!(keys, vec![&b"abc"[..], b"abd", b"bcd", b"zzz"]);
    assert_corruption(&iter);

    let mut iter = table.salvage_iter();
    iter.seek_to_last();
    let mut keys = vec![iter.current().unwrap().0];
    while iter.prev() {
        keys.push(iter.current().unwrap().0);
    }
    assert_eq!(keys, vec![&b"zzz"[..], b"bcd", b"abd", b"abc"]);
    assert_corruption(&iter);
}

#[test]
fn test_table_iterator_stops_at_bad_entry() {
    let mut opt = options::for_test();
    opt.block_restart_interval = 2;
    opt.block_size = 32;
    opt.compressor = None;
    opt.verify_checksums = false;
    let mut src = Vec::new();
    {
        let mut b = TableBuilder::new_raw(opt.clone(), &mut src);
        for (k, v) in build_data() {
            b.add(k.as_bytes(), v.as_bytes()).unwrap();
        }
        b.finish().unwrap();
    }
    let size = src.len();
    let table =
        Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src.clone()), size).unwrap();
    let (handle, _) = BlockHandle::decode(&table.indexblock.iter().next().unwrap().1).unwrap();
    src[ix(handle.offset()) + 1] = 0x7f;

    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
    let mut iter = table.iter();
    assert!(!iter.advance());
    let e = iter.status().unwrap_err();
    assert!(e.message().contains("bad entry in block"), "{e}");
    assert!(next_entry(&table, b"abc").is_err());
}

#[test]
fn test_table_with_unreadable_metaindex() {
    let (mut src, size) = build_table(&build_data());
    let meta = read_footer(&src, size).unwrap().meta_index;
    src[ix(meta.offset())] ^= 0x01;

    for filter_policy in [None, options::for_test().filter_policy] {
        let opt = Options {
            filter_policy,
            ..options::for_test()
        };
        assert!(opt.verify_checksums);
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src.clone()), size).unwrap();
        assert!(table.filters.is_none());
        for (k, v) in build_data() {
            let got = next_entry(&table, k.as_bytes()).unwrap();
            assert_eq!(got, Some((k.as_bytes().to_vec(), v.as_bytes().to_vec())));
        }
    }
}

#[test]
fn test_table_with_unparsable_metaindex_has_no_filter() {
    let mut opt = options::for_test();
    opt.compressor = None;
    opt.verify_checksums = false;
    let mut src = Vec::new();
    {
        let mut b = TableBuilder::new_raw(opt.clone(), &mut src);
        for (k, v) in build_data() {
            b.add(k.as_bytes(), v.as_bytes()).unwrap();
        }
        b.finish().unwrap();
    }
    let size = src.len();
    let meta = read_footer(&src, size).unwrap().meta_index;
    let count_off = ix(meta.offset() + meta.size()) - 4;
    src[count_off..count_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());

    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
    assert!(table.filters.is_none());
    for (k, v) in build_data() {
        let got = next_entry(&table, k.as_bytes()).unwrap();
        assert_eq!(got, Some((k.as_bytes().to_vec(), v.as_bytes().to_vec())));
    }
}

#[test]
fn test_table_rejects_block_with_bad_restarts() {
    let mut opt = options::for_test();
    opt.block_size = 32;
    opt.verify_checksums = false;
    let (mut src, size) = build_table(&build_data());
    let table =
        Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src.clone()), size).unwrap();
    let (handle, _) = BlockHandle::decode(&table.indexblock.iter().next().unwrap().1).unwrap();
    let count_off = ix(handle.offset() + handle.size()) - 4;
    src[count_off..count_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());

    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
    let mut iter = table.iter();
    assert!(!iter.advance());
    let e = iter.status().unwrap_err();
    assert_eq!(e.kind(), error::ErrorKind::Corruption);
    assert!(e.message().contains("bad block contents"), "{e}");
    assert!(next_entry(&table, b"abc").is_err());
}

#[test]
fn test_table_get() {
    let (src, size) = build_table(&build_data());

    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    let table2 = table.clone();

    let mut iter = table.iter();
    for (k, v) in LdbIteratorIter::wrap(&mut iter) {
        let r = next_entry(&table2, &k);
        assert_eq!(Ok(Some((k, v))), r);
    }

    assert!(next_entry(&table, b"aaa").unwrap().is_none());
    assert!(next_entry(&table, b"aaaa").unwrap().is_none());
    assert!(next_entry(&table, b"aa").unwrap().is_none());
    assert!(next_entry(&table, b"abcd").unwrap().is_none());
    assert!(next_entry(&table, b"abb").unwrap().is_none());
    assert!(next_entry(&table, b"zzy").unwrap().is_none());
    assert!(next_entry(&table, b"zz1").unwrap().is_none());
    assert!(next_entry(&table, "zz{".as_bytes()).unwrap().is_none());
}

#[test]
fn test_table_internal_keys() {
    use crate::util::key_types::LookupKey;

    let (src, size) = build_internal_table();

    let table = Table::new(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
    let filter_reader = table.filters.clone().unwrap();

    let mut iter = table.iter();
    for (k, v) in LdbIteratorIter::wrap(&mut iter) {
        assert_eq!(k.len(), 3 + 8);
        assert_eq!(next_entry(&table, &k).unwrap(), Some((k, v)));
    }

    assert!(
        next_entry(
            &table,
            LookupKey::new(b"abc", SequenceNumber::of(1000))
                .internal_key()
                .as_bytes()
        )
        .unwrap()
        .is_some()
    );

    let mut iter = table.iter();

    while let Some((k, _)) = iter.next() {
        let lk = LookupKey::new(&k, SequenceNumber::of(123));
        let userkey = lk.user_key();

        assert!(filter_reader.key_may_match(
            iter.current_handle.as_ref().unwrap().offset(),
            userkey.as_bytes()
        ));
        assert!(!filter_reader.key_may_match(
            iter.current_handle.as_ref().unwrap().offset(),
            b"somerandomkey"
        ));
    }
}

#[test]
fn test_table_reader_checksum() {
    let (mut src, size) = build_table(&build_data());

    src[10] += 1;

    let table =
        Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

    assert!(table.filters.is_some());
    assert_eq!(table.filters.as_ref().unwrap().num(), 1);

    let mut iter = table.iter();
    assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 0);
    assert_stopped(&iter);
}

#[test]
fn test_read_table_block_verify_checksums_gate() {
    use crate::util::error::ErrorKind;

    let (mut src, size) = build_table(&build_data());

    let footer = read_footer(&src, size).unwrap();
    let index_handle = footer.index;

    let cksum_off = ix(index_handle.offset() + index_handle.size())
        + crate::table::format::TABLE_BLOCK_COMPRESS_LEN;
    src[cksum_off] = src[cksum_off].wrapping_add(1);

    let mut opt_verify = options::for_test();
    assert!(opt_verify.verify_checksums);
    opt_verify.compressor = Some(compressor::SnappyCompressor::ID);
    let res = table_block::read_table_block(
        opt_verify.cmp,
        &opt_verify.compressor_list,
        true,
        &src,
        &index_handle,
        size,
    );
    match res {
        Err(s) => assert_eq!(s.kind(), ErrorKind::Corruption),
        Ok(_) => panic!("expected Corruption with verify_checksums enabled"),
    }

    let mut opt_noverify = options::for_test();
    opt_noverify.verify_checksums = false;
    opt_noverify.compressor = Some(compressor::SnappyCompressor::ID);
    let res = table_block::read_table_block(
        opt_noverify.cmp,
        &opt_noverify.compressor_list,
        false,
        &src,
        &index_handle,
        size,
    );
    assert!(
        res.is_ok(),
        "with verify_checksums disabled the corrupted block must still be read: {:?}",
        res.err()
    );
}

#[test]
fn test_table_filter_block_checksum_verified() {
    let (mut src, size) = build_table(&build_data());
    let footer = read_footer(&src, size).unwrap();
    let base_lg_off = ix(footer.meta_index.offset())
        - crate::table::format::TABLE_BLOCK_COMPRESS_LEN
        - crate::table::format::TABLE_BLOCK_CKSUM_LEN
        - 1;
    src[base_lg_off] = 0xff;

    let opt = options::for_test();
    assert!(opt.verify_checksums);
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src.clone()), size).unwrap();
    assert!(table.filters.is_none());
    assert!(next_entry(&table, b"abc").unwrap().is_some());

    let mut opt = options::for_test();
    opt.verify_checksums = false;
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
    assert!(next_entry(&table, b"abc").unwrap().is_some());
}

#[test]
fn test_table_index_block_restart_interval() {
    use integer_encoding::FixedInt;

    let mut opt = options::for_test();
    opt.block_size = 100;
    opt.block_restart_interval = 16;
    opt.compressor = None;
    let mut d = Vec::new();
    {
        let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
        for i in 0..40 {
            b.add(format!("key{i:04}").as_bytes(), &[b'v'; 50]).unwrap();
        }
        b.finish().unwrap();
    }
    let size = d.len();
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();

    let index = table.indexblock.contents();
    let num_restarts = u32::decode_fixed(&index[index.len() - 4..]).unwrap() as usize;
    let mut iter = table.indexblock.iter();
    let mut num_entries = 0;
    while iter.advance() {
        num_entries += 1;
    }
    assert!(num_entries > 16);
    assert_eq!(num_restarts, num_entries);
}

fn first_data_block_type(src: &[u8]) -> u8 {
    let footer = read_footer(src, src.len()).unwrap();
    let opt = options::for_test();
    let ix_block = table_block::read_table_block(
        opt.cmp,
        &opt.compressor_list,
        true,
        src,
        &footer.index,
        src.len(),
    )
    .unwrap();
    let mut it = ix_block.iter();
    it.advance();
    let (_, val) = it.current().unwrap();
    let (data_handle, _) = BlockHandle::decode(&val).unwrap();
    src[ix(data_handle.offset() + data_handle.size())]
}

#[test]
fn test_incompressible_block_falls_back_to_nocompression() {
    let mut state: u32 = 0x1234_5678;
    let mut next_byte = move || {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (state >> 24) as u8
    };

    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for _ in 0..256 {
        let key: Vec<u8> = (0..12).map(|_| next_byte()).collect();
        let val: Vec<u8> = (0..64).map(|_| next_byte()).collect();
        entries.push((key, val));
    }
    entries.sort();
    entries.dedup_by(|a, b| a.0 == b.0);

    let mut d = Vec::new();
    let mut opt = options::for_test();
    opt.compressor = Some(compressor::SnappyCompressor::ID);
    opt.block_size = 1 << 20;
    {
        let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
        for (k, v) in &entries {
            b.add(k, v).unwrap();
        }
        b.finish().unwrap();
    }

    assert_eq!(
        first_data_block_type(&d),
        crate::util::compressor::NO_COMPRESSION,
        "incompressible block should be stored uncompressed"
    );

    let size = d.len();
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();
    for (k, v) in &entries {
        let got = next_entry(&table, k).unwrap();
        assert_eq!(got.map(|(_, val)| val), Some(v.clone()));
    }
}

#[test]
fn test_compressible_block_stays_compressed() {
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let val = vec![b'a'; 200];
    for i in 0..256u32 {
        entries.push((format!("key{i:08}").into_bytes(), val.clone()));
    }

    let mut d = Vec::new();
    let mut opt = options::for_test();
    opt.compressor = Some(compressor::SnappyCompressor::ID);
    opt.block_size = 1 << 20;
    {
        let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
        for (k, v) in &entries {
            b.add(k, v).unwrap();
        }
        b.finish().unwrap();
    }

    let ty = first_data_block_type(&d);
    assert_eq!(
        ty,
        compressor::SnappyCompressor::ID.get(),
        "compressible block should stay snappy-compressed"
    );
    assert_ne!(ty, crate::util::compressor::NO_COMPRESSION);

    let size = d.len();
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();
    for (k, v) in &entries {
        let got = next_entry(&table, k).unwrap();
        assert_eq!(got.map(|(_, val)| val), Some(v.clone()));
    }
}

#[test]
fn test_cpp_port_table_randomized_model() {
    use crate::rand::rngs::StdRng;
    use crate::rand::{Rng, SeedableRng};
    use crate::util::test_util::test_iterator_matches_model;
    use std::collections::BTreeMap;

    let mut rnd = StdRng::seed_from_u64(0x0007_ab1e_2b1e);

    for &block_size in &[32usize, 256] {
        for &num_entries in &[0usize, 1, 3, 10, 50, 200] {
            let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            for _ in 0..num_entries {
                let klen = 1 + (rnd.next_u32() % 8) as usize;
                let vlen = (rnd.next_u32() % 20) as usize;
                let key: Vec<u8> = (0..klen)
                    .map(|_| b'a' + (rnd.next_u32() % 4) as u8)
                    .collect();
                let val: Vec<u8> = (0..vlen).map(|_| rnd.next_u32().to_le_bytes()[0]).collect();
                model.insert(key, val);
            }

            let mut opt = options::for_test();
            opt.block_size = block_size;
            opt.compressor = None;

            let mut d = Vec::new();
            {
                let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
                for (k, v) in &model {
                    b.add(k, v).unwrap();
                }
                b.finish().unwrap();
            }
            let size = d.len();
            let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();

            test_iterator_matches_model(&model, || table.iter(), &mut rnd);
        }
    }
}

fn drive_open(
    src: &[u8],
    mut open: TableOpen,
    fail_read: Option<usize>,
) -> (
    Vec<crate::table::table_block::ReadRequest>,
    Result<TableMeta>,
) {
    let mut requests = Vec::new();
    loop {
        let request = open.request();
        let data = if fail_read == Some(requests.len()) {
            Err(Error::new(error::ErrorKind::Io, "injected"))
        } else {
            let start = usize::try_from(request.offset).unwrap();
            Ok(Bytes::copy_from_slice(&src[start..start + request.len]))
        };
        requests.push(request);
        match open.supply(data) {
            Ok(Opening::Pending(next)) => open = next,
            Ok(Opening::Done(meta)) => return (requests, Ok(meta)),
            Err(e) => return (requests, Err(e)),
        }
    }
}

fn filtered_options() -> Options {
    let mut opt = options::for_test();
    opt.filter_policy = Some(Arc::new(BloomPolicy::new(10)));
    opt
}

#[test]
fn test_table_open_reads_the_tail_once_when_every_block_lies_inside_it() {
    let (src, size) = build_table(&build_data());
    let open = TableOpen::start(filtered_options(), size).unwrap();
    let (requests, meta) = drive_open(&src, open, None);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].offset, 0);
    assert_eq!(requests[0].len, size);
    assert!(meta.unwrap().filters.is_some());
}

#[test]
fn test_table_open_falls_back_to_staged_reads_for_blocks_outside_the_tail() {
    let (src, size) = build_table(&build_data());
    let footer_len = crate::table::format::FULL_FOOTER_LENGTH;
    let open = TableOpen::start_with_tail(filtered_options().into(), size, footer_len).unwrap();
    let (requests, meta) = drive_open(&src, open, None);
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].offset, (size - footer_len) as u64);
    assert!(meta.unwrap().filters.is_some());
}

#[test]
fn test_table_open_with_a_partial_tail_reads_only_the_blocks_outside_it() {
    let (src, size) = build_table(&build_data());
    let footer_len = crate::table::format::FULL_FOOTER_LENGTH;
    let full = drive_open(
        &src,
        TableOpen::start_with_tail(filtered_options().into(), size, footer_len).unwrap(),
        None,
    )
    .0;
    let tail_len = size - usize::try_from(full[1].offset).unwrap();
    let open = TableOpen::start_with_tail(filtered_options().into(), size, tail_len).unwrap();
    let (requests, meta) = drive_open(&src, open, None);
    assert!(requests.len() < 4);
    assert!(meta.unwrap().filters.is_some());
}

#[test]
fn test_table_open_with_a_corrupt_footer_is_corruption() {
    let (mut src, size) = build_table(&build_data());
    let last = src.len() - 1;
    src[last] ^= 0xff;
    let open = TableOpen::start(filtered_options(), size).unwrap();
    let (_, result) = drive_open(&src, open, None);
    assert_eq!(
        result.err().map(|e| e.kind()),
        Some(error::ErrorKind::Corruption)
    );
}

#[test]
fn test_table_open_index_failure_is_fatal_but_filter_failure_is_not() {
    let (src, size) = build_table(&build_data());
    let footer_len = crate::table::format::FULL_FOOTER_LENGTH;
    let run = |fail_read: usize| {
        let open = TableOpen::start_with_tail(filtered_options().into(), size, footer_len).unwrap();
        drive_open(&src, open, Some(fail_read)).1
    };
    assert!(run(0).is_err());
    assert!(run(1).is_err());
    assert!(run(2).unwrap().filters.is_none());
    assert!(run(3).unwrap().filters.is_none());
}

#[test]
fn test_lookup_by_plan_and_decode_matches_get_with() {
    let data = build_data();
    let (src, size) = build_table(&data);
    let opt = options::for_test();
    let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src.clone()), size).unwrap();

    let keys = data.iter().map(|(k, _)| k.as_bytes().to_vec()).chain([
        b"zzz".to_vec(),
        b"".to_vec(),
        b"abd".to_vec(),
    ]);
    for key in keys {
        let expected = table
            .get_with(&key, |k, v| Some((k.to_vec(), v.to_vec())))
            .unwrap();

        let actual = match table.locate_block(&key, &mut Vec::new()).unwrap() {
            None => None,
            Some(handle) => {
                let request = table.plan_block(&handle).unwrap();
                let start = usize::try_from(request.offset).unwrap();
                let bytes = Bytes::copy_from_slice(&src[start..start + request.len]);
                let block = table.decode_block(request, bytes, true).unwrap();
                table
                    .get_in_block(&block, &key, &mut Vec::new(), |k, v| {
                        Some((k.to_vec(), v.to_vec()))
                    })
                    .unwrap()
            }
        };
        assert_eq!(actual, expected, "key {key:?}");
    }
}

fn settle(it: &mut TableIterator, mut poll: Poll) -> usize {
    let mut needs = 0;
    while let Err(need) = poll {
        needs += 1;
        let supplied = it.resolve(&need);
        poll = it.supply(supplied);
    }
    needs
}

type Entries = Vec<(Vec<u8>, Vec<u8>)>;

fn collect_entries(it: &mut TableIterator, backward: bool) -> (Entries, usize) {
    let mut out = Vec::new();
    let mut needs = 0;
    let poll = if backward {
        it.poll_seek_to_last()
    } else {
        it.poll_advance()
    };
    needs += settle(it, poll);
    while let Some(entry) = it.current() {
        out.push(entry);
        let poll = if backward {
            it.poll_prev()
        } else {
            it.poll_advance()
        };
        needs += settle(it, poll);
    }
    (out, needs)
}

#[test]
fn test_table_iterator_polling_matches_blocking() {
    let data = build_data();
    let (src, size) = build_table(&data);
    let new_table = || {
        Table::new_raw(
            FileNum::of(1),
            options::for_test(),
            wrap_buffer(src.clone()),
            size,
        )
        .unwrap()
    };

    let blocking = new_table();
    let mut expected = Vec::new();
    let mut it = blocking.iter();
    while it.advance() {
        expected.push(it.current().unwrap());
    }
    assert_ne!(expected, Entries::new());

    let polled = new_table();
    let (forward, needs) = collect_entries(&mut polled.iter(), false);
    assert_eq!(forward, expected);
    assert!(needs > 0);

    let (mut backward, _) = collect_entries(&mut new_table().iter(), true);
    backward.reverse();
    assert_eq!(backward, expected);

    for (key, _) in &expected {
        let mut a = blocking.iter();
        a.seek(key);
        let mut b = new_table().iter();
        let poll = b.poll_seek(key);
        settle(&mut b, poll);
        assert_eq!(a.current(), b.current(), "seek {key:?}");
    }
}
