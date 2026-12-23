#![allow(
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::assert_is_empty
)]

use super::*;
use crate::options;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::ErrorKind;
use crate::util::key_types::InternalKeyBuf;
use crate::util::poll_cursor::Need;
use crate::util::test_util::{CursorIter, test_iterator_properties};
use crate::util::types::FileNum;
use crate::versions::files::*;
use crate::versions::get::{GetOp, GetStep};
use crate::versions::level_cursor::LevelCursor;
use crate::versions::test_util::*;
use std::sync::Arc;

fn bytewise() -> InternalKeyComparator {
    InternalKeyComparator(KeyOrder::Bytewise)
}

fn ukey(bytes: &[u8]) -> UserKey<'_> {
    UserKey::from_bytes(bytes)
}

fn bound(bytes: &[u8]) -> Option<UserKey<'_>> {
    (!bytes.is_empty()).then(|| ukey(bytes))
}

fn nums(files: &[FileMetaHandle]) -> Vec<u64> {
    files.iter().map(|f| f.num.get()).collect()
}

fn hits(v: &Version, key: &[u8], seq: u64) -> Vec<(usize, u64)> {
    let probe = LookupKey::new(key, SequenceNumber::of(seq));
    v.overlapping_files(probe.internal_key())
        .iter()
        .map(|(level, f)| (level.as_usize(), f.num.get()))
        .collect()
}

fn read(store: &TableStore, v: &Version, key: &[u8], seq: u64) -> Option<Vec<u8>> {
    let probe = LookupKey::new(key, SequenceNumber::of(seq));
    store.get(v, probe.internal_key()).unwrap().0
}

fn user_keys(iter: &mut Driven) -> Vec<Vec<u8>> {
    CursorIter::wrap(iter)
        .map(|(k, _)| InternalKeyBuf::from_vec(k).into_user_key().into_vec())
        .collect()
}

fn sorted_run(spans: &[(&[u8], &[u8])]) -> Vec<FileMetaHandle> {
    spans
        .iter()
        .zip(1..)
        .map(|(&(low, high), num)| new_file(num, low, 100, high, 100))
        .collect()
}

fn inputs_between(v: &Version, level: usize, low: &[u8], high: &[u8]) -> Vec<u64> {
    let first = LookupKey::new(low, SequenceNumber::MAX);
    let last = LookupKey::new(high, SequenceNumber::of(0));
    let found = v.overlapping_inputs(
        Level::of(level),
        Some(first.internal_key()),
        Some(last.internal_key()),
    );
    nums(&found)
}

#[test]
fn level_iterators_yield_every_entry() {
    let (v, store) = make_version();
    for (level, entries) in [(1, 9), (2, 8), (3, 4), (4, 0)] {
        let mut iter = Driven::level(&v, &store, Level::of(level));
        assert_eq!(
            CursorIter::wrap(&mut iter).count(),
            entries,
            "level {level}"
        );
    }
}

#[test]
fn level_iterators_agree_in_both_directions_and_poll() {
    let (v, store) = make_version();
    for level in 1..4 {
        let mut iter = Driven::level(&v, &store, Level::of(level));
        let ascending: Vec<_> = CursorIter::wrap(&mut iter).collect();
        assert!(!ascending.is_empty());

        iter.seek_last();
        let mut descending = Vec::new();
        while let Some(entry) = iter.entry_to_vecs() {
            descending.push(entry);
            iter.step_back();
        }
        descending.reverse();
        assert_eq!(descending, ascending, "level {level}");
        assert!(iter.needs > 0);
    }
}

#[test]
fn level_iterator_stops_when_a_table_is_missing() {
    let (v, mut store) = make_version();
    store.remove(FileNum::of(4));
    let survivors: Vec<&[u8]> = vec![b"aaa", b"cab", b"cba"];

    let mut iter = Driven::level(&v, &store, Level::of(1));
    assert_eq!(user_keys(&mut iter), survivors);
    assert!(iter.failure().is_err());
    iter.seek_first();
    assert!(!iter.is_valid());
    assert!(iter.failure().is_err());

    let mut iter = Driven::level(&v, &store, Level::of(1));
    let target = LookupKey::new(b"dab", SequenceNumber::MAX);
    iter.seek_ge(target.internal_key().as_bytes());
    assert!(!iter.is_valid());
    assert!(iter.failure().is_err());

    let mut iter = Driven::level(&v, &store, Level::of(1));
    iter.seek_last();
    let mut walked = 0;
    while iter.is_valid() {
        walked += 1;
        iter.step_back();
    }
    assert_eq!(walked, survivors.len());
    assert!(iter.failure().is_err());
}

#[test]
fn level_iterator_reports_corruption() {
    let (v, mut store) = make_version();
    store.flip_bit(FileNum::of(4), 0);

    let mut iter = Driven::level(&v, &store, Level::of(1));
    assert_eq!(user_keys(&mut iter), vec![&b"aaa"[..], b"cab", b"cba"]);
    let err = iter.failure().unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[test]
fn level_iterator_satisfies_iterator_properties() {
    let (v, store) = make_version();
    test_iterator_properties(Driven::level(&v, &store, Level::of(3)));
}

#[test]
fn level_iterator_stays_exhausted_until_reset() {
    let (v, store) = make_version();
    let mut iter = Driven::level(&v, &store, Level::of(1));
    assert_eq!(CursorIter::wrap(&mut iter).count(), 9);
    assert!(!iter.is_valid());
    assert!(!iter.step_back());
    assert!(!iter.step_forward());
    assert!(!iter.is_valid());

    iter.seek_first();
    assert!(iter.is_valid());
    assert!(!iter.step_back());
    assert!(!iter.step_forward());
    assert!(!iter.is_valid());

    iter.rewind();
    assert_eq!(CursorIter::wrap(&mut iter).count(), 9);
}

#[test]
fn level_iterator_over_no_files_is_inert() {
    let (v, store) = make_version();
    let mut iter = Driven::over(LevelCursor::over_files(vec![], v.user_cmp.clone()), &store);
    assert!(!iter.step_forward());
    iter.seek_last();
    assert!(!iter.is_valid());
    let target = LookupKey::new(b"a", SequenceNumber::MAX);
    iter.seek_ge(target.internal_key().as_bytes());
    assert!(!iter.is_valid());
    assert!(iter.failure().is_ok());
}

#[test]
fn get_resolves_values_across_levels() {
    let (v, store) = make_version();
    let cases: [(&[u8], u64, Option<&[u8]>); 15] = [
        (b"aaa", 1, None),
        (b"aaa", 21, Some(b"val0")),
        (b"aaa", 100, Some(b"val1")),
        (b"aab", 0, None),
        (b"aab", 100, Some(b"val2")),
        (b"aac", 25, Some(b"val3")),
        (b"aac", 100, None),
        (b"aba", 25, Some(b"val4")),
        (b"aba", 100, Some(b"val3")),
        (b"daa", 100, Some(b"val1")),
        (b"dab", 1, None),
        (b"dac", 100, None),
        (b"gba", 100, Some(b"val3")),
        (b"gbb", 100, None),
        (b"gca", 100, None),
    ];
    for (key, seq, want) in cases {
        assert_eq!(read(&store, &v, key, seq).as_deref(), want, "{key:?}@{seq}");
    }
}

#[test]
fn get_op_asks_for_tables_then_blocks() {
    let (v, store) = make_version();
    let mut op = GetOp::start(
        LookupKey::new(b"aab", SequenceNumber::of(100)),
        FileNum::of(1),
    );
    let (mut tables, mut blocks) = (0, 0);
    let mut step = op.poll(&v);
    let found = loop {
        match step {
            GetStep::Done(value, _) => break value,
            GetStep::Need(need) => {
                match need {
                    Need::Table { .. } => tables += 1,
                    Need::Block { .. } => blocks += 1,
                }
                step = op.supply(store.resolve(&need), &v).unwrap();
            }
        }
    };
    assert_eq!(found.as_deref(), Some(&b"val2"[..]));
    assert!(tables >= 1 && blocks >= 1);
}

#[test]
fn get_rejects_unparseable_stored_key_but_reads_older_entry() {
    use crate::table::table_builder::TableBuilder;
    use integer_encoding::FixedInt;

    let opt = options::for_test();
    let mut bad_key = b"k".to_vec();
    bad_key.extend_from_slice(&((5u64 << 8) | 0x42).encode_fixed_vec());
    let old = LookupKey::new(b"k", SequenceNumber::of(3));
    let mut builder = TableBuilder::new(opt.internal_table_options(), Vec::new());
    builder.add(&bad_key, b"bad").unwrap();
    builder.add(old.internal_key().as_bytes(), b"old").unwrap();
    let (size, bytes) = builder.finish_with_dst().unwrap();

    let mut store = TableStore::new(opt.clone());
    store.add(FileNum::of(1), bytes);
    let mut v = Version::new(&opt.level_options());
    v.files[Level::of(1)] = vec![Arc::new(FileMetaData {
        size,
        smallest: InternalKeyBuf::from_vec(bad_key),
        largest: old.internal_key().to_owned(),
        ..file_meta(1, b"k", 5, b"k", 3)
    })];

    let newer = LookupKey::new(b"k", SequenceNumber::of(10));
    let err = store.get(&v, newer.internal_key()).err().unwrap();
    assert_eq!(err.kind(), ErrorKind::Corruption);
    assert_eq!(read(&store, &v, b"k", 4), Some(b"old".to_vec()));
}

#[test]
fn get_charges_the_first_consulted_file_only_when_it_missed() {
    let (mut v, mut store) = make_version();
    let probe = LookupKey::new(b"aay", SequenceNumber::of(100));
    let charged = |v: &Version, store: &TableStore| {
        let (value, stats) = store.get(v, probe.internal_key()).unwrap();
        assert!(value.is_none());
        let (file, level) = stats.file.expect("a seek must be charged");
        (file.num.get(), level.as_usize())
    };
    assert_eq!(charged(&v, &store), (2, 0));

    let deleted = write_table(&mut store, &[(b"aay", b"", ValueType::Deletion)], 1, 10);
    v.files[Level::of(2)].insert(0, deleted);
    let stale = write_table(&mut store, &[(b"aay", b"x", ValueType::Value)], 0, 11);
    v.files[Level::of(3)].insert(0, stale);
    assert_eq!(charged(&v, &store), (2, 0));

    let (v, store) = make_version();
    let probe = LookupKey::new(b"daa", SequenceNumber::of(100));
    let (value, stats) = store.get(&v, probe.internal_key()).unwrap();
    assert!(value.is_some());
    assert!(stats.file.is_none());
}

#[test]
fn next_overlapping_walks_level_zero_newest_first_then_deeper_levels() {
    let (v, _) = make_version();
    let cases: [(&[u8], &[(usize, u64)]); 3] = [
        (b"aay", &[(0, 2), (0, 1), (1, 3)]),
        (b"cb", &[(1, 3), (2, 6)]),
        (b"x", &[]),
    ];
    for (key, want) in cases {
        assert_eq!(hits(&v, key, 50), want, "{}", String::from_utf8_lossy(key));
    }
}

#[test]
fn sample_read_charges_only_when_several_files_overlap() {
    let (v, _) = make_version();
    let cases: [(&[u8], Option<(u64, usize)>); 5] = [
        (b"aac", Some((2, 0))),
        (b"cab", Some((3, 1))),
        (b"gaa", None),
        (b"daa", Some((4, 1))),
        (b"x", None),
    ];
    for (key, want) in cases {
        let probe = LookupKey::new(key, SequenceNumber::of(100));
        let got = v
            .sample_read(probe.internal_key())
            .map(|(f, level)| (f.num.get(), level.as_usize()));
        assert_eq!(got, want, "{}", String::from_utf8_lossy(key));
    }
}

#[test]
fn overlap_in_level_respects_range_ends() {
    let (v, _) = make_version();
    let cases: [(usize, &[u8], &[u8], bool); 6] = [
        (0, b"000", b"003", false),
        (0, b"aa0", b"abx", true),
        (1, b"012", b"013", false),
        (1, b"abc", b"def", true),
        (2, b"xxx", b"xyz", false),
        (2, b"gac", b"gaz", true),
    ];
    for (level, low, high, want) in cases {
        let got = v.overlap_in_level(Level::of(level), Some(ukey(low)), Some(ukey(high)));
        assert_eq!(got, want, "level {level} {low:?}..{high:?}");
    }
}

#[test]
fn overlap_in_level_with_open_ends() {
    let (v, _) = make_version();
    assert!(v.overlap_in_level(Level::of(3), None, None));
    assert!(!v.overlap_in_level(Level::of(4), None, None));
    assert!(v.overlap_in_level(Level::of(3), None, Some(ukey(b"haa"))));
    assert!(!v.overlap_in_level(Level::of(3), None, Some(ukey(b"h"))));
    assert!(v.overlap_in_level(Level::of(3), Some(ukey(b"iba")), None));
    assert!(!v.overlap_in_level(Level::of(3), Some(ukey(b"ibb")), None));
}

#[test]
fn memtable_output_level_goes_as_deep_as_possible() {
    let (v, _) = make_version();
    let cases: [(&[u8], &[u8], usize); 3] = [
        (b"000", b"abc", 0),
        (b"gab", b"hhh", 1),
        (b"000", b"111", 2),
    ];
    for (low, high, want) in cases {
        assert_eq!(
            v.pick_memtable_output_level(low, high, None).as_usize(),
            want
        );
    }
    assert_eq!(
        v.pick_memtable_output_level(b"000", b"111", Some(Level::of(1)))
            .as_usize(),
        0
    );
}

#[test]
fn memtable_output_level_stops_before_heavy_grandparent_overlap() {
    let opt = options::for_test();
    let heavy = Arc::new(FileMetaData {
        size: 3 << 20,
        ..file_meta(10, b"b", 1, b"y", 1)
    });
    let level_for = |max_file_size: usize| {
        let mut opt = opt.clone();
        opt.max_file_size = max_file_size;
        let mut v = Version::new(&opt.level_options());
        v.files[Level::of(2)] = vec![heavy.clone()];
        v.pick_memtable_output_level(b"c", b"d", None).as_usize()
    };
    assert_eq!(level_for(1 << 20), 1);
    assert_eq!(level_for(100 << 10), 0);
}

#[test]
fn empty_user_key_is_a_real_key_not_an_open_bound() {
    let (mut v, _) = make_version();
    v.files = PerLevel::default();
    v.files[Level::ZERO] = vec![new_file(10, b"m", 1, b"z", 1)];
    v.files[Level::of(1)] = vec![new_file(11, b"m", 1, b"z", 1)];
    let first = LookupKey::new(b"", SequenceNumber::MAX);
    let last = LookupKey::new(b"", SequenceNumber::of(0));

    for level in [Level::ZERO, Level::of(1)] {
        assert!(!v.overlap_in_level(level, Some(ukey(b"")), Some(ukey(b""))));
        let found =
            v.overlapping_inputs(level, Some(first.internal_key()), Some(last.internal_key()));
        assert!(found.is_empty());
    }
    assert_eq!(v.pick_memtable_output_level(b"", b"", None).as_usize(), 2);
}

#[test]
fn overlapping_inputs_selects_files_by_level() {
    let (v, _) = make_version();
    let cases: [(usize, &[u8], &[u8], &[u64]); 6] = [
        (0, b"aab", b"aae", &[1, 2]),
        (1, b"cab", b"cbx", &[3]),
        (1, b"cab", b"ebx", &[3, 4, 5]),
        (2, b"hhh", b"ijk", &[]),
        (1, b"hhh", b"ijk", &[]),
        (3, b"hba", b"iaa", &[8, 9]),
    ];
    for (level, low, high, want) in cases {
        assert_eq!(inputs_between(&v, level, low, high), want, "level {level}");
    }
}

#[test]
fn overlapping_inputs_at_level_zero_widens_the_range() {
    let (v, _) = make_version();
    assert_eq!(inputs_between(&v, 0, b"bb0", b"bbz"), [1, 2]);
    assert_eq!(inputs_between(&v, 0, b"abz", b"abz"), [1, 2]);
    assert_eq!(inputs_between(&v, 0, b"bbb", b"zzz"), Vec::<u64>::new());
    let open = v.overlapping_inputs(Level::ZERO, None, None);
    assert_eq!(nums(&open), [1, 2]);
}

#[test]
fn overlapping_inputs_with_open_ends_cover_the_level() {
    let (v, _) = make_version();
    let tail = LookupKey::new(b"fab", SequenceNumber::MAX);
    let head = LookupKey::new(b"daa", SequenceNumber::of(0));
    let upto = v.overlapping_inputs(Level::of(1), None, Some(head.internal_key()));
    assert_eq!(nums(&upto), [3, 4]);
    let from = v.overlapping_inputs(Level::of(1), Some(tail.internal_key()), None);
    assert_eq!(nums(&from), [5]);
    let all = v.overlapping_inputs(Level::of(1), None, None);
    assert_eq!(nums(&all), [3, 4, 5]);
}

#[test]
fn max_next_level_overlap_is_the_heaviest_file_pair() {
    let (v, _) = make_version();
    assert_eq!(v.max_next_level_overlapping_bytes(), 216);
}

#[test]
fn debug_string_lists_every_level() {
    let (v, _) = make_version();
    let lines = [
        "--- level 0 ---",
        " 1:230['aaa' @ 22 : 1 .. 'aba' @ 25 : 1]",
        " 2:249['aac' @ 26 : 1 .. 'bba' @ 30 : 1]",
        "--- level 1 ---",
        " 3:216['aaa' @ 19 : 1 .. 'cba' @ 21 : 1]",
        " 4:214['daa' @ 16 : 1 .. 'dba' @ 18 : 1]",
        " 5:215['eaa' @ 13 : 1 .. 'fab' @ 15 : 1]",
        "--- level 2 ---",
        " 6:216['cab' @ 10 : 1 .. 'fba' @ 12 : 1]",
        " 7:248['gaa' @ 5 : 1 .. 'gda' @ 9 : 1]",
        "--- level 3 ---",
        " 8:198['haa' @ 3 : 1 .. 'hba' @ 4 : 1]",
        " 9:198['iaa' @ 1 : 1 .. 'iba' @ 2 : 1]",
        "--- level 4 ---",
        "--- level 5 ---",
        "--- level 6 ---",
    ];
    assert_eq!(v.debug_string(), lines.map(|l| format!("{l}\n")).concat());
}

#[test]
fn file_bounds_classify_user_keys() {
    let file = new_file(1, &[1, 0, 0], 0, &[2, 0, 0], 1);
    let cmp = bytewise();
    assert!(!UserRange::new(None, None).excludes(&cmp, &file));

    let groups: [(&[&[u8]], bool, bool); 3] = [
        (&[&[0], &[1], &[1, 0], &[0, 9, 9, 9]], true, false),
        (
            &[
                &[1, 0, 0],
                &[1, 0, 1],
                &[1, 2, 3, 4],
                &[1, 9, 9],
                &[2, 0, 0],
            ],
            false,
            false,
        ),
        (&[&[2, 0, 1], &[9, 9, 9], &[9, 9, 9, 9]], false, true),
    ];
    for (keys, below, above) in groups {
        for key in keys {
            let only_up_to = UserRange::new(None, Some(ukey(key)));
            let only_from = UserRange::new(Some(ukey(key)), None);
            assert_eq!(only_up_to.excludes(&cmp, &file), below, "{key:?}");
            assert_eq!(only_from.excludes(&cmp, &file), above, "{key:?}");
            assert_eq!(file.spans_user_key(&cmp, ukey(key)), !below && !above);
        }
    }
}

#[test]
fn touches_any_handles_overlapping_files() {
    let cmp = bytewise();
    let files = vec![
        new_file(1, &[2, 0, 0], 0, &[3, 0, 0], 1),
        new_file(2, &[2, 5, 0], 0, &[4, 0, 0], 1),
        new_file(3, &[3, 5, 1], 0, &[5, 0, 0], 1),
    ];
    let cases: [(&[u8], &[u8], bool); 6] = [
        (&[2, 5, 0], &[3, 1, 0], true),
        (&[2, 5, 0], &[7, 0, 0], true),
        (&[0, 0], &[2, 0, 0], true),
        (&[0, 0], &[7, 0, 0], true),
        (&[0, 0], &[0, 5], false),
        (&[6, 0], &[7, 5], false),
    ];
    for (low, high, want) in cases {
        let range = UserRange::new(Some(ukey(low)), Some(ukey(high)));
        assert_eq!(range.touches_any(&cmp, &files), want, "{low:?}..{high:?}");
    }
}

#[test]
fn touches_sorted_handles_disjoint_files() {
    let cmp = bytewise();
    let files = vec![
        new_file(1, &[2, 0, 0], 0, &[3, 0, 0], 1),
        new_file(2, &[3, 0, 1], 0, &[4, 0, 0], 1),
        new_file(3, &[4, 0, 1], 0, &[5, 0, 0], 1),
    ];
    let cases: [(&[u8], &[u8], bool); 7] = [
        (&[2, 0, 1], &[2, 5, 0], true),
        (&[3, 0, 1], &[4, 9, 0], true),
        (&[2, 0, 1], &[6, 5, 0], true),
        (&[0, 0, 1], &[2, 5, 0], true),
        (&[0, 0, 1], &[6, 5, 0], true),
        (&[0, 0, 1], &[0, 1], false),
        (&[6, 0, 1], &[7, 0, 1], false),
    ];
    for (low, high, want) in cases {
        let range = UserRange::new(Some(ukey(low)), Some(ukey(high)));
        assert_eq!(
            range.touches_sorted(&cmp, &files),
            want,
            "{low:?}..{high:?}"
        );
    }
}

#[test]
fn find_file_locates_first_file_not_below_key() {
    let cmp = bytewise();
    let lookup = |files: &[FileMetaHandle], key: &[u8]| {
        let probe = LookupKey::new(key, SequenceNumber::of(100));
        find_file(&cmp, files, probe.internal_key())
    };

    assert_eq!(lookup(&[], b"foo"), None);

    let single = sorted_run(&[(b"p", b"q")]);
    let cases: [(&[u8], Option<usize>); 6] = [
        (b"a", Some(0)),
        (b"p", Some(0)),
        (b"p1", Some(0)),
        (b"q", Some(0)),
        (b"q1", None),
        (b"z", None),
    ];
    for (key, want) in cases {
        assert_eq!(lookup(&single, key), want, "{key:?}");
    }

    let four = sorted_run(&[
        (b"150", b"200"),
        (b"250", b"260"),
        (b"300", b"350"),
        (b"400", b"450"),
    ]);
    let cases: [(&[u8], Option<usize>); 11] = [
        (b"100", Some(0)),
        (b"200", Some(0)),
        (b"201", Some(1)),
        (b"260", Some(1)),
        (b"261", Some(2)),
        (b"299", Some(2)),
        (b"350", Some(2)),
        (b"351", Some(3)),
        (b"450", Some(3)),
        (b"451", None),
        (b"999", None),
    ];
    for (key, want) in cases {
        assert_eq!(lookup(&four, key), want, "{key:?}");
    }
}

#[test]
fn sorted_range_checks_on_empty_and_single_runs() {
    let cmp = bytewise();
    let check = |files: &[FileMetaHandle], low: &[u8], high: &[u8]| {
        UserRange::new(bound(low), bound(high)).touches_sorted(&cmp, files)
    };

    for (low, high) in [(&b"a"[..], &b"z"[..]), (b"", b"z"), (b"a", b""), (b"", b"")] {
        assert!(!check(&[], low, high));
    }

    let single = sorted_run(&[(b"p", b"q")]);
    let cases: [(&[u8], &[u8], bool); 18] = [
        (b"a", b"b", false),
        (b"z1", b"z2", false),
        (b"a", b"p", true),
        (b"a", b"q", true),
        (b"a", b"z", true),
        (b"p", b"p1", true),
        (b"p", b"q", true),
        (b"p", b"z", true),
        (b"p1", b"p2", true),
        (b"p1", b"z", true),
        (b"q", b"q", true),
        (b"q", b"q1", true),
        (b"", b"j", false),
        (b"r", b"", false),
        (b"", b"p", true),
        (b"", b"p1", true),
        (b"q", b"", true),
        (b"", b"", true),
    ];
    for (low, high, want) in cases {
        assert_eq!(check(&single, low, high), want, "{low:?}..{high:?}");
    }
}

#[test]
fn sorted_range_checks_across_several_files() {
    let cmp = bytewise();
    let files = sorted_run(&[
        (b"150", b"200"),
        (b"250", b"260"),
        (b"300", b"350"),
        (b"400", b"450"),
    ]);
    let cases: [(&[u8], &[u8], bool); 21] = [
        (b"100", b"149", false),
        (b"261", b"299", false),
        (b"351", b"399", false),
        (b"451", b"500", false),
        (b"", b"149", false),
        (b"451", b"", false),
        (b"100", b"150", true),
        (b"100", b"300", true),
        (b"100", b"500", true),
        (b"201", b"250", true),
        (b"375", b"400", true),
        (b"450", b"450", true),
        (b"450", b"500", true),
        (b"", b"", true),
        (b"", b"150", true),
        (b"", b"800", true),
        (b"100", b"", true),
        (b"200", b"", true),
        (b"449", b"", true),
        (b"450", b"", true),
        (b"210", b"240", false),
    ];
    for (low, high, want) in cases {
        let range = UserRange::new(bound(low), bound(high));
        assert_eq!(
            range.touches_sorted(&cmp, &files),
            want,
            "{low:?}..{high:?}"
        );
        assert_eq!(range.touches_any(&cmp, &files), want, "{low:?}..{high:?}");
    }
}

#[test]
fn single_key_file_ignores_sequence_numbers_for_overlap() {
    let cmp = bytewise();
    let files = vec![new_file(1, b"200", 5000, b"200", 3000)];
    let cases: [(&[u8], &[u8], bool); 5] = [
        (b"199", b"199", false),
        (b"201", b"300", false),
        (b"200", b"200", true),
        (b"190", b"200", true),
        (b"200", b"210", true),
    ];
    for (low, high, want) in cases {
        let range = UserRange::new(bound(low), bound(high));
        assert_eq!(
            range.touches_sorted(&cmp, &files),
            want,
            "{low:?}..{high:?}"
        );
    }
}

#[test]
fn touches_any_with_nested_files() {
    let cmp = bytewise();
    let files = sorted_run(&[(b"150", b"600"), (b"400", b"500")]);
    let cases: [(&[u8], &[u8], bool); 12] = [
        (b"100", b"149", false),
        (b"601", b"700", false),
        (b"100", b"150", true),
        (b"100", b"300", true),
        (b"100", b"500", true),
        (b"375", b"400", true),
        (b"450", b"450", true),
        (b"450", b"500", true),
        (b"450", b"700", true),
        (b"600", b"700", true),
        (b"510", b"590", true),
        (b"", b"", true),
    ];
    for (low, high, want) in cases {
        let range = UserRange::new(bound(low), bound(high));
        assert_eq!(range.touches_any(&cmp, &files), want, "{low:?}..{high:?}");
    }
}

#[test]
fn slice_sorted_returns_the_touched_run() {
    let cmp = bytewise();
    let files = sorted_run(&[(b"150", b"200"), (b"250", b"260"), (b"300", b"350")]);
    let cases: [(&[u8], &[u8], &[u64]); 8] = [
        (b"", b"", &[1, 2, 3]),
        (b"100", b"149", &[]),
        (b"200", b"250", &[1, 2]),
        (b"201", b"249", &[]),
        (b"255", b"", &[2, 3]),
        (b"", b"255", &[1, 2]),
        (b"351", b"", &[]),
        (b"260", b"300", &[2, 3]),
    ];
    for (low, high, want) in cases {
        let range = UserRange::new(bound(low), bound(high));
        assert_eq!(
            nums(range.slice_sorted(&cmp, &files)),
            want,
            "{low:?}..{high:?}"
        );
    }
}

#[test]
fn key_span_and_total_size_cover_all_files() {
    let cmp = bytewise();
    assert!(key_span(&cmp, &[]).is_none());
    assert_eq!(total_size(&[]), 0);

    let files = vec![
        new_file(1, b"m", 5, b"p", 5),
        new_file(2, b"c", 9, b"f", 9),
        new_file(3, b"n", 2, b"z", 2),
    ];
    let (low, high) = key_span(&cmp, &files).unwrap();
    assert_eq!(low.user_key().as_bytes(), b"c");
    assert_eq!(high.user_key().as_bytes(), b"z");
    assert_eq!(total_size(&files), 3 * 163_840);
    assert_eq!(files[0].smallest_user().as_bytes(), b"m");
    assert_eq!(files[0].largest_user().as_bytes(), b"p");
}
