use crate::options::Options;
use crate::util::cmp::{Comparator, InternalKeyCmp};
use crate::util::key_types::{
    InternalKey, LookupKey, UserKey, UserKeyBuf, ValueType, debug_internal_key,
};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::{
    FileMetaHandle, find_file, max_grandparent_overlap_bytes, some_file_overlaps_range,
    some_file_overlaps_range_disjoint, total_size,
};
use crate::versions::level::{Level, PerLevel};

use std::cmp::Ordering;
use std::fmt::Write as _;

/// Contains statistics about seeks occurred in a file.
pub struct GetStats {
    /// The file to charge a seek to, and its level.
    pub(crate) file: Option<(FileMetaHandle, Level)>,
}

/// Where a point lookup is in its walk over the files that may hold a key.
#[derive(Default)]
pub(crate) struct LookupCursor {
    l0_below: Option<FileNum>,
    l0_done: bool,
    level: usize,
}

pub struct Version {
    pub(crate) user_cmp: Comparator,
    icmp: InternalKeyCmp,
    max_file_size: usize,
    pub files: PerLevel<Vec<FileMetaHandle>>,
    /// The level most in need of a size compaction, and its score: it needs one if the score is
    /// at least 1.
    pub size_compaction: Option<(Level, f64)>,
}

/// A user-key range whose `None` bounds are unbounded.
type UserRange = (Option<UserKeyBuf>, Option<UserKeyBuf>);

/// An `overlapping_inputs` search result: either a widened range to search again, or the
/// overlapping files.
struct DoSearchResult(Option<UserRange>, Vec<FileMetaHandle>);

impl Version {
    pub fn new(opt: &Options) -> Version {
        Version {
            user_cmp: opt.cmp.clone(),
            icmp: InternalKeyCmp(opt.cmp.clone()),
            max_file_size: opt.max_file_size,
            files: PerLevel::default(),
            size_compaction: None,
        }
    }

    pub fn num_level_bytes(&self, l: Level) -> usize {
        total_size(self.files[l].iter())
    }

    pub fn num_level_files(&self, l: Level) -> usize {
        self.files[l].len()
    }

    fn overlaps_user_key(&self, f: &FileMetaHandle, ukey: UserKey<'_>) -> bool {
        self.icmp
            .user_compare(ukey, f.smallest.as_key().user_key())
            .is_ge()
            && self
                .icmp
                .user_compare(ukey, f.largest.as_key().user_key())
                .is_le()
    }

    /// Returns the next file that may hold `key` after the one `cursor` last returned, shallowest
    /// level first and newest first within level 0.
    pub(crate) fn next_overlapping(
        &self,
        key: InternalKey<'_>,
        cursor: &mut LookupCursor,
    ) -> Option<(Level, &FileMetaHandle)> {
        let ukey = key.user_key();
        if !cursor.l0_done {
            let next = self.files[Level::ZERO]
                .iter()
                .filter(|f| cursor.l0_below.is_none_or(|below| f.num < below))
                .filter(|f| self.overlaps_user_key(f, ukey))
                .max_by_key(|f| f.num);
            if let Some(f) = next {
                cursor.l0_below = Some(f.num);
                return Some((Level::ZERO, f));
            }
            cursor.l0_done = true;
            cursor.level = 1;
        }
        while let Some(level) = Level::new(cursor.level) {
            cursor.level += 1;
            let files = &self.files[level];
            if let Some(ix) = find_file(&self.icmp, files, key)
                && self
                    .icmp
                    .user_compare(ukey, files[ix].smallest.as_key().user_key())
                    .is_ge()
            {
                return Some((level, &files[ix]));
            }
        }
        None
    }

    #[cfg(test)]
    fn overlapping_files(&self, key: InternalKey<'_>) -> Vec<(Level, FileMetaHandle)> {
        let mut cursor = LookupCursor::default();
        let mut found = Vec::new();
        while let Some((level, f)) = self.next_overlapping(key, &mut cursor) {
            found.push((level, f.clone()));
        }
        found
    }

    /// Lists every level and its files, one per line, as
    /// ` <number>:<size>[<smallest> .. <largest>]` (LevelDB's `Version::DebugString`).
    pub fn debug_string(&self) -> String {
        let mut acc = String::new();
        for (level, files) in self.files.iter_levels() {
            // Writing to a `String` cannot fail.
            writeln!(acc, "--- level {level} ---").unwrap();
            for f in files {
                writeln!(
                    acc,
                    " {}:{}[{} .. {}]",
                    f.num,
                    f.size,
                    debug_internal_key(f.smallest.as_key()),
                    debug_internal_key(f.largest.as_key())
                )
                .unwrap();
            }
        }
        acc
    }

    pub fn pick_memtable_output_level<'k>(
        &self,
        min: impl Into<UserKey<'k>>,
        max: impl Into<UserKey<'k>>,
    ) -> Level {
        const MAX_MEM_COMPACT_LEVEL: Level = Level::new(2).unwrap();

        let (min, max) = (min.into(), max.into());
        let mut level = Level::ZERO;
        if !self.overlap_in_level(level, Some(min), Some(max)) {
            // Go to next level as long as there is no overlap in that level and a limited overlap
            // in the next-higher level.
            let start = LookupKey::new(min, SequenceNumber::MAX);
            let limit = LookupKey::new_full(max, SequenceNumber::ZERO, ValueType::TypeDeletion);

            while level < MAX_MEM_COMPACT_LEVEL {
                let Some(next) = level.next() else {
                    break;
                };
                if self.overlap_in_level(next, Some(min), Some(max)) {
                    break;
                }
                if let Some(grandparent) = next.next() {
                    let overlaps = self.overlapping_inputs(
                        grandparent,
                        Some(start.internal_key()),
                        Some(limit.internal_key()),
                    );
                    let size = total_size(overlaps.iter());
                    if size > max_grandparent_overlap_bytes(self.max_file_size) {
                        break;
                    }
                }
                level = next;
            }
        }
        level
    }

    /// Returns the first file overlapping `key` and its level if more than one file overlaps it:
    /// the file a read sample charges a seek to.
    pub fn sample_read(&self, key: InternalKey<'_>) -> Option<(FileMetaHandle, Level)> {
        let ukey = key.user_key();
        let mut contained_in = 0;
        let mut first_file: Option<(&FileMetaHandle, Level)> = None;
        for f in &self.files[Level::ZERO] {
            if self.overlaps_user_key(f, ukey) {
                contained_in += 1;
                if first_file.is_none_or(|(newest, _)| f.num > newest.num) {
                    first_file = Some((f, Level::ZERO));
                }
            }
        }
        for level in Level::all().skip(1) {
            let files = &self.files[level];
            if let Some(ix) = find_file(&self.icmp, files, key)
                && self
                    .icmp
                    .user_compare(ukey, files[ix].smallest.as_key().user_key())
                    .is_ge()
            {
                contained_in += 1;
                first_file.get_or_insert((&files[ix], level));
            }
        }

        if contained_in > 1 {
            first_file.map(|(f, level)| (f.clone(), level))
        } else {
            None
        }
    }

    /// Returns how many bytes of tables are overlapped in l+1 by
    /// tables in l, for the maximum case.
    #[cfg(test)]
    fn max_next_level_overlapping_bytes(&self) -> usize {
        let mut max = 0;
        for lvl in Level::all().skip(1) {
            let Some(next) = lvl.next() else {
                break;
            };
            for f in &self.files[lvl] {
                let ols = self.overlapping_inputs(
                    next,
                    Some(f.smallest.as_key()),
                    Some(f.largest.as_key()),
                );
                let sum = total_size(ols.iter());
                if sum > max {
                    max = sum;
                }
            }
        }
        max
    }

    /// Returns true if the specified level's files overlap the range [smallest;
    /// largest]. A `None` bound leaves that end of the range unbounded.
    pub fn overlap_in_level<'a>(
        &self,
        level: Level,
        smallest: Option<UserKey<'a>>,
        largest: Option<UserKey<'a>>,
    ) -> bool {
        // Level-0 files may overlap each other and are not sorted by key, so EVERY file must be
        // checked; the binary-search variant is only valid for the disjoint, sorted levels > 0.
        // NOTE: swapping these two would let a fresh memtable flush be placed below an L0 file
        // holding an older version of the same key, making the stale version win reads after
        // compaction.
        if level == Level::ZERO {
            some_file_overlaps_range(
                &InternalKeyCmp(self.user_cmp.clone()),
                &self.files[level],
                smallest,
                largest,
            )
        } else {
            some_file_overlaps_range_disjoint(
                &InternalKeyCmp(self.user_cmp.clone()),
                &self.files[level],
                smallest,
                largest,
            )
        }
    }

    /// Returns all files that may contain keys between `begin` and `end`. A `None` bound leaves
    /// that end of the range unbounded.
    pub fn overlapping_inputs(
        &self,
        level: Level,
        begin: Option<InternalKey<'_>>,
        end: Option<InternalKey<'_>>,
    ) -> Vec<FileMetaHandle> {
        // the actual search happens in this inner function. This is done to enhance the control
        // flow. It takes the smallest and largest user keys and returns a new pair of user keys if
        // the search range should be expanded, or a list of overlapping files.
        fn do_search(
            myself: &Version,
            level: Level,
            ubegin: Option<UserKeyBuf>,
            uend: Option<UserKeyBuf>,
        ) -> DoSearchResult {
            let mut inputs = vec![];
            for f in &myself.files[level] {
                let (fsmallest, flargest) = (
                    f.smallest.as_key().user_key(),
                    f.largest.as_key().user_key(),
                );
                // Skip files that are not overlapping.
                let block_before_current = ubegin.as_ref().is_some_and(|b| {
                    myself
                        .user_cmp
                        .cmp(flargest.as_bytes(), b.as_key().as_bytes())
                        == Ordering::Less
                });
                let block_after_current = uend.as_ref().is_some_and(|e| {
                    myself
                        .user_cmp
                        .cmp(fsmallest.as_bytes(), e.as_key().as_bytes())
                        == Ordering::Greater
                });
                if block_before_current || block_after_current {
                    continue;
                }
                inputs.push(f.clone());
                // In level 0, files may overlap each other. Check if the new file begins before
                // ubegin or ends after uend, and expand the range, if so. Then, restart the search.
                if level == Level::ZERO {
                    if ubegin.as_ref().is_some_and(|b| {
                        myself
                            .user_cmp
                            .cmp(fsmallest.as_bytes(), b.as_key().as_bytes())
                            == Ordering::Less
                    }) {
                        return DoSearchResult(Some((Some(fsmallest.to_owned()), uend)), inputs);
                    } else if uend.as_ref().is_some_and(|e| {
                        myself
                            .user_cmp
                            .cmp(flargest.as_bytes(), e.as_key().as_bytes())
                            == Ordering::Greater
                    }) {
                        return DoSearchResult(Some((ubegin, Some(flargest.to_owned()))), inputs);
                    }
                }
            }
            DoSearchResult(None, inputs)
        }

        let (mut ubegin, mut uend) = (
            begin.map(|k| k.user_key().to_owned()),
            end.map(|k| k.user_key().to_owned()),
        );

        loop {
            match do_search(self, level, ubegin, uend) {
                DoSearchResult(Some((newubegin, newuend)), _) => {
                    ubegin = newubegin;
                    uend = newuend;
                }
                DoSearchResult(None, result) => return result,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::sansio::Need;
    use crate::util::iterator::LdbIterator;
    use crate::versions::files::*;
    use crate::versions::get::{GetOp, GetStep};
    use crate::versions::level_iter::new_level_iter;
    use crate::versions::test_util::*;
    use std::sync::Arc;

    use crate::options;
    use crate::util::error::ErrorKind;
    use crate::util::key_types::InternalKeyBuf;
    use crate::util::test_util::{LdbIteratorIter, test_iterator_properties};
    use crate::util::types::FileNum;

    #[test]
    fn test_version_concat_iter() {
        let (v, store) = make_version();

        let expected_entries = [0, 9, 8, 4];
        (1..4).for_each(|l| {
            let mut iter = Driven::level(&v, &store, Level::of(l));
            let iter = LdbIteratorIter::wrap(&mut iter);
            assert_eq!(iter.count(), expected_entries[l]);
        });
    }

    #[test]
    fn test_version_concat_iter_polls_for_cold_tables() {
        let (v, store) = make_version();
        for level in 1..4 {
            let mut iter = Driven::level(&v, &store, Level::of(level));
            let forward: Vec<_> = LdbIteratorIter::wrap(&mut iter).collect();
            assert_ne!(forward.len(), 0);

            let mut backward = Vec::new();
            iter.seek_to_last();
            while let Some(entry) = iter.current() {
                backward.push(entry);
                iter.prev();
            }
            backward.reverse();
            assert_eq!(backward, forward, "level {level}");
            assert!(iter.needs > 0);
        }
    }

    fn user_keys(iter: &mut Driven) -> Vec<Vec<u8>> {
        LdbIteratorIter::wrap(iter)
            .map(|(k, _)| InternalKeyBuf::from_vec(k).into_user_key().into_vec())
            .collect()
    }

    #[test]
    fn test_version_concat_iter_stops_at_missing_table() {
        let (v, mut store) = make_version();
        store.remove(FileNum::of(4));

        let mut iter = Driven::level(&v, &store, Level::of(1));
        assert_eq!(user_keys(&mut iter), vec![b"aaa", b"cab", b"cba"]);
        assert!(iter.status().is_err());
        iter.seek_to_first();
        assert!(!iter.valid());
        assert!(iter.status().is_err());

        let mut iter = Driven::level(&v, &store, Level::of(1));
        iter.seek(
            LookupKey::new(b"dab", SequenceNumber::MAX)
                .internal_key()
                .as_bytes(),
        );
        assert!(!iter.valid());
        assert!(iter.status().is_err());

        let mut iter = Driven::level(&v, &store, Level::of(1));
        iter.seek_to_last();
        let mut keys = 0;
        while iter.valid() {
            keys += 1;
            iter.prev();
        }
        assert_eq!(keys, 3);
        assert!(iter.status().is_err());
    }

    #[test]
    fn test_version_concat_iter_stops_at_corrupt_block() {
        let (v, mut store) = make_version();
        store.flip_bit(FileNum::of(4), 0);

        let mut iter = Driven::level(&v, &store, Level::of(1));
        assert_eq!(user_keys(&mut iter), vec![b"aaa", b"cab", b"cba"]);
        let e = iter.status().unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Corruption, "{e}");
    }

    #[test]
    fn test_version_concat_iter_properties() {
        let (v, store) = make_version();
        test_iterator_properties(Driven::level(&v, &store, Level::of(3)));
    }

    #[test]
    fn test_version_concat_iter_is_fused() {
        let (v, store) = make_version();
        let mut iter = Driven::level(&v, &store, Level::of(1));
        assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 9);
        assert!(!iter.valid());
        assert!(!iter.prev());
        assert!(!iter.advance());
        assert!(!iter.valid());

        iter.seek_to_first();
        assert!(iter.valid());
        assert!(!iter.prev());
        assert!(!iter.advance());
        assert!(!iter.valid());
        iter.reset();
        assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 9);
    }

    #[test]
    fn test_version_concat_iter_without_files() {
        let (v, store) = make_version();
        let iter = new_level_iter(vec![], v.user_cmp.clone());
        let mut iter = Driven::new(iter, &store);
        assert!(!iter.advance());
        iter.seek_to_last();
        assert!(!iter.valid());
        iter.seek(
            LookupKey::new(b"a", SequenceNumber::MAX)
                .internal_key()
                .as_bytes(),
        );
        assert!(!iter.valid());
        assert!(iter.status().is_ok());
    }

    #[test]
    fn test_version_max_next_level_overlapping() {
        let v = make_version().0;
        assert_eq!(218, v.max_next_level_overlapping_bytes());
    }

    #[test]
    fn test_version_debug_string() {
        let v = make_version().0;
        let expected = "\
--- level 0 ---
 1:232['aaa' @ 22 : 1 .. 'aba' @ 25 : 1]
 2:251['aac' @ 26 : 1 .. 'bba' @ 30 : 1]
--- level 1 ---
 3:218['aaa' @ 19 : 1 .. 'cba' @ 21 : 1]
 4:216['daa' @ 16 : 1 .. 'dba' @ 18 : 1]
 5:217['eaa' @ 13 : 1 .. 'fab' @ 15 : 1]
--- level 2 ---
 6:218['cab' @ 10 : 1 .. 'fba' @ 12 : 1]
 7:250['gaa' @ 5 : 1 .. 'gda' @ 9 : 1]
--- level 3 ---
 8:200['haa' @ 3 : 1 .. 'hba' @ 4 : 1]
 9:200['iaa' @ 1 : 1 .. 'iba' @ 2 : 1]
--- level 4 ---
--- level 5 ---
--- level 6 ---
";
        assert_eq!(expected, v.debug_string());
    }

    #[test]
    fn test_version_get_simple() {
        /// A user key, the sequence number to read it at, and the expected result.
        type Case<'a> = (&'a [u8], u64, Option<&'a [u8]>);

        let (v, store) = make_version();
        let cases: &[Case] = &[
            (b"aaa", 1, None),
            (b"aaa", 100, Some(b"val1")),
            (b"aaa", 21, Some(b"val0")),
            (b"aab", 0, None),
            (b"aab", 100, Some(b"val2")),
            (b"aac", 100, None),
            (b"aac", 25, Some(b"val3")),
            (b"aba", 100, Some(b"val3")),
            (b"aba", 25, Some(b"val4")),
            (b"daa", 100, Some(b"val1")),
            (b"dab", 1, None),
            (b"dac", 100, None),
            (b"gba", 100, Some(b"val3")),
            (b"gca", 100, None),
            (b"gbb", 100, None),
        ];

        for &(key, seq, expected) in cases {
            let lookup = LookupKey::new(key, SequenceNumber::of(seq));
            let (value, _) = store.get(&v, lookup.internal_key()).unwrap();
            assert_eq!(value.as_deref(), expected, "{key:?} at {seq}");
        }
    }

    #[test]
    fn test_version_get_op_polls_for_tables_and_blocks() {
        let (v, store) = make_version();
        let lookup = LookupKey::new(b"aab", SequenceNumber::of(100));
        let mut op = GetOp::start(lookup.clone());
        let mut tables = 0;
        let mut blocks = 0;
        let mut step = op.poll(&v);
        let value = loop {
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
        assert_eq!(value, Some(b"val2".to_vec()));
        assert!(tables > 0);
        assert!(blocks > 0);
    }

    /// A table entry whose key does not parse is corruption, as in LevelDB: it used to read as a
    /// deletion, which hid the older versions of its key.
    #[test]
    fn test_version_get_unparseable_key_is_corruption() {
        use crate::table::table_builder::TableBuilder;
        use integer_encoding::FixedInt;

        let opt = options::for_test();
        let mut corrupt = b"k".to_vec();
        corrupt.extend_from_slice(&((5u64 << 8) | 0x42).encode_fixed_vec());
        let older = LookupKey::new(b"k", SequenceNumber::of(3));
        let mut tbl = TableBuilder::new(opt.clone(), Vec::new());
        tbl.add(&corrupt, b"bad").unwrap();
        tbl.add(older.internal_key().as_bytes(), b"old").unwrap();
        let (size, bytes) = tbl.finish_with_dst().unwrap();

        let mut store = TableStore::new(opt.clone());
        store.add(FileNum::of(1), bytes);
        let mut v = Version::new(&opt);
        v.files[Level::of(1)] = vec![Arc::new(FileMetaData {
            size,
            smallest: InternalKeyBuf::from_vec(corrupt),
            largest: older.internal_key().to_owned(),
            ..file_meta(1, b"k", 5, b"k", 3)
        })];

        let lookup = LookupKey::new(b"k", SequenceNumber::of(10));
        let e = store.get(&v, lookup.internal_key()).err().unwrap();
        assert_eq!(e.kind(), ErrorKind::Corruption);
        let lookup = LookupKey::new(b"k", SequenceNumber::of(4));
        assert_eq!(
            store.get(&v, lookup.internal_key()).unwrap().0,
            Some(b"old".to_vec())
        );
    }

    #[test]
    fn test_version_get_charges_seek_on_miss_and_tombstone() {
        let (mut v, mut store) = make_version();
        let key = LookupKey::new(b"aay", SequenceNumber::of(100));
        let assert_charges_file_2 = |v: &Version, store: &TableStore| {
            let (value, stats) = store.get(v, key.internal_key()).unwrap();
            assert!(value.is_none());
            let (file, level) = stats.file.expect("seek must be charged");
            assert_eq!(2, file.num.get());
            assert_eq!(0, level.as_usize());
        };
        assert_charges_file_2(&v, &store);

        let tombstone = write_table(&mut store, &[(b"aay", b"", ValueType::TypeDeletion)], 1, 10);
        v.files[Level::of(2)].insert(0, tombstone);
        let shadowed = write_table(
            &mut store,
            &[(b"aay", b"stale", ValueType::TypeValue)],
            0,
            11,
        );
        v.files[Level::of(3)].insert(0, shadowed);
        assert_charges_file_2(&v, &store);
    }

    #[test]
    fn test_version_get_overlapping_basic() {
        let v = make_version().0;

        // Overlapped by tables 1 and 2.
        let ol = v.overlapping_files(LookupKey::new(b"aay", SequenceNumber::of(50)).internal_key());
        // Check that sorting order is newest-first in L0.
        assert_eq!((Level::ZERO, 2), (ol[0].0, ol[0].1.num.get()));
        // Check that table from L1 matches.
        assert!(
            ol.iter()
                .any(|(l, f)| *l == Level::of(1) && f.num.get() == 3)
        );

        let ol = v.overlapping_files(LookupKey::new(b"cb", SequenceNumber::of(50)).internal_key());
        assert!(
            ol.iter()
                .any(|(l, f)| *l == Level::of(1) && f.num.get() == 3)
        );
        assert!(
            ol.iter()
                .any(|(l, f)| *l == Level::of(2) && f.num.get() == 6)
        );

        let ol = v.overlapping_files(LookupKey::new(b"x", SequenceNumber::of(50)).internal_key());
        assert!(ol.is_empty());
    }

    #[test]
    fn test_version_overlap_in_level() {
        let v = make_version().0;

        for &(level, (k1, k2), want) in &[
            (0, ("000".as_bytes(), "003".as_bytes()), false),
            (0, ("aa0".as_bytes(), "abx".as_bytes()), true),
            (1, ("012".as_bytes(), "013".as_bytes()), false),
            (1, ("abc".as_bytes(), "def".as_bytes()), true),
            (2, ("xxx".as_bytes(), "xyz".as_bytes()), false),
            (2, ("gac".as_bytes(), "gaz".as_bytes()), true),
        ] {
            if want {
                assert!(v.overlap_in_level(
                    Level::of(level),
                    Some(UserKey::from_bytes(k1)),
                    Some(UserKey::from_bytes(k2))
                ));
            } else {
                assert!(!v.overlap_in_level(
                    Level::of(level),
                    Some(UserKey::from_bytes(k1)),
                    Some(UserKey::from_bytes(k2))
                ));
            }
        }
    }

    #[test]
    fn test_version_pick_memtable_output_level() {
        let v = make_version().0;

        for c in &[
            ("000".as_bytes(), "abc".as_bytes(), 0),
            ("gab".as_bytes(), "hhh".as_bytes(), 1),
            ("000".as_bytes(), "111".as_bytes(), 2),
        ] {
            assert_eq!(c.2, v.pick_memtable_output_level(c.0, c.1).as_usize());
        }
    }

    #[test]
    fn test_version_pick_memtable_output_level_honours_max_file_size() {
        let (_, store) = make_version();
        let mut opt = store.opt.clone();
        // A 3 MiB L2 file overlapping the memtable's range; L0 and L1 are empty.
        let grandparent = Arc::new(FileMetaData {
            size: 3 << 20,
            ..file_meta(10, b"b", 1, b"y", 1)
        });
        let mut pick = |max_file_size| {
            opt.max_file_size = max_file_size;
            let mut v = Version::new(&opt);
            v.files[Level::of(2)] = vec![grandparent.clone()];
            v.pick_memtable_output_level(b"c", b"d").as_usize()
        };

        // Grandparent overlap is limited to 10 * max_file_size.
        assert_eq!(1, pick(1 << 20));
        assert_eq!(0, pick(100 << 10));
    }

    #[test]
    fn test_version_empty_user_key_is_not_unbounded() {
        let (mut v, _) = make_version();
        v.files = PerLevel::default();
        v.files[Level::ZERO] = vec![new_file(10, b"m", 1, b"z", 1)];
        v.files[Level::of(1)] = vec![new_file(11, b"m", 1, b"z", 1)];
        let begin = LookupKey::new(b"", SequenceNumber::MAX);
        let end = LookupKey::new(b"", SequenceNumber::of(0));

        // "" is an ordinary user key that sorts before "m".
        for level in [Level::ZERO, Level::of(1)] {
            assert!(!v.overlap_in_level(
                level,
                Some(UserKey::from_bytes(b"".as_ref())),
                Some(UserKey::from_bytes(b"".as_ref()))
            ));
            let inputs =
                v.overlapping_inputs(level, Some(begin.internal_key()), Some(end.internal_key()));
            assert!(inputs.is_empty());
        }
        assert_eq!(2, v.pick_memtable_output_level(b"", b"").as_usize());
    }

    #[test]
    fn test_version_overlapping_inputs() {
        let v = make_version().0;

        time_test!("overlapping-inputs");
        {
            // Range is expanded in overlapping level-0 files.
            let from = LookupKey::new("aab".as_bytes(), SequenceNumber::MAX);
            let to = LookupKey::new("aae".as_bytes(), SequenceNumber::of(0));
            let r = v.overlapping_inputs(
                Level::ZERO,
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            assert_eq!(r.len(), 2);
            assert_eq!(r[0].num.get(), 1);
            assert_eq!(r[1].num.get(), 2);
        }
        {
            let from = LookupKey::new("cab".as_bytes(), SequenceNumber::MAX);
            let to = LookupKey::new("cbx".as_bytes(), SequenceNumber::of(0));
            // expect one file.
            let r = v.overlapping_inputs(
                Level::of(1),
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            assert_eq!(r.len(), 1);
            assert_eq!(r[0].num.get(), 3);
        }
        {
            let from = LookupKey::new("cab".as_bytes(), SequenceNumber::MAX);
            let to = LookupKey::new("ebx".as_bytes(), SequenceNumber::of(0));
            let r = v.overlapping_inputs(
                Level::of(1),
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            // Assert that correct number of files and correct files were returned.
            assert_eq!(r.len(), 3);
            assert_eq!(r[0].num.get(), 3);
            assert_eq!(r[1].num.get(), 4);
            assert_eq!(r[2].num.get(), 5);
        }
        {
            let from = LookupKey::new("hhh".as_bytes(), SequenceNumber::MAX);
            let to = LookupKey::new("ijk".as_bytes(), SequenceNumber::of(0));
            let r = v.overlapping_inputs(
                Level::of(2),
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            assert_eq!(r.len(), 0);
            let r = v.overlapping_inputs(
                Level::of(1),
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            assert_eq!(r.len(), 0);
        }
    }

    #[test]
    fn test_version_get_first_file_hit_no_charge() {
        // When the value is found in the very first file searched (only one file actually read
        // for the result), no seek is charged -- stats.file is None.
        let (v, store) = make_version();
        // "daa"@100 is found immediately in the first (newest) overlapping file, L1 file 4.
        let key = LookupKey::new(b"daa", SequenceNumber::of(100));
        let (value, stats) = store
            .get(&v, key.internal_key())
            .expect("get should not error");
        assert!(value.is_some(), "daa should be found");
        assert!(
            stats.file.is_none(),
            "no seek charge when the value is found in the first file read"
        );
    }

    #[test]
    fn test_version_key_ordering() {
        time_test!();
        let fmh = new_file(1, &[1, 0, 0], 0, &[2, 0, 0], 1);
        let cmp = InternalKeyCmp(Comparator::Bytewise);

        // Keys before file.
        for k in &[&[0][..], &[1], &[1, 0], &[0, 9, 9, 9]] {
            assert!(key_is_before_file(&cmp, Some(UserKey::from_bytes(k)), &fmh));
            assert!(!key_is_after_file(&cmp, Some(UserKey::from_bytes(k)), &fmh));
        }
        // Keys in file.
        for k in &[
            &[1, 0, 0][..],
            &[1, 0, 1],
            &[1, 2, 3, 4],
            &[1, 9, 9],
            &[2, 0, 0],
        ] {
            assert!(!key_is_before_file(
                &cmp,
                Some(UserKey::from_bytes(k)),
                &fmh
            ));
            assert!(!key_is_after_file(&cmp, Some(UserKey::from_bytes(k)), &fmh));
        }
        // Keys after file.
        for k in &[&[2, 0, 1][..], &[9, 9, 9], &[9, 9, 9, 9]] {
            assert!(!key_is_before_file(
                &cmp,
                Some(UserKey::from_bytes(k)),
                &fmh
            ));
            assert!(key_is_after_file(&cmp, Some(UserKey::from_bytes(k)), &fmh));
        }
    }

    #[test]
    fn test_version_file_overlaps() {
        time_test!();

        let files_disjoint = [
            new_file(1, &[2, 0, 0], 0, &[3, 0, 0], 1),
            new_file(2, &[3, 0, 1], 0, &[4, 0, 0], 1),
            new_file(3, &[4, 0, 1], 0, &[5, 0, 0], 1),
        ];
        let files_joint = [
            new_file(1, &[2, 0, 0], 0, &[3, 0, 0], 1),
            new_file(2, &[2, 5, 0], 0, &[4, 0, 0], 1),
            new_file(3, &[3, 5, 1], 0, &[5, 0, 0], 1),
        ];
        let cmp = InternalKeyCmp(Comparator::Bytewise);

        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[2, 5, 0])),
            Some(UserKey::from_bytes(&[3, 1, 0]))
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[2, 5, 0])),
            Some(UserKey::from_bytes(&[7, 0, 0]))
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[0, 0])),
            Some(UserKey::from_bytes(&[2, 0, 0]))
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[0, 0])),
            Some(UserKey::from_bytes(&[7, 0, 0]))
        ));
        assert!(!some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[0, 0])),
            Some(UserKey::from_bytes(&[0, 5]))
        ));
        assert!(!some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[6, 0])),
            Some(UserKey::from_bytes(&[7, 5]))
        ));

        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[2, 0, 1])),
            Some(UserKey::from_bytes(&[2, 5, 0]))
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[3, 0, 1])),
            Some(UserKey::from_bytes(&[4, 9, 0]))
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[2, 0, 1])),
            Some(UserKey::from_bytes(&[6, 5, 0]))
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[0, 0, 1])),
            Some(UserKey::from_bytes(&[2, 5, 0]))
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[0, 0, 1])),
            Some(UserKey::from_bytes(&[6, 5, 0]))
        ));
        assert!(!some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[0, 0, 1])),
            Some(UserKey::from_bytes(&[0, 1]))
        ));
        assert!(!some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[6, 0, 1])),
            Some(UserKey::from_bytes(&[7, 0, 1]))
        ));
    }

    // -----------------------------------------------------------------------
    // Ports of the reference FindFile tests below.
    //
    // `Add(smallest, largest, smallest_seq=100, largest_seq=100)` maps to
    // `new_file`. `Find(key)` builds an InternalKey at seq 100 and looks it up,
    // returning files.len() when not found (`find_file` returns None in that
    // case). The reference passes nullptr for an unbounded boundary; the
    // `ff_overlaps*` helpers take `b""` in its place and map it to `None`.
    // The `disjoint` variant selects between `some_file_overlaps_range_disjoint`
    // (default, sorted non-overlapping files) and `some_file_overlaps_range`.
    // -----------------------------------------------------------------------

    fn ff_cmp() -> InternalKeyCmp {
        InternalKeyCmp(Comparator::Bytewise)
    }

    fn ff_find(files: &[FileMetaHandle], key: &[u8]) -> usize {
        let cmp = ff_cmp();
        let target = LookupKey::new(key, SequenceNumber::of(100));
        find_file(&cmp, files, target.internal_key()).unwrap_or(files.len())
    }

    fn ff_bound(key: &[u8]) -> Option<UserKey<'_>> {
        (!key.is_empty()).then_some(UserKey::from_bytes(key))
    }

    /// Overlaps with `disjoint_sorted_files_ = true` (the `FindFileTest` default).
    fn ff_overlaps(files: &[FileMetaHandle], smallest: &[u8], largest: &[u8]) -> bool {
        some_file_overlaps_range_disjoint(&ff_cmp(), files, ff_bound(smallest), ff_bound(largest))
    }

    /// Overlaps with `disjoint_sorted_files_ = false` (`OverlappingFiles` case).
    fn ff_overlaps_nondisjoint(files: &[FileMetaHandle], smallest: &[u8], largest: &[u8]) -> bool {
        some_file_overlaps_range(&ff_cmp(), files, ff_bound(smallest), ff_bound(largest))
    }

    #[test]
    fn test_find_file_empty() {
        let files: Vec<FileMetaHandle> = vec![];
        assert_eq!(0, ff_find(&files, b"foo"));
        assert!(!ff_overlaps(&files, b"a", b"z"));
        assert!(!ff_overlaps(&files, b"", b"z"));
        assert!(!ff_overlaps(&files, b"a", b""));
        assert!(!ff_overlaps(&files, b"", b""));
    }

    #[test]
    fn test_find_file_single() {
        let files = vec![new_file(1, b"p", 100, b"q", 100)];
        assert_eq!(0, ff_find(&files, b"a"));
        assert_eq!(0, ff_find(&files, b"p"));
        assert_eq!(0, ff_find(&files, b"p1"));
        assert_eq!(0, ff_find(&files, b"q"));
        assert_eq!(1, ff_find(&files, b"q1"));
        assert_eq!(1, ff_find(&files, b"z"));

        assert!(!ff_overlaps(&files, b"a", b"b"));
        assert!(!ff_overlaps(&files, b"z1", b"z2"));
        assert!(ff_overlaps(&files, b"a", b"p"));
        assert!(ff_overlaps(&files, b"a", b"q"));
        assert!(ff_overlaps(&files, b"a", b"z"));
        assert!(ff_overlaps(&files, b"p", b"p1"));
        assert!(ff_overlaps(&files, b"p", b"q"));
        assert!(ff_overlaps(&files, b"p", b"z"));
        assert!(ff_overlaps(&files, b"p1", b"p2"));
        assert!(ff_overlaps(&files, b"p1", b"z"));
        assert!(ff_overlaps(&files, b"q", b"q"));
        assert!(ff_overlaps(&files, b"q", b"q1"));

        assert!(!ff_overlaps(&files, b"", b"j"));
        assert!(!ff_overlaps(&files, b"r", b""));
        assert!(ff_overlaps(&files, b"", b"p"));
        assert!(ff_overlaps(&files, b"", b"p1"));
        assert!(ff_overlaps(&files, b"q", b""));
        assert!(ff_overlaps(&files, b"", b""));
    }

    #[test]
    fn test_find_file_multiple() {
        let files = vec![
            new_file(1, b"150", 100, b"200", 100),
            new_file(2, b"200", 100, b"250", 100),
            new_file(3, b"300", 100, b"350", 100),
            new_file(4, b"400", 100, b"450", 100),
        ];
        assert_eq!(0, ff_find(&files, b"100"));
        assert_eq!(0, ff_find(&files, b"150"));
        assert_eq!(0, ff_find(&files, b"151"));
        assert_eq!(0, ff_find(&files, b"199"));
        assert_eq!(0, ff_find(&files, b"200"));
        assert_eq!(1, ff_find(&files, b"201"));
        assert_eq!(1, ff_find(&files, b"249"));
        assert_eq!(1, ff_find(&files, b"250"));
        assert_eq!(2, ff_find(&files, b"251"));
        assert_eq!(2, ff_find(&files, b"299"));
        assert_eq!(2, ff_find(&files, b"300"));
        assert_eq!(2, ff_find(&files, b"349"));
        assert_eq!(2, ff_find(&files, b"350"));
        assert_eq!(3, ff_find(&files, b"351"));
        assert_eq!(3, ff_find(&files, b"400"));
        assert_eq!(3, ff_find(&files, b"450"));
        assert_eq!(4, ff_find(&files, b"451"));

        assert!(!ff_overlaps(&files, b"100", b"149"));
        assert!(!ff_overlaps(&files, b"251", b"299"));
        assert!(!ff_overlaps(&files, b"451", b"500"));
        assert!(!ff_overlaps(&files, b"351", b"399"));

        assert!(ff_overlaps(&files, b"100", b"150"));
        assert!(ff_overlaps(&files, b"100", b"200"));
        assert!(ff_overlaps(&files, b"100", b"300"));
        assert!(ff_overlaps(&files, b"100", b"400"));
        assert!(ff_overlaps(&files, b"100", b"500"));
        assert!(ff_overlaps(&files, b"375", b"400"));
        assert!(ff_overlaps(&files, b"450", b"450"));
        assert!(ff_overlaps(&files, b"450", b"500"));
    }

    #[test]
    fn test_find_file_multiple_null_boundaries() {
        let files = vec![
            new_file(1, b"150", 100, b"200", 100),
            new_file(2, b"200", 100, b"250", 100),
            new_file(3, b"300", 100, b"350", 100),
            new_file(4, b"400", 100, b"450", 100),
        ];
        assert!(!ff_overlaps(&files, b"", b"149"));
        assert!(!ff_overlaps(&files, b"451", b""));
        assert!(ff_overlaps(&files, b"", b""));
        assert!(ff_overlaps(&files, b"", b"150"));
        assert!(ff_overlaps(&files, b"", b"199"));
        assert!(ff_overlaps(&files, b"", b"200"));
        assert!(ff_overlaps(&files, b"", b"201"));
        assert!(ff_overlaps(&files, b"", b"400"));
        assert!(ff_overlaps(&files, b"", b"800"));
        assert!(ff_overlaps(&files, b"100", b""));
        assert!(ff_overlaps(&files, b"200", b""));
        assert!(ff_overlaps(&files, b"449", b""));
        assert!(ff_overlaps(&files, b"450", b""));
    }

    #[test]
    fn test_find_file_overlap_sequence_checks() {
        // Single file with smallest_seq=5000, largest_seq=3000.
        let files = vec![new_file(1, b"200", 5000, b"200", 3000)];
        assert!(!ff_overlaps(&files, b"199", b"199"));
        assert!(!ff_overlaps(&files, b"201", b"300"));
        assert!(ff_overlaps(&files, b"200", b"200"));
        assert!(ff_overlaps(&files, b"190", b"200"));
        assert!(ff_overlaps(&files, b"200", b"210"));
    }

    #[test]
    fn test_find_file_overlapping_files() {
        // disjoint_sorted_files_ = false
        let files = vec![
            new_file(1, b"150", 100, b"600", 100),
            new_file(2, b"400", 100, b"500", 100),
        ];
        assert!(!ff_overlaps_nondisjoint(&files, b"100", b"149"));
        assert!(!ff_overlaps_nondisjoint(&files, b"601", b"700"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"150"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"200"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"300"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"400"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"500"));
        assert!(ff_overlaps_nondisjoint(&files, b"375", b"400"));
        assert!(ff_overlaps_nondisjoint(&files, b"450", b"450"));
        assert!(ff_overlaps_nondisjoint(&files, b"450", b"500"));
        assert!(ff_overlaps_nondisjoint(&files, b"450", b"700"));
        assert!(ff_overlaps_nondisjoint(&files, b"600", b"700"));
    }
}
