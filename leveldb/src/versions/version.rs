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
    pub(crate) file: Option<(FileMetaHandle, Level)>,
}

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

type UserRange = (Option<UserKeyBuf>, Option<UserKeyBuf>);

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
            if let Some(file) = find_file(&self.icmp, files, key).and_then(|ix| files.get(ix))
                && self
                    .icmp
                    .user_compare(ukey, file.smallest.as_key().user_key())
                    .is_ge()
            {
                return Some((level, file));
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
            let _ = writeln!(acc, "--- level {level} ---");
            for f in files {
                let _ = writeln!(
                    acc,
                    " {}:{}[{} .. {}]",
                    f.num,
                    f.size,
                    debug_internal_key(f.smallest.as_key()),
                    debug_internal_key(f.largest.as_key())
                );
            }
        }
        acc
    }

    pub fn pick_memtable_output_level<'k>(
        &self,
        min: impl Into<UserKey<'k>>,
        max: impl Into<UserKey<'k>>,
        busy: Option<Level>,
    ) -> Level {
        const MAX_MEM_COMPACT_LEVEL: Level = Level::new(2).unwrap();

        let (min, max) = (min.into(), max.into());
        let mut level = Level::ZERO;
        if !self.overlap_in_level(level, Some(min), Some(max)) {
            let start = LookupKey::new(min, SequenceNumber::MAX);
            let limit = LookupKey::new_full(max, SequenceNumber::ZERO, ValueType::TypeDeletion);

            while level < MAX_MEM_COMPACT_LEVEL {
                let Some(next) = level.next() else {
                    break;
                };
                if busy == Some(next) || self.overlap_in_level(next, Some(min), Some(max)) {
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
            if let Some(file) = find_file(&self.icmp, files, key).and_then(|ix| files.get(ix))
                && self
                    .icmp
                    .user_compare(ukey, file.smallest.as_key().user_key())
                    .is_ge()
            {
                contained_in += 1;
                first_file.get_or_insert((file, level));
            }
        }

        if contained_in > 1 {
            first_file.map(|(f, level)| (f.clone(), level))
        } else {
            None
        }
    }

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
mod tests;
