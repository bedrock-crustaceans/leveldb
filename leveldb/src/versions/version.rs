use crate::util::cmp::{InternalKeyComparator, KeyOrder};
use crate::util::key_types::{InternalKey, LookupKey, UserKey, ValueType, debug_internal_key};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::{
    FileMetaHandle, UserRange, find_file, max_grandparent_overlap_bytes, total_size,
};
use crate::versions::level::{Level, PerLevel};
use crate::versions::level_options::LevelOptions;

use std::fmt::Write as _;

/// The file a lookup consulted first when it consulted several, which is charged a seek.
#[derive(Default)]
pub struct GetStats {
    pub(crate) file: Option<(FileMetaHandle, Level)>,
}

#[derive(Default)]
pub(crate) struct LookupProgress {
    l0_below: Option<FileNum>,
    l0_done: bool,
    level: usize,
}

pub struct Version {
    pub(crate) user_cmp: KeyOrder,
    icmp: InternalKeyComparator,
    max_file_size: usize,
    pub files: PerLevel<Vec<FileMetaHandle>>,
    /// The level most in need of a size compaction, and its score: it needs one if the score is
    /// at least 1.
    pub size_compaction: Option<(Level, f64)>,
}

impl Version {
    pub fn new(opt: &LevelOptions) -> Version {
        Version {
            user_cmp: opt.cmp.clone(),
            icmp: InternalKeyComparator(opt.cmp.clone()),
            max_file_size: opt.max_file_size,
            files: PerLevel::default(),
            size_compaction: None,
        }
    }

    pub fn num_level_bytes(&self, level: Level) -> usize {
        total_size(&self.files[level])
    }

    pub fn num_level_files(&self, level: Level) -> usize {
        self.files[level].len()
    }

    fn file_covering(&self, level: Level, key: InternalKey<'_>) -> Option<&FileMetaHandle> {
        let files = &self.files[level];
        let file = find_file(&self.icmp, files, key).and_then(|ix| files.get(ix))?;
        (!self
            .icmp
            .compare_user_keys(key.user_key(), file.smallest_user())
            .is_lt())
        .then_some(file)
    }

    pub(crate) fn next_overlapping(
        &self,
        key: InternalKey<'_>,
        cursor: &mut LookupProgress,
    ) -> Option<(Level, &FileMetaHandle)> {
        let ukey = key.user_key();
        if !cursor.l0_done {
            let newest_unvisited = self.files[Level::ZERO]
                .iter()
                .filter(|f| cursor.l0_below.is_none_or(|below| f.num < below))
                .filter(|f| f.spans_user_key(&self.icmp, ukey))
                .max_by_key(|f| f.num);
            if let Some(file) = newest_unvisited {
                cursor.l0_below = Some(file.num);
                return Some((Level::ZERO, file));
            }
            cursor.l0_done = true;
            cursor.level = 1;
        }
        while let Some(level) = Level::new(cursor.level) {
            cursor.level += 1;
            if let Some(file) = self.file_covering(level, key) {
                return Some((level, file));
            }
        }
        None
    }

    #[cfg(test)]
    fn overlapping_files(&self, key: InternalKey<'_>) -> Vec<(Level, FileMetaHandle)> {
        let mut cursor = LookupProgress::default();
        let mut found = Vec::new();
        while let Some((level, f)) = self.next_overlapping(key, &mut cursor) {
            found.push((level, f.clone()));
        }
        found
    }

    /// Lists every level and its files, one per line, as
    /// ` <number>:<size>[<smallest> .. <largest>]`.
    pub fn debug_string(&self) -> String {
        let mut out = String::new();
        for (level, files) in self.files.iter_levels() {
            let _ = writeln!(out, "--- level {level} ---");
            for f in files {
                let (smallest, largest) = (
                    debug_internal_key(f.smallest.as_key()),
                    debug_internal_key(f.largest.as_key()),
                );
                let _ = writeln!(out, " {}:{}[{smallest} .. {largest}]", f.num, f.size);
            }
        }
        out
    }

    /// The level a memtable covering the user keys `min` to `max` may be written to directly. It
    /// goes as deep as it can without overlapping a file on the way down, without landing on
    /// `busy`, and without overlapping too many bytes of the level below its destination.
    pub fn pick_memtable_output_level<'k>(
        &self,
        min: impl Into<UserKey<'k>>,
        max: impl Into<UserKey<'k>>,
        busy: Option<Level>,
    ) -> Level {
        const DEEPEST_DIRECT_LEVEL: Level = Level::new(2).unwrap();

        let (min, max) = (min.into(), max.into());
        let range = UserRange::new(Some(min), Some(max));
        if self.range_overlaps(Level::ZERO, range) {
            return Level::ZERO;
        }
        let first = LookupKey::new(min, SequenceNumber::MAX);
        let last = LookupKey::with_type(max, SequenceNumber::ZERO, ValueType::Deletion);
        let grandparent_limit = max_grandparent_overlap_bytes(self.max_file_size);

        let mut level = Level::ZERO;
        while level < DEEPEST_DIRECT_LEVEL {
            let Some(next) = level.next() else {
                break;
            };
            if busy == Some(next) || self.range_overlaps(next, range) {
                break;
            }
            if let Some(grandparent) = next.next() {
                let overlapped = self.overlapping_inputs(
                    grandparent,
                    Some(first.internal_key()),
                    Some(last.internal_key()),
                );
                if total_size(&overlapped) > grandparent_limit {
                    break;
                }
            }
            level = next;
        }
        level
    }

    /// The first file overlapping `key` and its level, if more than one file overlaps it. A read
    /// sample charges a seek to that file.
    pub fn sample_read(&self, key: InternalKey<'_>) -> Option<(FileMetaHandle, Level)> {
        let ukey = key.user_key();
        let (l0_count, newest) = self.files[Level::ZERO]
            .iter()
            .filter(|f| f.spans_user_key(&self.icmp, ukey))
            .fold((0, None::<&FileMetaHandle>), |(count, newest), f| {
                let newer = newest.is_none_or(|current| f.num > current.num);
                (count + 1, if newer { Some(f) } else { newest })
            });

        let mut total = l0_count;
        let mut first = newest.map(|f| (Level::ZERO, f));
        for level in Level::all().skip(1) {
            if let Some(file) = self.file_covering(level, key) {
                total += 1;
                first.get_or_insert((level, file));
            }
        }
        let (level, file) = first.filter(|_| total > 1)?;
        Some((file.clone(), level))
    }

    #[cfg(test)]
    fn max_next_level_overlapping_bytes(&self) -> usize {
        Level::all()
            .skip(1)
            .filter_map(|level| Some((level, level.next()?)))
            .flat_map(|(level, next)| {
                self.files[level].iter().map(move |f| {
                    let overlapped = self.overlapping_inputs(
                        next,
                        Some(f.smallest.as_key()),
                        Some(f.largest.as_key()),
                    );
                    total_size(&overlapped)
                })
            })
            .max()
            .unwrap_or(0)
    }

    fn range_overlaps(&self, level: Level, range: UserRange<'_>) -> bool {
        let files = &self.files[level];
        if level == Level::ZERO {
            range.touches_any(&self.icmp, files)
        } else {
            range.touches_sorted(&self.icmp, files)
        }
    }

    /// Whether the level's files overlap the range [smallest; largest]. A `None` bound leaves
    /// that end unbounded.
    pub fn overlap_in_level(
        &self,
        level: Level,
        smallest: Option<UserKey<'_>>,
        largest: Option<UserKey<'_>>,
    ) -> bool {
        self.range_overlaps(level, UserRange::new(smallest, largest))
    }

    /// All files that may contain keys between `begin` and `end`. A `None` bound leaves that end
    /// unbounded. At level 0 the range grows to take in every file that overlaps a file already
    /// in it.
    pub fn overlapping_inputs(
        &self,
        level: Level,
        begin: Option<InternalKey<'_>>,
        end: Option<InternalKey<'_>>,
    ) -> Vec<FileMetaHandle> {
        let mut range = UserRange::new(
            begin.map(InternalKey::user_key),
            end.map(InternalKey::user_key),
        );
        let files = &self.files[level];
        if level > Level::ZERO {
            return range.slice_sorted(&self.icmp, files).to_vec();
        }

        loop {
            let before = (range.low, range.high);
            for f in files {
                if range.excludes(&self.icmp, f) {
                    continue;
                }
                let (low, high) = (f.smallest_user(), f.largest_user());
                if let Some(bound) = range.low
                    && self.icmp.compare_user_keys(low, bound).is_lt()
                {
                    range.low = Some(low);
                }
                if let Some(bound) = range.high
                    && self.icmp.compare_user_keys(high, bound).is_gt()
                {
                    range.high = Some(high);
                }
            }
            if before == (range.low, range.high) {
                break;
            }
        }
        files
            .iter()
            .filter(|f| !range.excludes(&self.icmp, f))
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests;
