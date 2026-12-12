use crate::util::cmp::InternalKeyComparator;
use crate::util::key_types::{InternalKey, InternalKeyBuf, LookupKey, UserKey};
use crate::util::types::{FileNum, SequenceNumber};

use std::cmp::Ordering;
use std::sync::Arc;

const BYTES_PER_SEEK: usize = 16 * 1024;
const MIN_ALLOWED_SEEKS: usize = 100;
const GRANDPARENT_OVERLAP_FILES: usize = 10;

/// A table file as a `VersionEdit` records it in the MANIFEST, without its level.
#[derive(Clone, Debug, PartialEq)]
pub struct NewFile {
    pub num: FileNum,
    pub size: usize,
    pub smallest: InternalKeyBuf,
    pub largest: InternalKeyBuf,
}

/// A table file of a version.
#[derive(Debug)]
pub struct FileMetaData {
    /// The seeks allowed before the file becomes a seek-compaction candidate.
    pub allowed_seeks: usize,
    pub num: FileNum,
    pub size: usize,
    pub smallest: InternalKeyBuf,
    pub largest: InternalKeyBuf,
}

impl FileMetaData {
    /// The MANIFEST record of this file.
    pub fn to_new_file(&self) -> NewFile {
        NewFile {
            num: self.num,
            size: self.size,
            smallest: self.smallest.clone(),
            largest: self.largest.clone(),
        }
    }

    /// The user key of the smallest key in this file.
    pub fn smallest_user(&self) -> UserKey<'_> {
        self.smallest.as_key().user_key()
    }

    /// The user key of the largest key in this file.
    pub fn largest_user(&self) -> UserKey<'_> {
        self.largest.as_key().user_key()
    }

    /// Whether `key` lies between the file's smallest and largest user keys.
    pub fn spans_user_key(&self, cmp: &InternalKeyComparator, key: UserKey<'_>) -> bool {
        !self.is_below(cmp, key) && !self.is_above(cmp, key)
    }

    fn is_below(&self, cmp: &InternalKeyComparator, key: UserKey<'_>) -> bool {
        cmp.compare_user_keys(self.largest_user(), key) == Ordering::Less
    }

    fn is_above(&self, cmp: &InternalKeyComparator, key: UserKey<'_>) -> bool {
        cmp.compare_user_keys(self.smallest_user(), key) == Ordering::Greater
    }
}

impl From<NewFile> for FileMetaData {
    fn from(file: NewFile) -> FileMetaData {
        FileMetaData {
            allowed_seeks: (file.size / BYTES_PER_SEEK).max(MIN_ALLOWED_SEEKS),
            num: file.num,
            size: file.size,
            smallest: file.smallest,
            largest: file.largest,
        }
    }
}

/// A shared `FileMetaData`.
pub type FileMetaHandle = Arc<FileMetaData>;

/// How many bytes of level+2 files a level+1 output file may overlap.
pub fn max_grandparent_overlap_bytes(max_file_size: usize) -> usize {
    max_file_size.saturating_mul(GRANDPARENT_OVERLAP_FILES)
}

/// The total size of the files.
pub fn total_size(files: &[FileMetaHandle]) -> usize {
    files.iter().fold(0, |sum, f| sum.saturating_add(f.size))
}

/// The smallest and largest internal keys over `files`, or `None` if there are none.
pub fn key_span<'a>(
    cmp: &InternalKeyComparator,
    files: impl IntoIterator<Item = &'a FileMetaHandle>,
) -> Option<(InternalKey<'a>, InternalKey<'a>)> {
    let mut files = files.into_iter();
    let first = files.next()?;
    let init = (first.smallest.as_key(), first.largest.as_key());
    Some(files.fold(init, |(low, high), f| {
        let (small, large) = (f.smallest.as_key(), f.largest.as_key());
        (
            if cmp.compare_keys(small, low).is_lt() {
                small
            } else {
                low
            },
            if cmp.compare_keys(large, high).is_gt() {
                large
            } else {
                high
            },
        )
    }))
}

/// The index of the first file in `files` whose largest key is not below `key`, or `None` if
/// every file ends before it. `files` must be ordered and must not overlap.
pub fn find_file(
    cmp: &InternalKeyComparator,
    files: &[FileMetaHandle],
    key: InternalKey<'_>,
) -> Option<usize> {
    let ix = files.partition_point(|f| cmp.compare_keys(f.largest.as_key(), key).is_lt());
    (ix < files.len()).then_some(ix)
}

/// A range of user keys. A missing bound leaves that end open.
#[derive(Clone, Copy, Default)]
pub struct UserRange<'a> {
    pub low: Option<UserKey<'a>>,
    pub high: Option<UserKey<'a>>,
}

impl<'a> UserRange<'a> {
    pub fn new(low: Option<UserKey<'a>>, high: Option<UserKey<'a>>) -> UserRange<'a> {
        UserRange { low, high }
    }

    /// Whether the user keys of `file` and this range have nothing in common.
    pub fn excludes(&self, cmp: &InternalKeyComparator, file: &FileMetaData) -> bool {
        self.low.is_some_and(|low| file.is_below(cmp, low))
            || self.high.is_some_and(|high| file.is_above(cmp, high))
    }

    /// Whether any of `files`, which may overlap one another, intersects the range.
    pub fn touches_any(&self, cmp: &InternalKeyComparator, files: &[FileMetaHandle]) -> bool {
        files.iter().any(|f| !self.excludes(cmp, f))
    }

    /// Whether any of `files`, which are ordered and disjoint, intersects the range.
    pub fn touches_sorted(&self, cmp: &InternalKeyComparator, files: &[FileMetaHandle]) -> bool {
        let candidate = match self.low {
            Some(low) => {
                let probe = LookupKey::new(low, SequenceNumber::MAX);
                find_file(cmp, files, probe.internal_key()).and_then(|ix| files.get(ix))
            }
            None => files.first(),
        };
        candidate.is_some_and(|file| !self.excludes(cmp, file))
    }

    /// The files of an ordered, disjoint run that intersect the range, as a slice of `files`.
    pub fn slice_sorted<'f>(
        &self,
        cmp: &InternalKeyComparator,
        files: &'f [FileMetaHandle],
    ) -> &'f [FileMetaHandle] {
        let start = match self.low {
            Some(low) => files.partition_point(|f| f.is_below(cmp, low)),
            None => 0,
        };
        let end = match self.high {
            Some(high) => files.partition_point(|f| !f.is_above(cmp, high)),
            None => files.len(),
        };
        files.get(start..end).unwrap_or_default()
    }
}
