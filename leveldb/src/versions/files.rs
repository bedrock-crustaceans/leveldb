use crate::util::cmp::InternalKeyCmp;
use crate::util::key_types::InternalKeyBuf;
use crate::util::key_types::{InternalKey, LookupKey, UserKey};
use crate::util::types::{FileNum, SequenceNumber};

use std::cmp::Ordering;
use std::sync::Arc;

/// A table file as a `VersionEdit` records it in the MANIFEST, apart from its level.
#[derive(Clone, Debug, PartialEq)]
pub struct NewFile {
    pub num: FileNum,
    pub size: usize,
    pub smallest: InternalKeyBuf,
    pub largest: InternalKeyBuf,
}

/// Describes a table file of a Version.
///
#[derive(Debug)]
pub struct FileMetaData {
    /// The seeks the file allows before it becomes a seek-compaction candidate.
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
}

impl From<NewFile> for FileMetaData {
    fn from(f: NewFile) -> FileMetaData {
        // As in LevelDB: a seek costs about as much as compacting 40KB, so allow one seek per
        // 16KiB of data, and at least 100.
        let seeks = std::cmp::max(f.size / 16384, 100);
        FileMetaData {
            allowed_seeks: seeks,
            num: f.num,
            size: f.size,
            smallest: f.smallest,
            largest: f.largest,
        }
    }
}

/// A reference-counted `FileMetaData`, shared by every Version that holds the file.
pub type FileMetaHandle = Arc<FileMetaData>;

/// Returns how many bytes of level+2 files a single level+1 output
/// file may overlap.
pub fn max_grandparent_overlap_bytes(max_file_size: usize) -> usize {
    10 * max_file_size
}

/// Returns the sum of sizes of the given files.
pub fn total_size<'a, I: Iterator<Item = &'a FileMetaHandle>>(files: I) -> usize {
    files.fold(0, |a, f| a + f.size)
}

/// Returns true if the given user key is larger than the largest key in `f`. An unbounded
/// (`None`) key is never after a file.
pub fn key_is_after_file(
    cmp: &InternalKeyCmp,
    key: Option<UserKey<'_>>,
    f: &FileMetaHandle,
) -> bool {
    key.is_some_and(|k| cmp.user_compare(k, f.largest.as_key().user_key()) == Ordering::Greater)
}

/// Returns true if the given user key is smaller than the smallest key in `f`. An unbounded
/// (`None`) key is never before a file.
pub fn key_is_before_file(
    cmp: &InternalKeyCmp,
    key: Option<UserKey<'_>>,
    f: &FileMetaHandle,
) -> bool {
    key.is_some_and(|k| cmp.user_compare(k, f.smallest.as_key().user_key()) == Ordering::Less)
}

/// Returns the index of the file in `files` that potentially contains the internal key `key`.
/// `files` must not overlap and be ordered ascendingly. If no file can contain the key, `None` is
/// returned.
pub fn find_file(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    key: InternalKey<'_>,
) -> Option<usize> {
    let (mut left, mut right) = (0, files.len());
    while left < right {
        let mid = usize::midpoint(left, right);
        if cmp.compare(files[mid].largest.as_key(), key) == Ordering::Less {
            left = mid + 1;
        } else {
            right = mid;
        }
    }
    if right < files.len() {
        Some(right)
    } else {
        None
    }
}

/// Returns true if any of the given disjoint files (i.e. level > 1) contain keys in the range defined by the user keys [smallest; largest].
pub fn some_file_overlaps_range_disjoint(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    smallest: Option<UserKey<'_>>,
    largest: Option<UserKey<'_>>,
) -> bool {
    let ix = match smallest {
        Some(smallest) => {
            let ikey = LookupKey::new(smallest, SequenceNumber::MAX);
            find_file(cmp, files, ikey.internal_key())
        }
        None => (!files.is_empty()).then_some(0),
    };
    ix.is_some_and(|ix| !key_is_before_file(cmp, largest, &files[ix]))
}

/// Returns true if any of the given possibly overlapping files contains
/// keys in the range [smallest; largest].
pub fn some_file_overlaps_range(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    smallest: Option<UserKey<'_>>,
    largest: Option<UserKey<'_>>,
) -> bool {
    for f in files {
        if !(key_is_after_file(cmp, smallest, f) || key_is_before_file(cmp, largest, f)) {
            return true;
        }
    }
    false
}
