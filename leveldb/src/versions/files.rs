use crate::util::cmp::InternalKeyCmp;
use crate::util::key_types::{InternalKey, InternalKeyBuf, LookupKey, UserKey};
use crate::util::types::{FileNum, SequenceNumber};

use std::cmp::Ordering;
use std::sync::Arc;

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
}

impl From<NewFile> for FileMetaData {
    fn from(f: NewFile) -> FileMetaData {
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

/// A shared `FileMetaData`.
pub type FileMetaHandle = Arc<FileMetaData>;

/// How many bytes of level+2 files a level+1 output file may overlap.
pub fn max_grandparent_overlap_bytes(max_file_size: usize) -> usize {
    max_file_size.saturating_mul(10)
}

/// The total size of the files.
pub fn total_size<'a, I: Iterator<Item = &'a FileMetaHandle>>(files: I) -> usize {
    files.fold(0, |a, f| a + f.size)
}

/// Whether the user key is larger than the largest key in `f`. A `None` key is never after a
/// file.
pub fn key_is_after_file(
    cmp: &InternalKeyCmp,
    key: Option<UserKey<'_>>,
    f: &FileMetaHandle,
) -> bool {
    key.is_some_and(|k| cmp.user_compare(k, f.largest.as_key().user_key()) == Ordering::Greater)
}

/// Whether the user key is smaller than the smallest key in `f`. A `None` key is never before a
/// file.
pub fn key_is_before_file(
    cmp: &InternalKeyCmp,
    key: Option<UserKey<'_>>,
    f: &FileMetaHandle,
) -> bool {
    key.is_some_and(|k| cmp.user_compare(k, f.smallest.as_key().user_key()) == Ordering::Less)
}

/// The index of the file in `files` that may contain `key`, or `None`. `files` must be ordered
/// and must not overlap.
pub fn find_file(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    key: InternalKey<'_>,
) -> Option<usize> {
    let ix = files.partition_point(|f| cmp.compare(f.largest.as_key(), key) == Ordering::Less);
    (ix < files.len()).then_some(ix)
}

/// Whether any of the disjoint files (those of a level above 0) hold keys in the user key range
/// [smallest; largest].
pub fn some_file_overlaps_range_disjoint(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    smallest: Option<UserKey<'_>>,
    largest: Option<UserKey<'_>>,
) -> bool {
    let file = match smallest {
        Some(smallest) => {
            let ikey = LookupKey::new(smallest, SequenceNumber::MAX);
            find_file(cmp, files, ikey.internal_key()).and_then(|ix| files.get(ix))
        }
        None => files.first(),
    };
    file.is_some_and(|file| !key_is_before_file(cmp, largest, file))
}

/// Whether any of the possibly overlapping files hold keys in the range [smallest; largest].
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
