use crate::options::Options;
use crate::util::cmp::InternalKeyComparator;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::key_types::InternalKeyBuf;
use crate::util::types::FileNum;
use crate::versions::edit::VersionEdit;
use crate::versions::files::{FileMetaData, FileMetaHandle, total_size};
use crate::versions::level::{Level, PerLevel};
use crate::versions::version::Version;

use rustc_hash::FxHashSet;
use std::sync::Arc;

/// The number of a new database's first MANIFEST.
pub const FIRST_MANIFEST: FileNum = FileNum::new(1).unwrap();

fn corrupt(message: &str) -> Error {
    Error::new(ErrorKind::Corruption, message)
}

/// How many bytes level `level` may hold before it is due for a size compaction.
#[allow(clippy::cast_precision_loss)]
fn target_bytes(opt: &Options, level: Level) -> f64 {
    (1..level.as_usize()).fold(opt.level_base_bytes as f64, |bytes, _| {
        bytes * opt.level_size_multiplier as f64
    })
}

/// Scores the levels of `v` and records the one most in need of a size compaction. Level 0 is
/// scored by file count and the others by bytes against their target size.
#[allow(clippy::cast_precision_loss)]
pub(crate) fn finalize(v: &mut Version, opt: &Options) {
    let scored = Level::all()
        .filter(|level| level.next().is_some())
        .map(|level| {
            let files = &v.files[level];
            let score = if level == Level::ZERO {
                files.len() as f64 / opt.l0_compaction_trigger as f64
            } else {
                total_size(files) as f64 / target_bytes(opt, level)
            };
            (level, score)
        });
    v.size_compaction = scored.fold(None, |best: Option<(Level, f64)>, candidate| match best {
        Some((_, score)) if score >= candidate.1 => best,
        _ => Some(candidate),
    });
}

/// Accumulates the edits applied to a version, then builds the next version from a base version.
pub(crate) struct Builder {
    deleted: PerLevel<FxHashSet<FileNum>>,
    added: PerLevel<Vec<FileMetaHandle>>,
}

impl Builder {
    pub(crate) fn new() -> Builder {
        Builder {
            deleted: PerLevel::default(),
            added: PerLevel::default(),
        }
    }

    /// Folds `edit` in, moving the compaction pointers out into `compaction_ptrs`.
    pub(crate) fn apply(
        &mut self,
        edit: VersionEdit,
        compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    ) {
        for pointer in edit.compaction_ptrs {
            compaction_ptrs[pointer.level] = Some(pointer.key);
        }
        for (level, num) in edit.deleted {
            self.deleted[level].insert(num);
        }
        for (level, file) in edit.new_files {
            self.deleted[level].remove(&file.num);
            self.added[level].push(Arc::new(FileMetaData::from(file)));
        }
    }

    /// Builds the version that is `base` plus everything applied so far, scored for compaction.
    pub(crate) fn build(
        mut self,
        opt: &Options,
        cmp: &InternalKeyComparator,
        base: &Version,
    ) -> Result<Version> {
        let mut version = Version::new(opt);
        for level in Level::all() {
            let mut merged = Vec::with_capacity(base.files[level].len() + self.added[level].len());
            merged.extend(base.files[level].iter().cloned());
            merged.append(&mut self.added[level]);
            merged.sort_by(|a, b| cmp.compare_keys(a.smallest.as_key(), b.smallest.as_key()));
            for file in merged {
                if !self.deleted[level].contains(&file.num) {
                    push_checked(cmp, &mut version.files[level], level, file)?;
                }
            }
        }
        finalize(&mut version, opt);
        Ok(version)
    }
}

fn push_checked(
    cmp: &InternalKeyComparator,
    files: &mut Vec<FileMetaHandle>,
    level: Level,
    file: FileMetaHandle,
) -> Result<()> {
    if cmp
        .compare_keys(file.smallest.as_key(), file.largest.as_key())
        .is_gt()
    {
        return Err(corrupt("a file has a smallest key above its largest key"));
    }
    if level > Level::ZERO
        && let Some(previous) = files.last()
        && cmp
            .compare_keys(previous.largest.as_key(), file.smallest.as_key())
            .is_ge()
    {
        return Err(corrupt(
            "files at the same level are not in order or overlap",
        ));
    }
    files.push(file);
    Ok(())
}
