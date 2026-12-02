use crate::options::Options;
use crate::util::cmp::InternalKeyCmp;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::InternalKeyBuf;
use crate::util::types::FileNum;
use crate::versions::edit::VersionEdit;
use crate::versions::files::{FileMetaData, FileMetaHandle, total_size};
use crate::versions::level::{Level, PerLevel};
use crate::versions::version::Version;

use rustc_hash::FxHashSet;
use std::cmp::Ordering;
use std::sync::Arc;

/// Records in `v` the level most in need of a size compaction, and its score.
// Scores are heuristic ratios: rounding file counts or byte sizes past 2^53 to an `f64` changes
// them by less than one part in 2^52.
#[allow(clippy::cast_precision_loss)]
pub(crate) fn finalize(v: &mut Version, opt: &Options) {
    let mut best: Option<(Level, f64)> = None;

    // The last level is never compacted further.
    for l in Level::all().filter(|l| l.next().is_some()) {
        let score = if l == Level::ZERO {
            v.files[l].len() as f64 / opt.l0_compaction_trigger as f64
        } else {
            let mut max_bytes = opt.level_base_bytes as f64;
            for _ in 0..l.as_usize() - 1 {
                max_bytes *= opt.level_size_multiplier as f64;
            }
            total_size(v.files[l].iter()) as f64 / max_bytes
        };
        if best.is_none_or(|(_, best_score)| best_score < score) {
            best = Some((l, score));
        }
    }
    v.size_compaction = best;
}

/// Accumulates the file additions and deletions of a sequence of version edits, then merges them
/// with a base version into a new one.
pub(crate) struct Builder {
    // (added, deleted) files per level.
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

    /// Applies the edits recorded in `edit` to the builder state. Compaction pointers are copied
    /// to the supplied `compaction_ptrs` array.
    pub(crate) fn apply(
        &mut self,
        edit: &VersionEdit,
        compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    ) {
        for c in &edit.compaction_ptrs {
            compaction_ptrs[c.level] = Some(c.key.clone());
        }
        for &(level, num) in &edit.deleted {
            self.deleted[level].insert(num);
        }
        for (level, f) in &edit.new_files {
            // Remove this file from the list of deleted files.
            self.deleted[*level].remove(&f.num);
            self.added[*level].push(Arc::new(FileMetaData::from(f.clone())));
        }
    }

    /// Adds a file `f` at `level` to version `v`, if it's not already marked as deleted
    /// in this edit. It also checks that the ordering of files is preserved: the MANIFEST is
    /// on-disk, trusted-but-unvalidated input, so a violation here means a corrupt/malicious
    /// MANIFEST rather than an internal bug, and must surface as `Err(Corruption)` instead of
    /// aborting the process.
    fn maybe_add_file(
        &mut self,
        cmp: &InternalKeyCmp,
        v: &mut Version,
        level: Level,
        f: FileMetaHandle,
    ) -> Result<()> {
        // Only add file if it's not already deleted.
        if self.deleted[level].contains(&f.num) {
            return Ok(());
        }
        if cmp.compare(f.smallest.as_key(), f.largest.as_key()) == Ordering::Greater {
            return err(
                ErrorKind::Corruption,
                "corrupt MANIFEST: file has a smallest key above its largest key",
            );
        }
        {
            let files = &v.files[level];
            if level > Level::ZERO && !files.is_empty() {
                // File must be after last file in level.
                if cmp.compare(files[files.len() - 1].largest.as_key(), f.smallest.as_key())
                    != Ordering::Less
                {
                    return err(
                        ErrorKind::Corruption,
                        "corrupt MANIFEST: files at the same level are not in order or overlap",
                    );
                }
            }
        }
        v.files[level].push(f);
        Ok(())
    }

    /// Saves the edits applied to the builder to `v`, adding all non-deleted files from
    /// Version `base` to `v`. `base` is only read: it may be the published current Version. Returns
    /// `Err(Corruption)` if the resulting files violate the no-overlap invariant for level>0,
    /// since that state can only be reached via a corrupt MANIFEST.
    pub(crate) fn save_to(
        &mut self,
        cmp: &InternalKeyCmp,
        base: &Version,
        v: &mut Version,
    ) -> Result<()> {
        for level in Level::all() {
            sort_files_by_smallest(cmp, &mut self.added[level]);
            let basefiles = &base.files[level];
            // Every Version's files come out of an earlier save_to, so they are already sorted.
            debug_assert!(basefiles.windows(2).all(|w| {
                cmp.compare(w[0].smallest.as_key(), w[1].smallest.as_key()) != Ordering::Greater
            }));
            v.files[level].reserve(basefiles.len() + self.added[level].len());

            let iadded = self.added[level].iter().cloned();
            let ibasefiles = basefiles.iter().cloned();
            let merged = merge_iters(iadded, ibasefiles, |a, b| {
                cmp.compare(a.smallest.as_key(), b.smallest.as_key())
            });
            for m in merged {
                self.maybe_add_file(cmp, v, level, m)?;
            }
        }
        Ok(())
    }
}

/// The number of a new database's first MANIFEST.
pub const FIRST_MANIFEST: FileNum = FileNum::new(1).unwrap();

fn sort_files_by_smallest(cmp: &InternalKeyCmp, files: &mut [FileMetaHandle]) {
    files.sort_by(|a, b| cmp.compare(a.smallest.as_key(), b.smallest.as_key()));
}

/// Merges and collects the items from two sorted iterators.
fn merge_iters<
    Item,
    C: Fn(&Item, &Item) -> Ordering,
    I: Iterator<Item = Item>,
    J: Iterator<Item = Item>,
>(
    mut iter_a: I,
    mut iter_b: J,
    cmp: C,
) -> Vec<Item> {
    let mut a = iter_a.next();
    let mut b = iter_b.next();
    let mut out = vec![];
    while a.is_some() && b.is_some() {
        let ord = cmp(a.as_ref().unwrap(), b.as_ref().unwrap());
        if ord == Ordering::Less {
            out.push(a.unwrap());
            a = iter_a.next();
        } else {
            out.push(b.unwrap());
            b = iter_b.next();
        }
    }

    // Push cached elements.
    if let Some(a_) = a {
        out.push(a_);
    }
    if let Some(b_) = b {
        out.push(b_);
    }

    // Push remaining elements from either iterator.
    for a in iter_a {
        out.push(a);
    }
    for b in iter_b {
        out.push(b);
    }
    out
}
