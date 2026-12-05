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

/// Scores the levels of `v` and records the one most in need of a size compaction. Level 0 is
/// scored by file count and the others by bytes against their target size.
#[allow(clippy::cast_precision_loss)]
pub(crate) fn finalize(v: &mut Version, opt: &Options) {
    let mut best: Option<(Level, f64)> = None;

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
            self.deleted[*level].remove(&f.num);
            self.added[*level].push(Arc::new(FileMetaData::from(f.clone())));
        }
    }

    fn maybe_add_file(
        &mut self,
        cmp: &InternalKeyCmp,
        v: &mut Version,
        level: Level,
        f: FileMetaHandle,
    ) -> Result<()> {
        if self.deleted[level].contains(&f.num) {
            return Ok(());
        }
        if cmp.compare(f.smallest.as_key(), f.largest.as_key()) == Ordering::Greater {
            return err(
                ErrorKind::Corruption,
                "a file has a smallest key above its largest key",
            );
        }
        if level > Level::ZERO
            && let Some(last) = v.files[level].last()
            && cmp.compare(last.largest.as_key(), f.smallest.as_key()) != Ordering::Less
        {
            return err(
                ErrorKind::Corruption,
                "files at the same level are not in order or overlap",
            );
        }
        v.files[level].push(f);
        Ok(())
    }

    pub(crate) fn save_to(
        &mut self,
        cmp: &InternalKeyCmp,
        base: &Version,
        v: &mut Version,
    ) -> Result<()> {
        for level in Level::all() {
            sort_files_by_smallest(cmp, &mut self.added[level]);
            let basefiles = &base.files[level];
            debug_assert!(basefiles.windows(2).all(|w| {
                matches!(w, [a, b] if cmp.compare(a.smallest.as_key(), b.smallest.as_key()) != Ordering::Greater)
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

fn merge_iters<
    Item,
    C: Fn(&Item, &Item) -> Ordering,
    I: Iterator<Item = Item>,
    J: Iterator<Item = Item>,
>(
    iter_a: I,
    iter_b: J,
    cmp: C,
) -> Vec<Item> {
    let mut a = iter_a.peekable();
    let mut b = iter_b.peekable();
    let mut out = vec![];
    while let (Some(x), Some(y)) = (a.peek(), b.peek()) {
        if cmp(x, y) == Ordering::Less {
            out.extend(a.next());
        } else {
            out.extend(b.next());
        }
    }
    out.extend(a);
    out.extend(b);
    out
}
