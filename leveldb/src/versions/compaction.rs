use crate::util::cmp::InternalKeyComparator;
use crate::util::key_types::{InternalKey, InternalKeyBuf, UserKey, UserKeyBuf};
use crate::versions::edit::VersionEdit;
use crate::versions::files::{FileMetaHandle, key_span, max_grandparent_overlap_bytes, total_size};
use crate::versions::level::{Level, PerLevel};
use crate::versions::level_options::LevelOptions;
use crate::versions::version::Version;

use std::sync::Arc;

const EXPANDED_INPUT_LIMIT_FILES: usize = 25;

/// The files a compaction merges.
#[derive(Default)]
pub struct Inputs {
    /// The files at the compaction's level.
    pub level: Vec<FileMetaHandle>,
    /// The files at the level below that overlap them.
    pub next: Vec<FileMetaHandle>,
}

impl Inputs {
    fn all(&self) -> impl Iterator<Item = &FileMetaHandle> {
        self.level.iter().chain(&self.next)
    }
}

/// A planned compaction: which files to merge into which level.
pub struct Compaction {
    level: Level,
    output_level: Level,
    max_file_size: usize,
    base: Arc<Version>,
    icmp: InternalKeyComparator,
    rewrite: bool,
    inputs: Inputs,
    grandparents: Vec<FileMetaHandle>,
    edit: VersionEdit,
}

impl Compaction {
    pub fn level(&self) -> Level {
        self.level
    }

    /// The level this compaction writes to.
    pub fn output_level(&self) -> Level {
        self.output_level
    }

    pub fn inputs(&self) -> &Inputs {
        &self.inputs
    }

    /// The smallest and largest user keys over all inputs.
    pub fn input_span(&self) -> Option<(UserKeyBuf, UserKeyBuf)> {
        let mut files = self.inputs.all();
        let first = files.next()?;
        let (min, max) = files.fold(
            (first.smallest_user(), first.largest_user()),
            |(min, max), f| {
                let (low, high) = (f.smallest_user(), f.largest_user());
                (
                    if self.icmp.compare_user_keys(low, min).is_lt() {
                        low
                    } else {
                        min
                    },
                    if self.icmp.compare_user_keys(high, max).is_gt() {
                        high
                    } else {
                        max
                    },
                )
            },
        );
        Some((min.to_owned(), max.to_owned()))
    }

    #[cfg(test)]
    pub fn into_edit(self) -> VersionEdit {
        self.edit
    }

    /// Takes the edit out, leaving an empty one.
    pub fn take_edit(&mut self) -> VersionEdit {
        std::mem::take(&mut self.edit)
    }

    /// Marks the input files as deleted in the inner edit.
    #[cfg(test)]
    pub fn add_input_deletions(&mut self) {
        let mut edit = self.take_edit();
        self.add_input_deletions_to(&mut edit);
        self.edit = edit;
    }

    /// Marks the input files as deleted in `edit`.
    pub fn add_input_deletions_to(&self, edit: &mut VersionEdit) {
        let doomed = self
            .inputs
            .level
            .iter()
            .map(|f| (self.level, f))
            .chain(self.inputs.next.iter().map(|f| (self.output_level, f)));
        for (level, file) in doomed {
            edit.delete_file(level, file.num);
        }
    }

    /// Whether the single input file can move to the next level as it is.
    pub fn is_trivial_move(&self) -> bool {
        !self.rewrite
            && self.inputs.level.len() == 1
            && self.inputs.next.is_empty()
            && total_size(&self.grandparents) <= max_grandparent_overlap_bytes(self.max_file_size)
    }
}

/// How far a compaction's output has advanced through the files of the deeper levels.
#[derive(Default)]
pub struct OutputSplitter {
    level_ixs: PerLevel<usize>,
    grandparent_ix: usize,
    overlapped_bytes: usize,
    seen_key: bool,
}

impl OutputSplitter {
    /// Whether no level below the compaction's output level can hold `k`. Keys must be passed in
    /// increasing order.
    pub fn is_base_level_for(&mut self, c: &Compaction, k: UserKey<'_>) -> bool {
        let Some(first_deeper) = c.output_level.next() else {
            return true;
        };
        for level in first_deeper.and_below() {
            let files = &c.base.files[level];
            let ix = &mut self.level_ixs[level];
            while files
                .get(*ix)
                .is_some_and(|f| c.icmp.compare_user_keys(f.largest_user(), k).is_lt())
            {
                *ix += 1;
            }
            if files
                .get(*ix)
                .is_some_and(|f| c.icmp.compare_user_keys(f.smallest_user(), k).is_le())
            {
                return false;
            }
        }
        true
    }

    /// Whether `c`'s output file should end before `k` to avoid overlapping too many grandparent
    /// bytes. Keys must be passed in increasing order.
    pub fn should_stop_before(&mut self, c: &Compaction, k: InternalKey<'_>) -> bool {
        while let Some(grandparent) = c.grandparents.get(self.grandparent_ix)
            && c.icmp.compare_keys(k, grandparent.largest.as_key()).is_gt()
        {
            if self.seen_key {
                self.overlapped_bytes = self.overlapped_bytes.saturating_add(grandparent.size);
            }
            self.grandparent_ix += 1;
        }
        self.seen_key = true;

        let too_much = self.overlapped_bytes > max_grandparent_overlap_bytes(c.max_file_size);
        if too_much {
            self.overlapped_bytes = 0;
        }
        too_much
    }
}

pub(crate) fn pick_compaction_in(
    opt: &LevelOptions,
    cmp: &InternalKeyComparator,
    current: &Arc<Version>,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    charged: Option<&(FileMetaHandle, Level)>,
) -> Option<Compaction> {
    if let Some((due, _)) = current.size_compaction.filter(|&(_, score)| score >= 1.0) {
        return pick_size_compaction_in(opt, cmp, current, compaction_ptrs, due, false);
    }
    let (file, level) = charged?;
    plan_from_seed(
        opt,
        cmp,
        current,
        compaction_ptrs,
        *level,
        file.clone(),
        false,
    )
}

/// A compaction of the file at `level` after the last one compacted there. With `rewrite` it never
/// moves a file down unread.
pub(crate) fn pick_size_compaction_in(
    opt: &LevelOptions,
    cmp: &InternalKeyComparator,
    current: &Arc<Version>,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    level: Level,
    rewrite: bool,
) -> Option<Compaction> {
    level.next()?;
    let files = &current.files[level];
    let after_pointer = files.iter().find(|f| {
        compaction_ptrs[level]
            .as_ref()
            .is_none_or(|ptr| cmp.compare_keys(f.largest.as_key(), ptr.as_key()).is_gt())
    });
    let seed = after_pointer.or(files.first())?.clone();
    plan_from_seed(opt, cmp, current, compaction_ptrs, level, seed, rewrite)
}

fn plan_from_seed(
    opt: &LevelOptions,
    cmp: &InternalKeyComparator,
    current: &Arc<Version>,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    level: Level,
    seed: FileMetaHandle,
    rewrite: bool,
) -> Option<Compaction> {
    let inputs = if level == Level::ZERO {
        let (smallest, largest) = key_span(cmp, [&seed])?;
        let overlapping = current.overlapping_inputs(level, Some(smallest), Some(largest));
        if overlapping.is_empty() {
            return None;
        }
        overlapping
    } else {
        vec![seed]
    };
    plan_inputs(opt, cmp, current, compaction_ptrs, level, inputs, rewrite)
}

/// A range of keys to compact in at most `pieces` compactions.
#[derive(Clone, Copy)]
pub struct Stretch<'a> {
    pub from: Option<InternalKey<'a>>,
    pub to: Option<InternalKey<'a>>,
    pub pieces: usize,
}

/// The first of the compactions that take everything in `stretch` down one level. Level 0 always
/// goes in one piece.
pub(crate) fn compact_range_in(
    opt: &LevelOptions,
    cmp: &InternalKeyComparator,
    current: &Arc<Version>,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    level: Level,
    stretch: Stretch<'_>,
) -> Option<Compaction> {
    let mut inputs = current.overlapping_inputs(level, stretch.from, stretch.to);
    if inputs.is_empty() {
        return None;
    }

    if level > Level::ZERO {
        let share = total_size(&inputs).div_ceil(stretch.pieces.max(1));
        let wanted = share.max(opt.max_file_size);
        let mut bytes = 0usize;
        let cutoff = inputs.iter().position(|f| {
            bytes = bytes.saturating_add(f.size);
            bytes >= wanted
        });
        if let Some(ix) = cutoff {
            inputs.truncate(ix.saturating_add(1));
        }
    }
    plan_inputs(opt, cmp, current, compaction_ptrs, level, inputs, true)
}

fn plan_inputs(
    opt: &LevelOptions,
    cmp: &InternalKeyComparator,
    current: &Arc<Version>,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    level: Level,
    mut level_inputs: Vec<FileMetaHandle>,
    rewrite: bool,
) -> Option<Compaction> {
    let output_level = level.next()?;
    let overlapping_next = |files: &[FileMetaHandle]| -> Option<Vec<FileMetaHandle>> {
        let (smallest, largest) = key_span(cmp, files)?;
        let mut next = current.overlapping_inputs(output_level, Some(smallest), Some(largest));
        add_boundary_inputs(cmp, &current.files[output_level], &mut next);
        Some(next)
    };
    let covering = |at: Level, files: &mut dyn Iterator<Item = &FileMetaHandle>| {
        let (smallest, largest) = key_span(cmp, files)?;
        Some(current.overlapping_inputs(at, Some(smallest), Some(largest)))
    };

    add_boundary_inputs(cmp, &current.files[level], &mut level_inputs);
    let mut next_inputs = overlapping_next(&level_inputs)?;

    if !next_inputs.is_empty() {
        let mut widened = covering(level, &mut level_inputs.iter().chain(&next_inputs))?;
        add_boundary_inputs(cmp, &current.files[level], &mut widened);
        let combined = total_size(&next_inputs).saturating_add(total_size(&widened));
        if widened.len() > level_inputs.len()
            && combined < opt.max_file_size.saturating_mul(EXPANDED_INPUT_LIMIT_FILES)
        {
            let widened_next = overlapping_next(&widened)?;
            if widened_next.len() == next_inputs.len() {
                tracing::debug!(
                    "Expanding inputs@{} {}+{} ({}+{} bytes) to {}+{} ({}+{} bytes)",
                    level,
                    level_inputs.len(),
                    next_inputs.len(),
                    total_size(&level_inputs),
                    total_size(&next_inputs),
                    widened.len(),
                    widened_next.len(),
                    total_size(&widened),
                    total_size(&widened_next)
                );
                level_inputs = widened;
                next_inputs = widened_next;
            }
        }
    }

    let inputs = Inputs {
        level: level_inputs,
        next: next_inputs,
    };
    let grandparents = match output_level.next() {
        Some(grandparent_level) => covering(grandparent_level, &mut inputs.all())?,
        None => Vec::new(),
    };
    let (smallest, largest) = key_span(cmp, &inputs.level)?;
    tracing::debug!("Compacting @{} {:?} .. {:?}", level, smallest, largest);
    let largest = largest.to_owned();

    let mut edit = VersionEdit::new();
    edit.set_compact_pointer(level, largest.as_key());
    compaction_ptrs[level] = Some(largest);
    Some(Compaction {
        level,
        output_level,
        max_file_size: opt.max_file_size,
        base: Arc::clone(current),
        icmp: cmp.clone(),
        rewrite,
        inputs,
        grandparents,
        edit,
    })
}

fn add_boundary_inputs(
    cmp: &InternalKeyComparator,
    level_files: &[FileMetaHandle],
    compaction_files: &mut Vec<FileMetaHandle>,
) {
    let Some((_, largest)) = key_span(cmp, &*compaction_files) else {
        return;
    };
    let mut largest = largest.to_owned();
    while let Some(boundary) = smallest_boundary_file(cmp, level_files, largest.as_key()) {
        largest = boundary.largest.clone();
        compaction_files.push(boundary.clone());
    }
}

/// The file of `level_files` that starts after `largest` on the same user key, preferring the
/// one that starts first.
fn smallest_boundary_file<'a>(
    cmp: &InternalKeyComparator,
    level_files: &'a [FileMetaHandle],
    largest: InternalKey<'_>,
) -> Option<&'a FileMetaHandle> {
    level_files
        .iter()
        .filter(|f| {
            cmp.compare_keys(f.smallest.as_key(), largest).is_gt()
                && cmp
                    .compare_user_keys(f.smallest_user(), largest.user_key())
                    .is_eq()
        })
        .reduce(|best, f| {
            if cmp
                .compare_keys(f.smallest.as_key(), best.smallest.as_key())
                .is_lt()
            {
                f
            } else {
                best
            }
        })
}

#[cfg(test)]
mod tests;
