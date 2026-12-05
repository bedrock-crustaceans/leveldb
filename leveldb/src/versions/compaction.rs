use crate::options::Options;
use crate::util::cmp::{Comparator, InternalKeyCmp};
use crate::util::key_types::{InternalKey, InternalKeyBuf, UserKey, UserKeyBuf};
use crate::versions::edit::VersionEdit;
use crate::versions::files::{FileMetaHandle, max_grandparent_overlap_bytes, total_size};
use crate::versions::level::{Level, PerLevel};
use crate::versions::version::Version;

use std::cmp::Ordering;

/// The files a compaction merges.
#[derive(Default)]
pub struct Inputs {
    /// The files at the compaction's level.
    pub level: Vec<FileMetaHandle>,
    /// The files at the level below that overlap them.
    pub next: Vec<FileMetaHandle>,
}

/// A planned compaction: which files to merge into which level.
pub struct Compaction {
    level: Level,
    output_level: Level,
    max_file_size: usize,
    base_files: PerLevel<Vec<FileMetaHandle>>,
    cmp: Comparator,
    icmp: InternalKeyCmp,

    manual: bool,

    inputs: Inputs,
    grandparents: Vec<FileMetaHandle>,
    edit: VersionEdit,
}

impl Compaction {
    /// Plans a compaction of `inputs` from `level` of `input_version` into the level below.
    /// `level` must not be the last level.
    pub fn new(
        opt: &Options,
        base_files: PerLevel<Vec<FileMetaHandle>>,
        level: Level,
        inputs: Inputs,
        grandparents: Vec<FileMetaHandle>,
        manual: bool,
    ) -> Option<Compaction> {
        Some(Compaction {
            level,
            output_level: level.next()?,
            max_file_size: opt.max_file_size,
            base_files,
            cmp: opt.cmp.clone(),
            icmp: InternalKeyCmp(opt.cmp.clone()),
            manual,
            inputs,
            grandparents,
            edit: VersionEdit::new(),
        })
    }

    pub fn level(&self) -> Level {
        self.level
    }

    /// The level this compaction writes to, the one below `level`.
    pub fn output_level(&self) -> Level {
        self.output_level
    }

    pub fn inputs(&self) -> &Inputs {
        &self.inputs
    }

    /// The smallest and largest user keys over all inputs: the span the output tables cover.
    pub fn input_span(&self) -> Option<(UserKeyBuf, UserKeyBuf)> {
        let mut files = self.inputs.level.iter().chain(&self.inputs.next);
        let first = files.next()?;
        let mut smallest = first.smallest.as_key().user_key();
        let mut largest = first.largest.as_key().user_key();
        for f in files {
            let (low, high) = (
                f.smallest.as_key().user_key(),
                f.largest.as_key().user_key(),
            );
            if self.icmp.user_compare(low, smallest).is_lt() {
                smallest = low;
            }
            if self.icmp.user_compare(high, largest).is_gt() {
                largest = high;
            }
        }
        Some((smallest.to_owned(), largest.to_owned()))
    }

    pub fn edit(&mut self) -> &mut VersionEdit {
        &mut self.edit
    }

    #[cfg(test)]
    pub fn into_edit(self) -> VersionEdit {
        self.edit
    }

    /// Takes the edit out, leaving an empty one, so the compaction can be shared while its edit
    /// is completed elsewhere.
    pub fn take_edit(&mut self) -> VersionEdit {
        std::mem::take(&mut self.edit)
    }

    /// Marks the current input files as deleted in the inner `VersionEdit`.
    #[cfg(test)]
    pub fn add_input_deletions(&mut self) {
        let mut edit = std::mem::take(&mut self.edit);
        self.add_input_deletions_to(&mut edit);
        self.edit = edit;
    }

    /// Marks the current input files as deleted in `edit`.
    pub fn add_input_deletions_to(&self, edit: &mut VersionEdit) {
        let inputs = [
            (self.level, &self.inputs.level),
            (self.output_level, &self.inputs.next),
        ];
        for (level, files) in inputs {
            for f in files {
                edit.delete_file(level, f.num);
            }
        }
    }

    pub fn is_trivial_move(&self) -> bool {
        if self.manual {
            return false;
        }

        self.inputs.level.len() == 1
            && self.inputs.next.is_empty()
            && total_size(self.grandparents.iter())
                <= max_grandparent_overlap_bytes(self.max_file_size)
    }
}

/// How far a compaction's output, written in key order, has advanced through the files of the
/// deeper levels.
#[derive(Default)]
pub struct OutputCursor {
    level_ixs: PerLevel<usize>,
    grandparent_ix: usize,
    overlapped_bytes: usize,
    seen_key: bool,
}

impl OutputCursor {
    /// Checks whether the given key may exist in levels higher than `c`'s level plus 2. I.e.,
    /// whether the levels for this compaction are the last ones to contain the key. Keys must be
    /// passed in increasing order.
    pub fn is_base_level_for(&mut self, c: &Compaction, k: UserKey<'_>) -> bool {
        let Some(grandparent_level) = c.output_level.next() else {
            return true;
        };
        for level in grandparent_level.and_below() {
            let files = &c.base_files[level];
            while let Some(f) = files.get(self.level_ixs[level]) {
                if c.cmp
                    .cmp(k.as_bytes(), f.largest.as_key().user_key().as_bytes())
                    <= Ordering::Equal
                {
                    if c.cmp
                        .cmp(k.as_bytes(), f.smallest.as_key().user_key().as_bytes())
                        >= Ordering::Equal
                    {
                        return false;
                    }
                    break;
                }
                self.level_ixs[level] += 1;
            }
        }
        true
    }

    /// Returns whether `c`'s current output file should end before `k`, so that it does not
    /// overlap too many grandparent bytes. Keys must be passed in increasing order.
    pub fn should_stop_before(&mut self, c: &Compaction, k: InternalKey<'_>) -> bool {
        while let Some(grandparent) = c.grandparents.get(self.grandparent_ix)
            && c.icmp.compare(k, grandparent.largest.as_key()) == Ordering::Greater
        {
            if self.seen_key {
                self.overlapped_bytes += grandparent.size;
            }
            self.grandparent_ix += 1;
        }
        self.seen_key = true;

        if self.overlapped_bytes > max_grandparent_overlap_bytes(c.max_file_size) {
            self.overlapped_bytes = 0;
            true
        } else {
            false
        }
    }
}

pub(crate) fn pick_compaction_in(
    opt: &Options,
    cmp: &InternalKeyCmp,
    current: &Version,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    seek: Option<&(FileMetaHandle, Level)>,
) -> Option<Compaction> {
    let (level, inputs) = {
        let (level, inputs) =
            if let Some((level, _)) = current.size_compaction.filter(|&(_, s)| s >= 1.0) {
                level.next()?;
                let first = current.files[level].iter().find(|f| {
                    compaction_ptrs[level].as_ref().is_none_or(|ptr| {
                        cmp.compare(f.largest.as_key(), ptr.as_key()) == Ordering::Greater
                    })
                });
                let first = first.or(current.files[level].first())?;
                (level, vec![first.clone()])
            } else if let Some((ftc, ftc_level)) = seek {
                (*ftc_level, vec![ftc.clone()])
            } else {
                return None;
            };

        if level == Level::ZERO {
            let (smallest, largest) = get_range(cmp, inputs.iter())?;
            let inputs =
                current.overlapping_inputs(level, Some(smallest.as_key()), Some(largest.as_key()));
            if inputs.is_empty() {
                return None;
            }
            (level, inputs)
        } else {
            (level, inputs)
        }
    };
    setup_other_inputs_in(opt, cmp, current, compaction_ptrs, level, inputs, false)
}

pub(crate) fn setup_other_inputs_in(
    opt: &Options,
    cmp: &InternalKeyCmp,
    current: &Version,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    level: Level,
    level_inputs: Vec<FileMetaHandle>,
    manual: bool,
) -> Option<Compaction> {
    let output_level = level.next()?;
    let mut inputs = Inputs {
        level: level_inputs,
        next: vec![],
    };

    add_boundary_inputs(cmp, &current.files[level], &mut inputs.level);
    let (mut smallest, mut largest) = get_range(cmp, inputs.level.iter())?;

    inputs.next = current.overlapping_inputs(
        output_level,
        Some(smallest.as_key()),
        Some(largest.as_key()),
    );
    add_boundary_inputs(cmp, &current.files[output_level], &mut inputs.next);

    let (mut allstart, mut alllimit) =
        get_range(cmp, inputs.level.iter().chain(inputs.next.iter()))?;

    if !inputs.next.is_empty() {
        let mut expanded0 =
            current.overlapping_inputs(level, Some(allstart.as_key()), Some(alllimit.as_key()));
        add_boundary_inputs(cmp, &current.files[level], &mut expanded0);
        let inputs1_size = total_size(inputs.next.iter());
        let expanded0_size = total_size(expanded0.iter());
        if expanded0.len() > inputs.level.len()
            && inputs1_size.saturating_add(expanded0_size) < opt.max_file_size.saturating_mul(25)
        {
            let (new_start, new_limit) = get_range(cmp, expanded0.iter())?;
            let mut expanded1 = current.overlapping_inputs(
                output_level,
                Some(new_start.as_key()),
                Some(new_limit.as_key()),
            );
            add_boundary_inputs(cmp, &current.files[output_level], &mut expanded1);
            if expanded1.len() == inputs.next.len() {
                tracing::debug!(
                    "Expanding inputs@{} {}+{} ({}+{} bytes) to {}+{} ({}+{} bytes)",
                    level,
                    inputs.level.len(),
                    inputs.next.len(),
                    total_size(inputs.level.iter()),
                    total_size(inputs.next.iter()),
                    expanded0.len(),
                    expanded1.len(),
                    total_size(expanded0.iter()),
                    total_size(expanded1.iter())
                );

                smallest = new_start;
                largest = new_limit;
                inputs.level = expanded0;
                inputs.next = expanded1;
                let (newallstart, newalllimit) =
                    get_range(cmp, inputs.level.iter().chain(inputs.next.iter()))?;
                allstart = newallstart;
                alllimit = newalllimit;
            }
        }
    }

    let grandparents = match output_level.next() {
        Some(grandparent_level) => current.overlapping_inputs(
            grandparent_level,
            Some(allstart.as_key()),
            Some(alllimit.as_key()),
        ),
        None => vec![],
    };

    tracing::debug!("Compacting @{} {:?} .. {:?}", level, smallest, largest);

    let mut compaction = Compaction::new(
        opt,
        current.files.clone(),
        level,
        inputs,
        grandparents,
        manual,
    )?;
    compaction
        .edit()
        .set_compact_pointer(level, largest.as_key());
    compaction_ptrs[level] = Some(largest);
    Some(compaction)
}

pub(crate) fn compact_range_in(
    opt: &Options,
    cmp: &InternalKeyCmp,
    current: &Version,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    level: Level,
    from: Option<InternalKey<'_>>,
    to: Option<InternalKey<'_>>,
) -> Option<Compaction> {
    let mut inputs = current.overlapping_inputs(level, from, to);
    if inputs.is_empty() {
        return None;
    }

    if level > Level::ZERO {
        let mut total = 0;
        let full = inputs.iter().position(|input| {
            total += input.size;
            total >= opt.max_file_size
        });
        if let Some(i) = full {
            inputs.truncate(i + 1);
        }
    }

    setup_other_inputs_in(opt, cmp, current, compaction_ptrs, level, inputs, true)
}

fn get_range<'a, I: Iterator<Item = &'a FileMetaHandle>>(
    c: &InternalKeyCmp,
    mut files: I,
) -> Option<(InternalKeyBuf, InternalKeyBuf)> {
    let first = files.next()?;
    let mut smallest = &first.smallest;
    let mut largest = &first.largest;
    for f in files {
        if c.compare(f.smallest.as_key(), smallest.as_key()) == Ordering::Less {
            smallest = &f.smallest;
        }
        if c.compare(f.largest.as_key(), largest.as_key()) == Ordering::Greater {
            largest = &f.largest;
        }
    }
    Some((smallest.clone(), largest.clone()))
}

fn find_largest_key(icmp: &InternalKeyCmp, files: &[FileMetaHandle]) -> Option<InternalKeyBuf> {
    let mut largest: Option<InternalKeyBuf> = None;
    for f in files {
        match largest {
            None => largest = Some(f.largest.clone()),
            Some(ref l) if icmp.compare(f.largest.as_key(), l.as_key()) == Ordering::Greater => {
                largest = Some(f.largest.clone());
            }
            _ => {}
        }
    }
    largest
}

fn find_smallest_boundary_file(
    icmp: &InternalKeyCmp,
    level_files: &[FileMetaHandle],
    largest_key: InternalKey<'_>,
) -> Option<FileMetaHandle> {
    let largest_user_key = largest_key.user_key();
    let mut smallest_boundary_file: Option<FileMetaHandle> = None;
    for f in level_files {
        let smallest = &f.smallest;
        if icmp.compare(smallest.as_key(), largest_key) == Ordering::Greater
            && icmp.user_compare(smallest.as_key().user_key(), largest_user_key) == Ordering::Equal
        {
            let is_smaller = match smallest_boundary_file {
                None => true,
                Some(ref cur) => {
                    icmp.compare(smallest.as_key(), cur.smallest.as_key()) == Ordering::Less
                }
            };
            if is_smaller {
                smallest_boundary_file = Some(f.clone());
            }
        }
    }
    smallest_boundary_file
}

fn add_boundary_inputs(
    icmp: &InternalKeyCmp,
    level_files: &[FileMetaHandle],
    compaction_files: &mut Vec<FileMetaHandle>,
) {
    let Some(mut largest_key) = find_largest_key(icmp, compaction_files) else {
        return;
    };

    while let Some(boundary) = find_smallest_boundary_file(icmp, level_files, largest_key.as_key())
    {
        largest_key = boundary.largest.clone();
        compaction_files.push(boundary);
    }
}

#[cfg(test)]
mod tests;
