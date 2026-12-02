use crate::options::Options;
use crate::util::cmp::{Comparator, InternalKeyCmp};
use crate::util::key_types::{InternalKey, InternalKeyBuf, UserKey};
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
    /// The files below `output_level` that the inputs overlap.
    grandparents: Vec<FileMetaHandle>,
    edit: VersionEdit,
}

impl Compaction {
    /// Plans a compaction of `inputs` from `level` of `input_version` into the level below.
    /// `level` must not be the last level.
    // Note: opt.cmp should be the user-supplied or default comparator (not an InternalKeyCmp).
    pub fn new(
        opt: &Options,
        base_files: PerLevel<Vec<FileMetaHandle>>,
        level: Level,
        inputs: Inputs,
        grandparents: Vec<FileMetaHandle>,
        manual: bool,
    ) -> Compaction {
        Compaction {
            level,
            output_level: level
                .next()
                .expect("a compaction never starts at the last level"),
            max_file_size: opt.max_file_size,
            base_files,
            cmp: opt.cmp.clone(),
            icmp: InternalKeyCmp(opt.cmp.clone()),
            manual,
            inputs,
            grandparents,
            edit: VersionEdit::new(),
        }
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

    pub fn edit(&mut self) -> &mut VersionEdit {
        &mut self.edit
    }

    pub fn into_edit(self) -> VersionEdit {
        self.edit
    }

    /// Marks the current input files as deleted in the inner `VersionEdit`.
    pub fn add_input_deletions(&mut self) {
        let inputs = [
            (self.level, &self.inputs.level),
            (self.output_level, &self.inputs.next),
        ];
        for (level, files) in inputs {
            for f in files {
                self.edit.delete_file(level, f.num);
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
    /// Per level, the first file of the input version that the current key may lie in.
    level_ixs: PerLevel<usize>,
    grandparent_ix: usize,
    /// Bytes of the grandparents that the current output file overlaps.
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
            while self.level_ixs[level] < files.len() {
                let f = &files[self.level_ixs[level]];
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
        let grandparents = &c.grandparents;
        while self.grandparent_ix < grandparents.len()
            && c.icmp
                .compare(k, grandparents[self.grandparent_ix].largest.as_key())
                == Ordering::Greater
        {
            if self.seen_key {
                self.overlapped_bytes += grandparents[self.grandparent_ix].size;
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
        // Size compaction?
        let (level, inputs) =
            if let Some((level, _)) = current.size_compaction.filter(|&(_, s)| s >= 1.0) {
                assert!(level.next().is_some());
                let first = current.files[level].iter().find(|f| {
                    compaction_ptrs[level].as_ref().is_none_or(|ptr| {
                        cmp.compare(f.largest.as_key(), ptr.as_key()) == Ordering::Greater
                    })
                });
                let first = first.unwrap_or(&current.files[level][0]);
                (level, vec![first.clone()])
            } else if let Some((ftc, ftc_level)) = seek {
                // Seek compaction?
                (*ftc_level, vec![ftc.clone()])
            } else {
                return None;
            };

        if level == Level::ZERO {
            let (smallest, largest) = get_range(cmp, inputs.iter());
            let inputs =
                current.overlapping_inputs(level, Some(smallest.as_key()), Some(largest.as_key()));
            assert!(!inputs.is_empty());
            (level, inputs)
        } else {
            (level, inputs)
        }
    };
    Some(setup_other_inputs_in(
        opt,
        cmp,
        current,
        compaction_ptrs,
        level,
        inputs,
        false,
    ))
}

pub(crate) fn setup_other_inputs_in(
    opt: &Options,
    cmp: &InternalKeyCmp,
    current: &Version,
    compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    level: Level,
    level_inputs: Vec<FileMetaHandle>,
    manual: bool,
) -> Compaction {
    let output_level = level
        .next()
        .expect("a compaction never starts at the last level");
    let mut inputs = Inputs {
        level: level_inputs,
        next: vec![],
    };

    // issue-320 fix: pull in files at `level` that share a user key with the boundary of
    // `inputs.level`. Without this, compaction can drop a newer entry of a user key while an
    // older same-user-key entry survives in a lower level, resurfacing stale/deleted keys.
    add_boundary_inputs(cmp, &current.files[level], &mut inputs.level);
    let (mut smallest, mut largest) = get_range(cmp, inputs.level.iter());

    // Set up level+1 inputs.
    inputs.next = current.overlapping_inputs(
        output_level,
        Some(smallest.as_key()),
        Some(largest.as_key()),
    );
    add_boundary_inputs(cmp, &current.files[output_level], &mut inputs.next);

    let (mut allstart, mut alllimit) =
        get_range(cmp, inputs.level.iter().chain(inputs.next.iter()));

    // Check if we can add more inputs in the current level without having to compact more
    // inputs from level+1.
    if !inputs.next.is_empty() {
        let mut expanded0 =
            current.overlapping_inputs(level, Some(allstart.as_key()), Some(alllimit.as_key()));
        add_boundary_inputs(cmp, &current.files[level], &mut expanded0);
        let inputs1_size = total_size(inputs.next.iter());
        let expanded0_size = total_size(expanded0.iter());
        // ...if we picked up more files in the current level, and the total size is acceptable
        if expanded0.len() > inputs.level.len()
            && (inputs1_size + expanded0_size) < 25 * opt.max_file_size
        {
            let (new_start, new_limit) = get_range(cmp, expanded0.iter());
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
                    get_range(cmp, inputs.level.iter().chain(inputs.next.iter()));
                allstart = newallstart;
                alllimit = newalllimit;
            }
        }
    }

    // Set the list of grandparent (l+2) inputs to the files overlapped by the current overall
    // range.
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
    );
    compaction
        .edit()
        .set_compact_pointer(level, largest.as_key());
    compaction_ptrs[level] = Some(largest);
    compaction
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
        for i in 0..inputs.len() {
            total += inputs[i].size;
            if total >= opt.max_file_size {
                inputs.truncate(i + 1);
                break;
            }
        }
    }

    Some(setup_other_inputs_in(
        opt,
        cmp,
        current,
        compaction_ptrs,
        level,
        inputs,
        true,
    ))
}

/// Returns the smallest lower bound and the largest upper bound of `files`.
fn get_range<'a, I: Iterator<Item = &'a FileMetaHandle>>(
    c: &InternalKeyCmp,
    files: I,
) -> (InternalKeyBuf, InternalKeyBuf) {
    let mut smallest = None;
    let mut largest = None;
    for f in files {
        if smallest.is_none() {
            smallest = Some(f.smallest.clone());
        }
        if largest.is_none() {
            largest = Some(f.largest.clone());
        }
        if c.compare(f.smallest.as_key(), smallest.as_ref().unwrap().as_key()) == Ordering::Less {
            smallest = Some(f.smallest.clone());
        }
        if c.compare(f.largest.as_key(), largest.as_ref().unwrap().as_key()) == Ordering::Greater {
            largest = Some(f.largest.clone());
        }
    }
    (smallest.unwrap(), largest.unwrap())
}

/// Returns the largest internal key (in `icmp` order) among `files`, or None if
/// `files` is empty.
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

/// Finds the file `b2=(l2, u2)` in `level_files` with the smallest boundary `l2` such that
/// `l2 > largest_key` and `user_key(l2) == user_key(largest_key)`.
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

/// Extends `compaction_files` with "boundary" files from `level_files`: files
/// that share a user key with the largest key of `compaction_files`.
///
/// NOTE: a user key can be split across two files at the same level when its versions straddle a
/// snapshot boundary. Without pulling in the boundary file, a compaction could move only part of
/// that user key's versions, leaving files whose key ranges overlap and violating the invariant
/// that files within a level (other than level 0) have disjoint key ranges.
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
mod tests {
    use super::*;
    use crate::options;
    use crate::util::key_types::ValueType;
    use crate::util::types::{FileNum, SequenceNumber};
    use crate::versions::Versions;
    use crate::versions::files::NewFile;

    const MIB: usize = 1 << 20;

    fn sized(num: u64, smallest: &[u8], largest: &[u8], size: usize) -> NewFile {
        NewFile {
            num: FileNum::of(num),
            size,
            smallest: InternalKeyBuf::new(smallest, SequenceNumber::of(5), ValueType::TypeValue),
            largest: InternalKeyBuf::new(largest, SequenceNumber::of(1), ValueType::TypeValue),
        }
    }

    fn database(opt: &Options, files: &[(usize, NewFile)]) -> Versions {
        let mut versions = Versions::new(opt);
        let mut edit = VersionEdit::new();
        for (level, file) in files {
            versions.mark_file_number_used(file.num).unwrap();
            edit.add_file(Level::of(*level), file.clone());
        }
        let staged = versions.stage(edit).unwrap();
        versions.install(staged);
        versions
    }

    fn numbers(files: &[FileMetaHandle]) -> Vec<u64> {
        files.iter().map(|f| f.num.get()).collect()
    }

    fn small_files() -> Options {
        options::for_test().max_file_size(1000)
    }

    fn key(user: &[u8]) -> InternalKeyBuf {
        InternalKeyBuf::new(user, SequenceNumber::of(7), ValueType::TypeValue)
    }

    #[test]
    fn test_nothing_is_picked_for_a_database_under_every_limit() {
        let mut versions = database(
            &options::for_test(),
            &[
                (0, sized(3, b"a", b"f", 100)),
                (1, sized(4, b"a", b"f", MIB)),
            ],
        );
        assert!(!versions.needs_compaction());
        assert!(versions.pick_compaction().is_none());
    }

    #[test]
    fn test_enough_level_zero_files_trigger_a_compaction_of_every_overlapping_one() {
        let mut files: Vec<(usize, NewFile)> = Vec::new();
        for (num, (low, high)) in [(b"a", b"c"), (b"b", b"e"), (b"d", b"g"), (b"f", b"h")]
            .iter()
            .enumerate()
        {
            files.push((0, sized(10 + num as u64, *low, *high, 100)));
        }
        files.push((0, sized(20, b"x", b"z", 100)));
        files.push((1, sized(30, b"b", b"e", 100)));
        let mut versions = database(&options::for_test(), &files);
        assert!(versions.needs_compaction());
        let picked = versions.pick_compaction().unwrap();
        assert_eq!(picked.level(), Level::ZERO);
        assert_eq!(picked.output_level(), Level::of(1));
        let mut level = numbers(&picked.inputs().level);
        level.sort_unstable();
        assert_eq!(level, [10, 11, 12, 13]);
        assert_eq!(numbers(&picked.inputs().next), [30]);
    }

    #[test]
    fn test_a_size_compaction_picks_the_file_after_the_previous_compact_pointer() {
        let mut versions = database(
            &options::for_test(),
            &[
                (1, sized(3, b"a", b"c", 6 * MIB)),
                (1, sized(4, b"d", b"f", 6 * MIB)),
                (1, sized(5, b"g", b"i", 6 * MIB)),
            ],
        );
        let mut picked = Vec::new();
        for _ in 0..4 {
            picked.push(numbers(&versions.pick_compaction().unwrap().inputs().level));
        }
        assert_eq!(picked, [[3], [4], [5], [3]]);
    }

    #[test]
    fn test_a_size_compaction_picks_the_level_with_the_highest_score() {
        let mut versions = database(
            &options::for_test(),
            &[
                (1, sized(3, b"a", b"c", 11 * MIB)),
                (2, sized(4, b"a", b"c", 500 * MIB)),
            ],
        );
        let picked = versions.pick_compaction().unwrap();
        assert_eq!(picked.level(), Level::of(2));
    }

    #[test]
    fn test_a_size_compaction_pulls_in_the_overlapping_files_of_the_next_level() {
        let mut versions = database(
            &options::for_test(),
            &[
                (1, sized(3, b"c", b"h", 11 * MIB)),
                (2, sized(4, b"a", b"d", 100)),
                (2, sized(5, b"e", b"f", 100)),
                (2, sized(6, b"x", b"z", 100)),
            ],
        );
        let picked = versions.pick_compaction().unwrap();
        assert_eq!(numbers(&picked.inputs().level), [3]);
        assert_eq!(numbers(&picked.inputs().next), [4, 5]);
        assert!(!picked.is_trivial_move());
    }

    #[test]
    fn test_a_seek_compaction_picks_the_charged_file_and_nothing_else() {
        let mut versions = database(
            &options::for_test(),
            &[
                (1, sized(3, b"a", b"c", 100)),
                (1, sized(4, b"d", b"f", 100)),
                (2, sized(5, b"e", b"g", 100)),
            ],
        );
        let handle = versions.current().files[Level::of(1)][1].clone();
        for _ in 1..handle.allowed_seeks {
            assert!(!versions.charge_seek(&handle, Level::of(1)));
        }
        assert!(versions.pick_compaction().is_none());
        assert!(versions.charge_seek(&handle, Level::of(1)));
        let picked = versions.pick_compaction().unwrap();
        assert_eq!(picked.level(), Level::of(1));
        assert_eq!(numbers(&picked.inputs().level), [4]);
        assert_eq!(numbers(&picked.inputs().next), [5]);
    }

    #[test]
    fn test_a_size_compaction_wins_over_a_seek_candidate() {
        let mut versions = database(
            &options::for_test(),
            &[
                (1, sized(3, b"a", b"c", 100)),
                (2, sized(4, b"a", b"c", 500 * MIB)),
            ],
        );
        let handle = versions.current().files[Level::of(1)][0].clone();
        for _ in 0..handle.allowed_seeks {
            versions.charge_seek(&handle, Level::of(1));
        }
        let picked = versions.pick_compaction().unwrap();
        assert_eq!(picked.level(), Level::of(2));
    }

    #[test]
    fn test_the_input_deletions_remove_both_levels_when_the_edit_is_installed() {
        let mut versions = database(
            &options::for_test(),
            &[
                (1, sized(3, b"a", b"c", 11 * MIB)),
                (2, sized(4, b"b", b"d", 100)),
                (2, sized(5, b"x", b"z", 100)),
            ],
        );
        let mut picked = versions.pick_compaction().unwrap();
        picked.add_input_deletions();
        let staged = versions.stage(picked.into_edit()).unwrap();
        versions.install(staged);
        assert!(versions.current().files[Level::of(1)].is_empty());
        assert_eq!(numbers(&versions.current().files[Level::of(2)]), [5]);
    }

    #[test]
    fn test_a_single_file_without_overlap_is_a_trivial_move_unless_grandparents_are_large() {
        let opt = small_files();
        let mut light = database(
            &opt,
            &[
                (1, sized(3, b"a", b"c", 11 * MIB)),
                (3, sized(4, b"a", b"c", 9000)),
            ],
        );
        assert!(light.pick_compaction().unwrap().is_trivial_move());

        let mut heavy = database(
            &opt,
            &[
                (1, sized(3, b"a", b"c", 11 * MIB)),
                (3, sized(4, b"a", b"b", 6000)),
                (3, sized(5, b"c", b"d", 6000)),
            ],
        );
        assert!(!heavy.pick_compaction().unwrap().is_trivial_move());
    }

    #[test]
    fn test_a_manual_compaction_is_never_a_trivial_move() {
        let mut versions = database(&options::for_test(), &[(1, sized(3, b"a", b"c", 100))]);
        let picked = versions.compact_range(Level::of(1), None, None).unwrap();
        assert!(!picked.is_trivial_move());
    }

    #[test]
    fn test_compacting_a_range_with_no_overlap_picks_nothing() {
        let mut versions = database(&options::for_test(), &[(1, sized(3, b"a", b"c", 100))]);
        let from = key(b"x");
        let to = key(b"z");
        assert!(
            versions
                .compact_range(Level::of(1), Some(from.as_key()), Some(to.as_key()))
                .is_none()
        );
    }

    #[test]
    fn test_compacting_a_range_below_level_zero_stops_at_one_output_file_of_input() {
        let opt = small_files();
        let files = [
            sized(3, b"a", b"b", 600),
            sized(4, b"c", b"d", 600),
            sized(5, b"e", b"f", 600),
        ];
        let below: Vec<_> = files.iter().cloned().map(|f| (1, f)).collect();
        let mut versions = database(&opt, &below);
        let picked = versions.compact_range(Level::of(1), None, None).unwrap();
        assert_eq!(numbers(&picked.inputs().level), [3, 4]);

        let zero: Vec<_> = files.iter().cloned().map(|f| (0, f)).collect();
        let mut versions = database(&opt, &zero);
        let picked = versions.compact_range(Level::ZERO, None, None).unwrap();
        assert_eq!(numbers(&picked.inputs().level), [3, 4, 5]);
    }

    #[test]
    fn test_a_file_sharing_a_user_key_with_the_boundary_joins_the_inputs() {
        let mut newer = sized(3, b"a", b"m", 11 * MIB);
        newer.largest = InternalKeyBuf::new(b"m", SequenceNumber::of(9), ValueType::TypeValue);
        let mut older = sized(4, b"m", b"z", 100);
        older.smallest = InternalKeyBuf::new(b"m", SequenceNumber::of(4), ValueType::TypeValue);
        let mut versions = database(&options::for_test(), &[(1, newer), (1, older)]);
        let picked = versions.pick_compaction().unwrap();
        assert_eq!(numbers(&picked.inputs().level), [3, 4]);
    }

    #[test]
    fn test_the_output_stops_before_a_key_once_the_grandparent_overlap_is_too_large() {
        let mut versions = database(
            &small_files(),
            &[
                (1, sized(3, b"a", b"z", 11 * MIB)),
                (3, sized(4, b"a", b"c", 6000)),
                (3, sized(5, b"d", b"f", 6000)),
                (3, sized(6, b"g", b"i", 6000)),
            ],
        );
        let picked = versions.pick_compaction().unwrap();
        let mut cursor = OutputCursor::default();
        let stops: Vec<bool> = [b"a", b"b", b"e", b"h", b"i", b"j"]
            .iter()
            .map(|user| cursor.should_stop_before(&picked, key(*user).as_key()))
            .collect();
        assert_eq!(stops, [false, false, false, true, false, false]);
    }

    #[test]
    fn test_a_key_is_in_the_base_level_unless_a_deeper_file_may_hold_it() {
        let mut versions = database(
            &options::for_test(),
            &[
                (1, sized(3, b"a", b"z", 11 * MIB)),
                (3, sized(4, b"f", b"k", 100)),
                (5, sized(5, b"p", b"r", 100)),
            ],
        );
        let picked = versions.pick_compaction().unwrap();
        let mut cursor = OutputCursor::default();
        let mut base = |user: &[u8]| cursor.is_base_level_for(&picked, UserKey::from_bytes(user));
        assert!(base(b"a"));
        assert!(!base(b"g"));
        assert!(base(b"m"));
        assert!(!base(b"q"));
        assert!(base(b"s"));
    }

    #[test]
    fn test_a_compaction_into_the_last_level_has_no_grandparents_and_every_key_is_base() {
        let mut versions = database(
            &options::for_test(),
            &[(5, sized(3, b"a", b"z", 100_000 * MIB))],
        );
        let picked = versions.pick_compaction().unwrap();
        assert_eq!(picked.output_level(), Level::of(6));
        let mut cursor = OutputCursor::default();
        assert!(cursor.is_base_level_for(&picked, UserKey::from_bytes(b"m")));
    }
}
