use super::*;
use crate::options;
use crate::options::Options;
use crate::util::key_types::ValueType;
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::Versions;
use crate::versions::files::NewFile;

const MIB: usize = 1 << 20;

fn sized(num: u64, smallest: &[u8], largest: &[u8], size: usize) -> NewFile {
    NewFile {
        num: FileNum::of(num),
        size,
        smallest: InternalKeyBuf::new(smallest, SequenceNumber::of(5), ValueType::Value),
        largest: InternalKeyBuf::new(largest, SequenceNumber::of(1), ValueType::Value),
    }
}

fn database(opt: &Options, files: &[(usize, NewFile)]) -> Versions {
    let mut versions = Versions::new(opt.level_options());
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
    InternalKeyBuf::new(user, SequenceNumber::of(7), ValueType::Value)
}

fn stretch<'a>(from: Option<InternalKey<'a>>, to: Option<InternalKey<'a>>) -> Stretch<'a> {
    Stretch {
        from,
        to,
        pieces: usize::MAX,
    }
}

#[test]
fn nothing_is_picked_for_a_database_under_every_limit() {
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
fn enough_level_zero_files_trigger_a_compaction_of_every_overlapping_one() {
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
fn a_size_compaction_picks_the_file_after_the_previous_compact_pointer() {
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
fn a_size_compaction_picks_the_level_with_the_highest_score() {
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
fn a_size_compaction_pulls_in_the_overlapping_files_of_the_next_level() {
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
fn a_seek_compaction_picks_the_charged_file_and_nothing_else() {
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
fn a_size_compaction_wins_over_a_seek_candidate() {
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
fn the_input_deletions_remove_both_levels_when_the_edit_is_installed() {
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
fn a_single_file_without_overlap_is_a_trivial_move_unless_grandparents_are_large() {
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
fn a_manual_compaction_is_never_a_trivial_move() {
    let mut versions = database(&options::for_test(), &[(1, sized(3, b"a", b"c", 100))]);
    let picked = versions
        .compact_range(Level::of(1), stretch(None, None))
        .unwrap();
    assert!(!picked.is_trivial_move());
}

#[test]
fn compacting_a_range_with_no_overlap_picks_nothing() {
    let mut versions = database(&options::for_test(), &[(1, sized(3, b"a", b"c", 100))]);
    let from = key(b"x");
    let to = key(b"z");
    assert!(
        versions
            .compact_range(
                Level::of(1),
                stretch(Some(from.as_key()), Some(to.as_key()))
            )
            .is_none()
    );
}

#[test]
fn compacting_a_range_below_level_zero_stops_at_one_output_file_of_input() {
    let opt = small_files();
    let files = [
        sized(3, b"a", b"b", 600),
        sized(4, b"c", b"d", 600),
        sized(5, b"e", b"f", 600),
    ];
    let below: Vec<_> = files.iter().cloned().map(|f| (1, f)).collect();
    let mut versions = database(&opt, &below);
    let picked = versions
        .compact_range(Level::of(1), stretch(None, None))
        .unwrap();
    assert_eq!(numbers(&picked.inputs().level), [3, 4]);

    let zero: Vec<_> = files.iter().cloned().map(|f| (0, f)).collect();
    let mut versions = database(&opt, &zero);
    let picked = versions
        .compact_range(Level::ZERO, stretch(None, None))
        .unwrap();
    assert_eq!(numbers(&picked.inputs().level), [3, 4, 5]);
}

#[test]
fn a_file_sharing_a_user_key_with_the_boundary_joins_the_inputs() {
    let mut newer = sized(3, b"a", b"m", 11 * MIB);
    newer.largest = InternalKeyBuf::new(b"m", SequenceNumber::of(9), ValueType::Value);
    let mut older = sized(4, b"m", b"z", 100);
    older.smallest = InternalKeyBuf::new(b"m", SequenceNumber::of(4), ValueType::Value);
    let mut versions = database(&options::for_test(), &[(1, newer), (1, older)]);
    let picked = versions.pick_compaction().unwrap();
    assert_eq!(numbers(&picked.inputs().level), [3, 4]);
}

#[test]
fn the_output_stops_before_a_key_once_the_grandparent_overlap_is_too_large() {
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
    let mut cursor = OutputSplitter::default();
    let stops: Vec<bool> = [b"a", b"b", b"e", b"h", b"i", b"j"]
        .iter()
        .map(|user| cursor.should_stop_before(&picked, key(*user).as_key()))
        .collect();
    assert_eq!(stops, [false, false, false, true, false, false]);
}

#[test]
fn a_key_is_in_the_base_level_unless_a_deeper_file_may_hold_it() {
    let mut versions = database(
        &options::for_test(),
        &[
            (1, sized(3, b"a", b"z", 11 * MIB)),
            (3, sized(4, b"f", b"k", 100)),
            (5, sized(5, b"p", b"r", 100)),
        ],
    );
    let picked = versions.pick_compaction().unwrap();
    let mut cursor = OutputSplitter::default();
    let mut base = |user: &[u8]| cursor.is_base_level_for(&picked, UserKey::from(user));
    assert!(base(b"a"));
    assert!(!base(b"g"));
    assert!(base(b"m"));
    assert!(!base(b"q"));
    assert!(base(b"s"));
}

#[test]
fn a_compaction_into_the_last_level_has_no_grandparents_and_every_key_is_base() {
    let mut versions = database(
        &options::for_test(),
        &[(5, sized(3, b"a", b"z", 100_000 * MIB))],
    );
    let picked = versions.pick_compaction().unwrap();
    assert_eq!(picked.output_level(), Level::of(6));
    let mut cursor = OutputSplitter::default();
    assert!(cursor.is_base_level_for(&picked, UserKey::from(b"m")));
}

fn inputs_after_widening(next_size: usize) -> Vec<u64> {
    let mut versions = database(
        &small_files(),
        &[
            (1, sized(3, b"a", b"c", 10_000)),
            (1, sized(4, b"d", b"f", 9_000)),
            (2, sized(5, b"b", b"e", next_size)),
        ],
    );
    let picked = versions
        .compact_range(Level::of(1), stretch(None, None))
        .unwrap();
    numbers(&picked.inputs().level)
}

#[test]
fn inputs_are_widened_only_while_the_combined_size_stays_under_the_limit() {
    assert_eq!(inputs_after_widening(5_999), [3, 4]);
    assert_eq!(inputs_after_widening(6_000), [3]);
    assert_eq!(inputs_after_widening(6_001), [3]);
}
