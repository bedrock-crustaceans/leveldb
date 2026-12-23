use super::*;
use crate::options;

use crate::versions::files::NewFile;
use crate::versions::level::Level;
use crate::versions::test_util::manifest_file as file;

#[test]
fn versions_stage_install_and_recover_round_trip() {
    let opt = options::for_test();
    let mut versions = Versions::new(opt.level_options());
    let manifest = versions.reserve_manifest_number().unwrap();
    assert_eq!(manifest, FileNum::of(2));

    let mut records = vec![versions.snapshot_record()];

    let mut edit = VersionEdit::new();
    edit.add_file(Level::ZERO, file(7, b"a", b"f"));
    versions.mark_file_number_used(FileNum::of(7)).unwrap();
    versions.advance_last_sequence(9).unwrap();
    let staged = versions.stage(edit).unwrap();
    records.push(staged.record().to_vec());
    versions.install(staged);

    let mut edit = VersionEdit::new();
    edit.add_file(Level::of(1), file(8, b"g", b"k"));
    edit.delete_file(Level::ZERO, FileNum::of(7));
    versions.mark_file_number_used(FileNum::of(8)).unwrap();
    let staged = versions.stage(edit).unwrap();
    records.push(staged.record().to_vec());
    versions.install(staged);

    assert_eq!(versions.current().files[Level::ZERO].len(), 0);
    assert_eq!(versions.current().files[Level::of(1)].len(), 1);

    let mut recovery = Recovery::new(opt.level_options());
    for record in &records {
        recovery.feed(record).unwrap();
    }
    let recovered = recovery.finish().unwrap();
    assert_eq!(recovered.last_sequence(), versions.last_sequence());
    assert_eq!(
        recovered.next_file_number(),
        versions.next_file_number().next().unwrap()
    );
    assert_eq!(recovered.manifest_number(), versions.next_file_number());
    assert_eq!(recovered.current().files[Level::of(1)].len(), 1);
    assert_eq!(
        recovered.current().files[Level::of(1)][0].num,
        FileNum::of(8)
    );
}

#[test]
fn recovery_does_not_reuse_the_log_number_when_next_file_is_stale() {
    let opt = options::for_test();
    let mut recovery = Recovery::new(opt.level_options());
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.name());
    edit.set_log_num(Some(FileNum::of(10)));
    edit.set_next_file(FileNum::of(5));
    edit.set_last_seq(SequenceNumber::ZERO);
    recovery.feed(&edit.encode()).unwrap();
    let mut recovered = recovery.finish().unwrap();
    assert_eq!(recovered.new_file_number().unwrap(), FileNum::of(11));
}

#[test]
fn recovery_rejects_a_file_with_smallest_above_largest() {
    let opt = options::for_test();
    let mut recovery = Recovery::new(opt.level_options());
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.name());
    edit.set_log_num(None);
    edit.set_next_file(FileNum::of(9));
    edit.set_last_seq(SequenceNumber::ZERO);
    edit.add_file(Level::of(1), file(7, b"z", b"a"));
    recovery.feed(&edit.encode()).unwrap();
    assert_eq!(
        recovery.finish().err().map(|e| e.kind()),
        Some(ErrorKind::Corruption)
    );
}

#[test]
fn recovery_drops_only_the_deleted_files() {
    let opt = options::for_test();
    let mut recovery = Recovery::new(opt.level_options());
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.name());
    edit.set_log_num(None);
    edit.set_next_file(FileNum::of(20));
    edit.set_last_seq(SequenceNumber::ZERO);
    edit.add_file(Level::of(1), file(7, b"a", b"f"));
    edit.add_file(Level::of(1), file(8, b"g", b"k"));
    recovery.feed(&edit.encode()).unwrap();
    let mut edit = VersionEdit::new();
    edit.delete_file(Level::of(1), FileNum::of(7));
    recovery.feed(&edit.encode()).unwrap();
    let recovered = recovery.finish().unwrap();
    let files = &recovered.current().files[Level::of(1)];
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].num, FileNum::of(8));
}

#[test]
fn recovery_requires_the_meta_entries() {
    let opt = options::for_test();
    let mut recovery = Recovery::new(opt.level_options());
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.name());
    recovery.feed(&edit.encode()).unwrap();
    assert_eq!(
        recovery.finish().err().map(|e| e.kind()),
        Some(ErrorKind::Corruption)
    );
}

#[test]
fn recovery_rejects_a_different_comparator() {
    let opt = options::for_test();
    let mut recovery = Recovery::new(opt.level_options());
    let mut edit = VersionEdit::new();
    edit.set_comparator_name("some.other.comparator");
    assert_eq!(
        recovery.feed(&edit.encode()).err().map(|e| e.kind()),
        Some(ErrorKind::ComparatorMismatch)
    );
}

fn install_files(versions: &mut Versions, files: &[(Level, NewFile)]) {
    let mut edit = VersionEdit::new();
    for (level, f) in files {
        versions.mark_file_number_used(f.num).unwrap();
        edit.add_file(*level, f.clone());
    }
    let staged = versions.stage(edit).unwrap();
    versions.install(staged);
}

fn sample(versions: &Versions, user_key: &[u8]) -> Option<(FileMetaHandle, Level)> {
    let key = crate::util::key_types::LookupKey::new(user_key, SequenceNumber::MAX);
    versions.current().sample_read(key.internal_key())
}

#[test]
fn sample_read_charges_only_keys_spanning_several_files() {
    let mut versions = Versions::new(options::for_test().level_options());
    install_files(
        &mut versions,
        &[
            (Level::ZERO, file(7, b"a", b"f")),
            (Level::of(1), file(8, b"a", b"k")),
        ],
    );

    let (first, level) = sample(&versions, b"c").unwrap();
    assert_eq!((first.num, level), (FileNum::of(7), Level::ZERO));
    assert!(sample(&versions, b"h").is_none());
}

#[test]
fn charge_seek_marks_a_candidate_exactly_at_the_budget() {
    let mut versions = Versions::new(options::for_test().level_options());
    install_files(&mut versions, &[(Level::of(1), file(9, b"a", b"z"))]);
    let handle = versions.current().files[Level::of(1)][0].clone();

    for _ in 1..handle.allowed_seeks {
        assert!(!versions.charge_seek(&handle, Level::of(1)));
        assert!(!versions.needs_compaction());
    }
    assert!(versions.charge_seek(&handle, Level::of(1)));
    assert!(versions.needs_compaction());
    assert!(!versions.charge_seek(&handle, Level::of(1)));
}

#[test]
fn install_drops_the_charges_and_candidate_of_a_moved_file() {
    let mut versions = Versions::new(options::for_test().level_options());
    install_files(&mut versions, &[(Level::of(1), file(9, b"a", b"z"))]);
    let handle = versions.current().files[Level::of(1)][0].clone();
    for _ in 0..handle.allowed_seeks {
        versions.charge_seek(&handle, Level::of(1));
    }
    assert!(versions.needs_compaction());

    let mut edit = VersionEdit::new();
    edit.delete_file(Level::of(1), FileNum::of(9));
    edit.add_file(Level::of(2), file(9, b"a", b"z"));
    let staged = versions.stage(edit).unwrap();
    versions.install(staged);

    assert!(!versions.needs_compaction());
    assert!(versions.seeks_charged.is_empty());
    assert!(!versions.charge_seek(&handle, Level::of(1)));
    assert!(!versions.needs_compaction());
}

fn recovery_error(edits: impl FnOnce(&mut VersionEdit)) -> Error {
    let opt = options::for_test();
    let mut recovery = Recovery::new(opt.level_options());
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.name());
    edits(&mut edit);
    recovery.feed(&edit.encode()).unwrap();
    recovery.finish().err().unwrap()
}

#[test]
fn recovery_names_the_first_missing_meta_entry() {
    let e = recovery_error(|_| {});
    assert!(e.message().contains("meta-lognumber"), "{e}");

    let e = recovery_error(|edit| edit.set_log_num(Some(FileNum::of(3))));
    assert_eq!(e.kind(), ErrorKind::Corruption);
    assert!(e.message().contains("meta-next-file"), "{e}");

    let e = recovery_error(|edit| {
        edit.set_log_num(Some(FileNum::of(3)));
        edit.set_next_file(FileNum::of(9));
    });
    assert_eq!(e.kind(), ErrorKind::Corruption);
    assert!(e.message().contains("last-sequence"), "{e}");
}

#[test]
fn recovery_marks_the_recorded_log_numbers_as_used() {
    let opt = options::for_test();
    let mut recovery = Recovery::new(opt.level_options());
    let mut edit = VersionEdit::new();
    edit.set_comparator_name(opt.cmp.name());
    edit.set_log_num(Some(FileNum::of(12)));
    edit.set_prev_log_num(Some(FileNum::of(15)));
    edit.set_next_file(FileNum::of(4));
    edit.set_last_seq(SequenceNumber::of(7));
    recovery.feed(&edit.encode()).unwrap();
    let mut versions = recovery.finish().unwrap();
    assert!(versions.new_file_number().unwrap().get() > 15);
}

fn versions_with_log(log: u64) -> Versions {
    let mut versions = Versions::new(options::for_test().level_options());
    versions.mark_file_number_used(FileNum::of(log)).unwrap();
    let mut edit = VersionEdit::new();
    edit.set_log_num(Some(FileNum::of(log)));
    let staged = versions.stage(edit).unwrap();
    versions.install(staged);
    versions
}

#[test]
fn stage_rejects_a_log_number_below_the_live_one() {
    let mut versions = versions_with_log(5);
    let mut edit = VersionEdit::new();
    edit.set_log_num(Some(FileNum::of(3)));
    assert_eq!(
        versions.stage(edit).err().map(|e| e.kind()),
        Some(ErrorKind::Internal)
    );
}

#[test]
fn stage_rejects_a_log_number_that_was_never_allocated() {
    let mut versions = versions_with_log(5);
    let mut edit = VersionEdit::new();
    edit.set_log_num(Some(versions.next_file_number()));
    assert_eq!(
        versions.stage(edit).err().map(|e| e.kind()),
        Some(ErrorKind::Internal)
    );
}

#[test]
fn stage_accepts_the_live_log_number_and_newer_allocated_ones() {
    let mut versions = versions_with_log(5);
    for number in [5, versions.next_file_number().get() - 1] {
        let mut edit = VersionEdit::new();
        edit.set_log_num(Some(FileNum::of(number)));
        let staged = versions.stage(edit).unwrap();
        versions.install(staged);
    }
}

#[test]
fn a_file_may_be_sought_once_per_16_kib_but_never_fewer_than_100_times() {
    let cases = [
        (0, 100),
        (1_000_000, 100),
        (16 * 1024 * 100, 100),
        (16 * 1024 * 250, 250),
    ];
    for (size, expected) in cases {
        let meta: crate::versions::files::FileMetaData = NewFile {
            size,
            ..file(7, b"a", b"f")
        }
        .into();
        assert_eq!(meta.allowed_seeks, expected, "size {size}");
    }
}

#[test]
fn regression_installing_versions_forgets_the_released_ones() {
    let mut versions = versions_with_log(1);
    for number in 10..60 {
        install_files(&mut versions, &[(Level::ZERO, file(number, b"a", b"b"))]);
    }
    assert!(versions.live.len() <= 2);
    assert!(versions.has_released());
    assert_eq!(versions.live_files().len(), 50);
    assert!(!versions.has_released());
}
