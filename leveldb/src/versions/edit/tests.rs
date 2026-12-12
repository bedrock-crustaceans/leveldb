#![allow(
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::assert_is_empty
)]

use super::{CompactionPointer, VersionEdit};

use crate::util::error::ErrorKind;
use crate::util::key_types::{InternalKeyBuf, ValueType};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::NewFile;
use crate::versions::level::{Level, NUM_LEVELS};
use crate::versions::test_util::manifest_file;

use integer_encoding::VarInt;

const HUGE: u64 = 1 << 50;
const MAX_SEQ: u64 = (1 << 56) - 1;

const TAG_COMPARATOR: u8 = 1;
const TAG_LOG: u8 = 2;
const TAG_NEXT_FILE: u8 = 3;
const TAG_LAST_SEQ: u8 = 4;
const TAG_COMPACT_PTR: u8 = 5;
const TAG_DELETED: u8 = 6;
const TAG_NEW_FILE: u8 = 7;
const TAG_PREV_LOG: u8 = 9;

fn ikey(user: &[u8], seq: u64, kind: ValueType) -> InternalKeyBuf {
    InternalKeyBuf::new(user, SequenceNumber::of(seq), kind)
}

fn varint(n: u64) -> Vec<u8> {
    n.encode_var_vec()
}

fn blob(bytes: &[u8]) -> Vec<u8> {
    let mut out = varint(bytes.len() as u64);
    out.extend_from_slice(bytes);
    out
}

fn record(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

fn valid_key_bytes() -> Vec<u8> {
    ikey(b"k", 1, ValueType::TypeValue)
        .as_key()
        .as_bytes()
        .to_vec()
}

fn assert_same(left: &VersionEdit, right: &VersionEdit) {
    assert_eq!(left.comparator, right.comparator);
    assert_eq!(left.log_number, right.log_number);
    assert_eq!(left.prev_log_number, right.prev_log_number);
    assert_eq!(left.next_file_number, right.next_file_number);
    assert_eq!(left.last_seq, right.last_seq);
    assert_eq!(left.compaction_ptrs, right.compaction_ptrs);
    assert_eq!(left.deleted, right.deleted);
    assert_eq!(left.new_files, right.new_files);
}

fn round_trip(edit: &VersionEdit) -> VersionEdit {
    let bytes = edit.encode();
    let decoded = VersionEdit::decode_from(&bytes).expect("first decode");
    assert_same(edit, &decoded);
    let again = VersionEdit::decode_from(&decoded.encode()).expect("second decode");
    assert_same(edit, &again);
    assert_eq!(bytes, again.encode());
    decoded
}

fn assert_corrupt(bytes: &[u8]) {
    let Err(err) = VersionEdit::decode_from(bytes) else {
        panic!("decoding {bytes:?} should fail");
    };
    assert_eq!(err.kind(), ErrorKind::Corruption, "input {bytes:?}");
}

#[test]
fn empty_edit_has_no_bytes() {
    let edit = VersionEdit::new();
    assert_eq!(edit.encode(), Vec::<u8>::new());
    let decoded = round_trip(&edit);
    assert_eq!(decoded.comparator_name(), None);
    assert_eq!(decoded.compaction_ptrs, []);
    assert_eq!(decoded.deleted.len(), 0);
    assert_eq!(decoded.new_files, []);
}

#[test]
fn comparator_round_trips() {
    let mut edit = VersionEdit::new();
    edit.set_comparator_name("custom.Ordering");
    let decoded = round_trip(&edit);
    assert_eq!(decoded.comparator_name(), Some("custom.Ordering"));
}

#[test]
fn log_numbers_round_trip_with_and_without_a_file() {
    let cases = [
        (None, None),
        (Some(None), None),
        (None, Some(None)),
        (Some(FileNum::new(17)), Some(FileNum::new(0))),
        (Some(FileNum::new(0)), Some(FileNum::new(4))),
    ];
    for (log, prev) in cases {
        let mut edit = VersionEdit::new();
        if let Some(log) = log {
            edit.set_log_num(log);
        }
        if let Some(prev) = prev {
            edit.set_prev_log_num(prev);
        }
        let decoded = round_trip(&edit);
        assert_eq!(decoded.log_number, log);
        assert_eq!(decoded.prev_log_number, prev);
    }
}

#[test]
fn zero_log_number_decodes_as_present_but_empty() {
    let decoded = VersionEdit::decode_from(&[TAG_LOG, 0, TAG_PREV_LOG, 0]).unwrap();
    assert_eq!(decoded.log_number, Some(None));
    assert_eq!(decoded.prev_log_number, Some(None));
}

#[test]
fn counters_round_trip() {
    let mut edit = VersionEdit::new();
    edit.set_next_file(FileNum::of(31337));
    edit.set_last_seq(SequenceNumber::of(0));
    let decoded = round_trip(&edit);
    assert_eq!(decoded.next_file_number, Some(FileNum::of(31337)));
    assert_eq!(decoded.last_seq, Some(SequenceNumber::of(0)));
}

#[test]
fn compaction_pointers_keep_their_order() {
    let mut edit = VersionEdit::new();
    for (level, name) in [(5, "p"), (0, "q"), (5, "r")] {
        let key = ikey(name.as_bytes(), level as u64 + 10, ValueType::TypeValue);
        edit.set_compact_pointer(Level::of(level), key.as_key());
    }
    let decoded = round_trip(&edit);
    let levels: Vec<usize> = decoded
        .compaction_ptrs
        .iter()
        .map(|ptr| ptr.level.as_usize())
        .collect();
    assert_eq!(levels, [5, 0, 5]);
    assert_eq!(
        decoded.compaction_ptrs[1],
        CompactionPointer {
            level: Level::of(0),
            key: ikey(b"q", 10, ValueType::TypeValue),
        }
    );
}

#[test]
fn deleted_files_are_sorted_and_deduplicated() {
    let mut edit = VersionEdit::new();
    edit.delete_file(Level::of(2), FileNum::of(9));
    edit.delete_file(Level::of(1), FileNum::of(50));
    edit.delete_file(Level::of(2), FileNum::of(9));
    edit.delete_file(Level::of(1), FileNum::of(4));
    let decoded = round_trip(&edit);
    let order: Vec<(usize, u64)> = decoded
        .deleted
        .iter()
        .map(|(level, num)| (level.as_usize(), num.get()))
        .collect();
    assert_eq!(order, [(1, 4), (1, 50), (2, 9)]);
}

#[test]
fn new_files_round_trip_in_insertion_order() {
    let mut edit = VersionEdit::new();
    edit.add_file(Level::of(3), manifest_file(60, b"m", b"p"));
    edit.add_file(Level::of(0), manifest_file(20, b"a", b"c"));
    let decoded = round_trip(&edit);
    assert_eq!(decoded.new_files.len(), 2);
    assert_eq!(decoded.new_files[0].0, Level::of(3));
    assert_eq!(decoded.new_files[0].1.num, FileNum::of(60));
    assert_eq!(decoded.new_files[1].0, Level::of(0));
    assert_eq!(decoded.new_files[1].1, manifest_file(20, b"a", b"c"));
}

#[test]
fn values_beyond_two_to_the_fifty_survive() {
    let mut edit = VersionEdit::new();
    edit.set_log_num(FileNum::new(HUGE + 1));
    edit.set_prev_log_num(FileNum::new(HUGE + 2));
    edit.set_next_file(FileNum::of(HUGE + 3));
    edit.set_last_seq(SequenceNumber::of(HUGE + 4));
    edit.add_file(
        Level::of(6),
        NewFile {
            num: FileNum::of(HUGE + 5),
            size: usize::try_from(HUGE + 6).unwrap(),
            smallest: ikey(b"lo", HUGE + 7, ValueType::TypeValue),
            largest: ikey(b"hi", HUGE + 8, ValueType::TypeDeletion),
        },
    );
    edit.delete_file(Level::of(5), FileNum::of(HUGE + 9));
    edit.set_compact_pointer(
        Level::of(4),
        ikey(b"cp", HUGE + 10, ValueType::TypeValue).as_key(),
    );
    let decoded = round_trip(&edit);
    assert_eq!(decoded.last_seq, Some(SequenceNumber::of(HUGE + 4)));
}

#[test]
fn growing_edit_round_trips_at_every_step() {
    let mut edit = VersionEdit::new();
    round_trip(&edit);
    edit.set_comparator_name("step");
    round_trip(&edit);
    edit.set_log_num(FileNum::new(2));
    round_trip(&edit);
    edit.set_next_file(FileNum::of(3));
    round_trip(&edit);
    edit.set_last_seq(SequenceNumber::of(4));
    round_trip(&edit);
    edit.delete_file(Level::of(1), FileNum::of(5));
    round_trip(&edit);
    edit.add_file(Level::of(1), manifest_file(6, b"x", b"y"));
    round_trip(&edit);
    edit.set_compact_pointer(Level::of(1), ikey(b"z", 7, ValueType::TypeValue).as_key());
    round_trip(&edit);
}

#[test]
fn golden_bytes_for_a_full_edit() {
    let mut edit = VersionEdit::new();
    edit.set_comparator_name("cmp.x");
    edit.set_log_num(FileNum::new(33));
    edit.set_prev_log_num(None);
    edit.set_next_file(FileNum::of(1000));
    edit.set_last_seq(SequenceNumber::of(1 << 21));
    edit.set_compact_pointer(Level::of(1), ikey(b"pk", 3, ValueType::TypeValue).as_key());
    edit.delete_file(Level::of(1), FileNum::of(8));
    edit.delete_file(Level::ZERO, FileNum::of(90));
    edit.delete_file(Level::ZERO, FileNum::of(9));
    edit.add_file(Level::of(2), manifest_file(77, b"b", b"dd"));
    edit.add_file(
        Level::of(4),
        NewFile {
            num: FileNum::of(128),
            size: 5,
            smallest: ikey(b"e", 4, ValueType::TypeDeletion),
            largest: ikey(b"f", 2, ValueType::TypeValue),
        },
    );

    #[rustfmt::skip]
    let expected: Vec<u8> = vec![
        1, 5, 99, 109, 112, 46, 120,
        2, 33,
        9, 0,
        3, 232, 7,
        4, 128, 128, 128, 1,
        5, 1, 10, 112, 107, 1, 3, 0, 0, 0, 0, 0, 0,
        6, 0, 9,
        6, 0, 90,
        6, 1, 8,
        7, 2, 77, 100,
            9, 98, 1, 5, 0, 0, 0, 0, 0, 0,
            10, 100, 100, 1, 1, 0, 0, 0, 0, 0, 0,
        7, 4, 128, 1, 5,
            9, 101, 0, 4, 0, 0, 0, 0, 0, 0,
            9, 102, 1, 2, 0, 0, 0, 0, 0, 0,
    ];
    assert_eq!(edit.encode(), expected);
    round_trip(&edit);
    let decoded = VersionEdit::decode_from(&expected).unwrap();
    assert_same(&edit, &decoded);
}

#[test]
fn golden_bytes_are_built_from_field_encoders() {
    let key = valid_key_bytes();
    let expected = record(&[
        &[TAG_COMPARATOR],
        &blob(b"abc"),
        &[TAG_NEXT_FILE],
        &varint(70000),
        &[TAG_DELETED, 3],
        &varint(HUGE),
        &[TAG_COMPACT_PTR, 6],
        &blob(&key),
    ]);
    let decoded = VersionEdit::decode_from(&expected).unwrap();
    assert_eq!(decoded.comparator_name(), Some("abc"));
    assert_eq!(decoded.next_file_number, Some(FileNum::of(70000)));
    assert!(decoded.deleted.contains(&(Level::of(3), FileNum::of(HUGE))));
    assert_eq!(decoded.compaction_ptrs[0].key.as_key().as_bytes(), &key[..]);
    assert_eq!(
        decoded.encode(),
        [
            &[TAG_COMPARATOR][..],
            &blob(b"abc"),
            &[TAG_NEXT_FILE],
            &varint(70000),
            &[TAG_COMPACT_PTR, 6],
            &blob(&key),
            &[TAG_DELETED, 3],
            &varint(HUGE),
        ]
        .concat()
    );
}

#[test]
fn truncated_fields_are_corruption() {
    let key = blob(&valid_key_bytes());
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("tag", vec![0x80]),
        ("tag after valid field", record(&[&[TAG_LOG, 5], &[0x80]])),
        ("comparator length", vec![TAG_COMPARATOR, 0x80]),
        ("log", vec![TAG_LOG, 0x80]),
        ("next file", vec![TAG_NEXT_FILE, 0x80]),
        ("last seq", vec![TAG_LAST_SEQ, 0x80]),
        ("prev log", vec![TAG_PREV_LOG, 0x80]),
        ("pointer level", vec![TAG_COMPACT_PTR, 0x80]),
        ("pointer missing key", vec![TAG_COMPACT_PTR, 0]),
        ("pointer key length", vec![TAG_COMPACT_PTR, 0, 0x80]),
        ("deleted level", vec![TAG_DELETED, 0x80]),
        ("deleted num", vec![TAG_DELETED, 0, 0x80]),
        ("new file level", vec![TAG_NEW_FILE, 0x80]),
        ("new file num", vec![TAG_NEW_FILE, 0, 0x80]),
        ("new file size", vec![TAG_NEW_FILE, 0, 1, 0x80]),
        ("new file missing smallest", vec![TAG_NEW_FILE, 0, 1, 1]),
        (
            "new file missing largest",
            record(&[&[TAG_NEW_FILE, 0, 1, 1], &key]),
        ),
        ("bare tag", vec![TAG_NEXT_FILE]),
    ];
    for (name, bytes) in cases {
        println!("case {name}");
        assert_corrupt(&bytes);
    }
}

#[test]
fn unknown_tags_are_corruption() {
    for tag in [0u64, 8, 10, 11, 127, 128, 70000] {
        assert_corrupt(&record(&[&varint(tag), &[1]]));
    }
}

#[test]
fn unknown_tag_after_valid_fields_is_corruption() {
    assert_corrupt(&[TAG_LOG, 3, TAG_NEXT_FILE, 4, 8, 0]);
}

#[test]
fn oversized_length_prefixes_are_corruption() {
    assert_corrupt(&record(&[&[TAG_COMPARATOR], &varint(1 << 63)]));
    assert_corrupt(&record(&[&[TAG_COMPARATOR], &varint(u64::MAX)]));
    assert_corrupt(&record(&[&[TAG_COMPARATOR], &varint(4), b"abc"]));
    assert_corrupt(&record(&[&[TAG_COMPACT_PTR, 0], &varint(1 << 40)]));
    assert_corrupt(&record(&[
        &[TAG_COMPACT_PTR, 0],
        &varint(20),
        &valid_key_bytes(),
    ]));
}

#[test]
fn levels_at_or_above_the_limit_are_corruption() {
    let key = blob(&valid_key_bytes());
    for level in [NUM_LEVELS as u64, NUM_LEVELS as u64 + 1, 1 << 33] {
        let level = varint(level);
        assert_corrupt(&record(&[&[TAG_COMPACT_PTR], &level, &key]));
        assert_corrupt(&record(&[&[TAG_DELETED], &level, &[1]]));
        assert_corrupt(&record(&[&[TAG_NEW_FILE], &level, &[1, 1], &key, &key]));
    }
    let top = varint(NUM_LEVELS as u64 - 1);
    let accepted = record(&[&[TAG_DELETED], &top, &[1]]);
    assert!(VersionEdit::decode_from(&accepted).is_ok());
}

#[test]
fn internal_keys_need_an_eight_byte_suffix() {
    let good = blob(&valid_key_bytes());
    for len in 0..8usize {
        let short = blob(&vec![b'z'; len]);
        assert_corrupt(&record(&[&[TAG_COMPACT_PTR, 0], &short]));
        assert_corrupt(&record(&[&[TAG_NEW_FILE, 0, 1, 1], &short, &good]));
        assert_corrupt(&record(&[&[TAG_NEW_FILE, 0, 1, 1], &good, &short]));
    }
    let bare_suffix = blob(&[0u8; 8]);
    let accepted = record(&[&[TAG_COMPACT_PTR, 0], &bare_suffix]);
    assert!(VersionEdit::decode_from(&accepted).is_ok());
}

#[test]
fn last_sequence_must_fit_in_fifty_six_bits() {
    let cases = [
        (0, true),
        (MAX_SEQ, true),
        (MAX_SEQ + 1, false),
        (1 << 63, false),
        (u64::MAX, false),
    ];
    for (seq, valid) in cases {
        let bytes = record(&[&[TAG_LAST_SEQ], &varint(seq)]);
        match VersionEdit::decode_from(&bytes) {
            Ok(edit) => {
                assert!(valid, "sequence {seq} should be rejected");
                assert_eq!(edit.last_seq.map(SequenceNumber::get), Some(seq));
            }
            Err(err) => {
                assert!(!valid, "sequence {seq} should be accepted");
                assert_eq!(err.kind(), ErrorKind::Corruption);
            }
        }
    }
}

#[test]
fn zero_file_numbers_are_corruption_where_required() {
    let key = blob(&valid_key_bytes());
    assert_corrupt(&[TAG_NEXT_FILE, 0]);
    assert_corrupt(&[TAG_DELETED, 2, 0]);
    assert_corrupt(&record(&[&[TAG_NEW_FILE, 2, 0, 10], &key, &key]));
    let sized_zero = record(&[&[TAG_NEW_FILE, 2, 1, 0], &key, &key]);
    assert!(VersionEdit::decode_from(&sized_zero).is_ok());
}

#[test]
fn comparator_must_be_utf8() {
    for bad in [&[0xff][..], &[b'o', b'k', 0xc3], &[0xfe, 0xfd, 0xfc]] {
        assert_corrupt(&record(&[&[TAG_COMPARATOR], &blob(bad)]));
    }
    let accepted = record(&[&[TAG_COMPARATOR], &blob("naive-\u{e9}".as_bytes())]);
    let decoded = VersionEdit::decode_from(&accepted).unwrap();
    assert_eq!(decoded.comparator_name(), Some("naive-\u{e9}"));
}
