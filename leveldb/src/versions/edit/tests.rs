use super::CompactionPointer;
use super::VersionEdit;

use crate::util::cmp::{Cmp, DefaultCmp};
use crate::util::error::ErrorKind;
use crate::util::key_types::{InternalKey, InternalKeyBuf, LookupKey};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::NewFile;
use crate::versions::level::{Level, NUM_LEVELS};

use integer_encoding::VarIntWriter;

#[test]
fn test_version_edit_encode_decode() {
    let mut ve = VersionEdit::new();

    ve.set_comparator_name(DefaultCmp.id());
    ve.set_log_num(FileNum::new(123));
    ve.set_next_file(FileNum::of(456));
    ve.set_compact_pointer(
        Level::ZERO,
        InternalKey::from_bytes(&[0, 1, 2, 3, 4, 5, 6, 7]),
    );
    ve.set_compact_pointer(
        Level::of(1),
        InternalKey::from_bytes(&[3, 4, 5, 6, 7, 8, 9, 10]),
    );
    ve.set_compact_pointer(
        Level::of(2),
        InternalKey::from_bytes(&[6, 7, 8, 9, 10, 11, 12, 13]),
    );
    ve.add_file(
        Level::ZERO,
        NewFile {
            num: FileNum::of(901),
            size: 234,
            smallest: InternalKeyBuf::from_vec(vec![5, 6, 7, 8, 9, 10, 11, 12]),
            largest: InternalKeyBuf::from_vec(vec![8, 9, 0, 1, 2, 3, 4, 5]),
        },
    );
    ve.delete_file(Level::of(1), FileNum::of(132));

    let encoded = ve.encode();

    let decoded = VersionEdit::decode_from(encoded.as_ref()).unwrap();

    assert_eq!(decoded.comparator, Some(DefaultCmp.id().to_string()));
    assert_eq!(decoded.log_number, Some(FileNum::new(123)));
    assert_eq!(decoded.next_file_number, Some(FileNum::of(456)));
    assert_eq!(decoded.compaction_ptrs.len(), 3);
    assert_eq!(
        decoded.compaction_ptrs[0],
        CompactionPointer {
            level: Level::ZERO,
            key: InternalKeyBuf::from_vec(vec![0, 1, 2, 3, 4, 5, 6, 7]),
        }
    );
    assert_eq!(
        decoded.compaction_ptrs[1],
        CompactionPointer {
            level: Level::of(1),
            key: InternalKeyBuf::from_vec(vec![3, 4, 5, 6, 7, 8, 9, 10]),
        }
    );
    assert_eq!(
        decoded.compaction_ptrs[2],
        CompactionPointer {
            level: Level::of(2),
            key: InternalKeyBuf::from_vec(vec![6, 7, 8, 9, 10, 11, 12, 13]),
        }
    );
    assert_eq!(decoded.new_files.len(), 1);
    assert_eq!(
        decoded.new_files[0],
        (
            Level::ZERO,
            NewFile {
                num: FileNum::of(901),
                size: 234,
                smallest: InternalKeyBuf::from_vec(vec![5, 6, 7, 8, 9, 10, 11, 12]),
                largest: InternalKeyBuf::from_vec(vec![8, 9, 0, 1, 2, 3, 4, 5]),
            }
        )
    );
    assert_eq!(decoded.deleted.len(), 1);
    assert!(decoded.deleted.contains(&(Level::of(1), FileNum::of(132))));
}

fn assert_version_edit_matches(edit: &VersionEdit, decoded: &VersionEdit) {
    assert_eq!(decoded.comparator, edit.comparator);
    assert_eq!(decoded.log_number, edit.log_number);
    assert_eq!(decoded.prev_log_number, edit.prev_log_number);
    assert_eq!(decoded.next_file_number, edit.next_file_number);
    assert_eq!(decoded.last_seq, edit.last_seq);
    assert_eq!(decoded.compaction_ptrs, edit.compaction_ptrs);
    assert_eq!(decoded.deleted, edit.deleted);
    assert_eq!(decoded.new_files, edit.new_files);
}

fn test_encode_decode(edit: &VersionEdit) {
    let encoded = edit.encode();
    let parsed = VersionEdit::decode_from(&encoded).expect("decode_from must succeed");
    assert_version_edit_matches(edit, &parsed);

    let encoded2 = parsed.encode();
    let parsed2 = VersionEdit::decode_from(&encoded2).expect("re-decode_from must succeed");
    assert_version_edit_matches(edit, &parsed2);
}

#[test]
fn test_cpp_port_version_edit_encode_decode() {
    use crate::util::key_types::ValueType;

    const K_BIG: u64 = 1u64 << 50;

    fn ikey(k: &str, seq: u64, vt: ValueType) -> InternalKeyBuf {
        InternalKeyBuf::new(k, SequenceNumber::of(seq), vt)
    }

    let mut edit = VersionEdit::new();
    for level in 0..4u8 {
        let i = u64::from(level);
        test_encode_decode(&edit);
        edit.add_file(
            Level::of(3),
            NewFile {
                num: FileNum::of(K_BIG + 300 + i),
                size: usize::try_from(K_BIG + 400 + i).expect("a 64-bit usize"),
                smallest: ikey("foo", K_BIG + 500 + i, ValueType::TypeValue),
                largest: ikey("zoo", K_BIG + 600 + i, ValueType::TypeDeletion),
            },
        );
        edit.delete_file(Level::of(4), FileNum::of(K_BIG + 700 + i));
        edit.set_compact_pointer(
            Level::of(usize::from(level)),
            ikey("x", K_BIG + 900 + i, ValueType::TypeValue).as_key(),
        );
    }

    edit.set_comparator_name("foo");
    edit.set_log_num(FileNum::new(K_BIG + 100));
    edit.set_next_file(FileNum::of(K_BIG + 200));
    edit.set_last_seq(SequenceNumber::of(K_BIG + 1000));
    test_encode_decode(&edit);
}

#[test]
fn test_version_edit_golden_encoding() {
    let mut ve = VersionEdit::new();
    ve.set_comparator_name("leveldb.BytewiseComparator");
    ve.set_log_num(FileNum::new(11));
    ve.set_prev_log_num(FileNum::new(7));
    ve.set_next_file(FileNum::of(300));
    ve.set_last_seq(SequenceNumber::of(1 << 40));
    ve.set_compact_pointer(
        Level::of(2),
        LookupKey::new(b"ptr", SequenceNumber::of(99)).internal_key(),
    );
    ve.delete_file(Level::of(3), FileNum::of(150));
    ve.delete_file(Level::ZERO, FileNum::of(300));
    ve.delete_file(Level::ZERO, FileNum::of(12));
    ve.add_file(
        Level::ZERO,
        NewFile {
            num: FileNum::of(21),
            size: 4096,
            smallest: LookupKey::new(b"a", SequenceNumber::of(5))
                .internal_key()
                .to_owned(),
            largest: LookupKey::new(b"m", SequenceNumber::of(6))
                .internal_key()
                .to_owned(),
        },
    );
    ve.add_file(
        Level::of(3),
        NewFile {
            num: FileNum::of(200),
            size: 70000,
            smallest: LookupKey::new(b"n", SequenceNumber::of(1))
                .internal_key()
                .to_owned(),
            largest: LookupKey::new(b"zz", SequenceNumber::of(2))
                .internal_key()
                .to_owned(),
        },
    );

    #[rustfmt::skip]
    let expected: &[u8] = &[
        1, 26, 108, 101, 118, 101, 108, 100, 98, 46, 66, 121, 116, 101, 119, 105, 115, 101,
        67, 111, 109, 112, 97, 114, 97, 116, 111, 114,
        2, 11,
        9, 7,
        3, 172, 2,
        4, 128, 128, 128, 128, 128, 32,
        5, 2, 11, 112, 116, 114, 1, 99, 0, 0, 0, 0, 0, 0,
        6, 0, 12,
        6, 0, 172, 2,
        6, 3, 150, 1,
        7, 0, 21, 128, 32,
        9, 97, 1, 5, 0, 0, 0, 0, 0, 0,
        9, 109, 1, 6, 0, 0, 0, 0, 0, 0,
        7, 3, 200, 1, 240, 162, 4,
        9, 110, 1, 1, 0, 0, 0, 0, 0, 0,
        10, 122, 122, 1, 2, 0, 0, 0, 0, 0, 0,
    ];
    assert_eq!(expected, ve.encode().as_slice());
}

#[test]
fn test_version_edit_decode_rejects_truncated_tag() {
    let e = VersionEdit::decode_from(&[0x80])
        .err()
        .expect("decode must fail");
    assert_eq!(e.kind(), ErrorKind::Corruption);

    let mut ve = VersionEdit::new();
    ve.set_log_num(FileNum::new(5));
    let mut encoded = ve.encode();
    encoded.push(0x80);
    let e = VersionEdit::decode_from(&encoded)
        .err()
        .expect("decode must fail");
    assert_eq!(e.kind(), ErrorKind::Corruption);
}

#[test]
fn test_version_edit_decode_reports_truncated_fields_as_corruption() {
    let records: [&[u8]; 10] = [
        &[1, 0x80],
        &[2, 0x80],
        &[9, 0x80],
        &[3, 0x80],
        &[4, 0x80],
        &[5, 0x80],
        &[5, 0, 0x80],
        &[6, 0, 0x80],
        &[7, 0, 0x80],
        &[7, 0, 1, 0x80],
    ];
    for record in records {
        let e = VersionEdit::decode_from(record)
            .err()
            .expect("decode must fail");
        assert_eq!(e.kind(), ErrorKind::Corruption, "record {record:?}");
    }
}

#[test]
fn test_version_edit_decode_rejects_oversized_length_prefix() {
    let mut buf = vec![1u8];
    buf.write_varint(1u64 << 63).unwrap();

    let e = VersionEdit::decode_from(&buf)
        .err()
        .expect("decode must fail");
    assert_eq!(e.kind(), ErrorKind::Corruption);
}

fn file_meta(smallest: &[u8], largest: &[u8]) -> NewFile {
    NewFile {
        num: FileNum::of(1),
        size: 1,
        smallest: InternalKeyBuf::from_vec(smallest.to_vec()),
        largest: InternalKeyBuf::from_vec(largest.to_vec()),
    }
}

fn assert_decode_corruption(ve: &VersionEdit) {
    assert_bytes_decode_corruption(&ve.encode());
}

fn assert_bytes_decode_corruption(encoded: &[u8]) {
    let e = VersionEdit::decode_from(encoded)
        .err()
        .expect("decode must fail");
    assert_eq!(e.kind(), ErrorKind::Corruption);
}

fn encode_out_of_range_level(ve: &VersionEdit) -> Vec<u8> {
    let mut encoded = ve.encode();
    assert_eq!(0, encoded[1]);
    encoded[1] = u8::try_from(NUM_LEVELS).unwrap();
    encoded
}

#[test]
fn test_version_edit_decode_rejects_out_of_range_level() {
    let key = LookupKey::new(b"k", SequenceNumber::of(1))
        .internal_key()
        .as_bytes()
        .to_vec();

    let mut ve = VersionEdit::new();
    ve.set_compact_pointer(Level::ZERO, InternalKey::from_bytes(&key));
    assert_bytes_decode_corruption(&encode_out_of_range_level(&ve));

    let mut ve = VersionEdit::new();
    ve.delete_file(Level::ZERO, FileNum::of(1));
    assert_bytes_decode_corruption(&encode_out_of_range_level(&ve));

    let mut ve = VersionEdit::new();
    ve.add_file(Level::ZERO, file_meta(&key, &key));
    assert_bytes_decode_corruption(&encode_out_of_range_level(&ve));
}

#[test]
fn test_version_edit_decode_rejects_short_internal_keys() {
    let key = LookupKey::new(b"k", SequenceNumber::of(1))
        .internal_key()
        .as_bytes()
        .to_vec();
    let short = b"short";

    let mut ve = VersionEdit::new();
    ve.set_compact_pointer(Level::ZERO, InternalKey::from_bytes(short));
    assert_decode_corruption(&ve);

    let mut ve = VersionEdit::new();
    ve.add_file(Level::ZERO, file_meta(short, &key));
    assert_decode_corruption(&ve);

    let mut ve = VersionEdit::new();
    ve.add_file(Level::ZERO, file_meta(&key, short));
    assert_decode_corruption(&ve);
}
#[test]
fn test_version_edit_decode_rejects_out_of_range_last_seq() {
    for (last_seq, ok) in [(u64::MAX, false), (1 << 56, false), ((1 << 56) - 1, true)] {
        let mut encoded = vec![];
        encoded.write_varint(4u32).unwrap();
        encoded.write_varint(last_seq).unwrap();
        match VersionEdit::decode_from(&encoded) {
            Ok(ve) => {
                assert!(ok);
                assert_eq!(ve.last_seq.map(SequenceNumber::get), Some(last_seq));
            }
            Err(e) => {
                assert!(!ok);
                assert_eq!(e.kind(), ErrorKind::Corruption);
            }
        }
    }
}
