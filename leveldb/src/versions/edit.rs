use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::{InternalKey, InternalKeyBuf};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::NewFile;
use crate::versions::level::Level;

use integer_encoding::{VarInt, VarIntReader, VarIntWriter};

use std::collections::BTreeSet;
use std::io::Write;

#[derive(PartialEq, Debug, Clone)]
pub struct CompactionPointer {
    pub level: Level,
    pub key: InternalKeyBuf,
}

enum EditTag {
    Comparator = 1,
    LogNumber = 2,
    NextFileNumber = 3,
    LastSequence = 4,
    CompactPointer = 5,
    DeletedFile = 6,
    NewFile = 7,
    PrevLogNumber = 9, // sic!
}

fn tag_to_enum(t: u32) -> Option<EditTag> {
    match t {
        1 => Some(EditTag::Comparator),
        2 => Some(EditTag::LogNumber),
        3 => Some(EditTag::NextFileNumber),
        4 => Some(EditTag::LastSequence),
        5 => Some(EditTag::CompactPointer),
        6 => Some(EditTag::DeletedFile),
        7 => Some(EditTag::NewFile),
        9 => Some(EditTag::PrevLogNumber),
        _ => None,
    }
}

/// Reports a malformed `VersionEdit` record, mirroring C++ `Status::Corruption("VersionEdit", ..)`.
fn corruption<T>(msg: &str) -> Result<T> {
    err(ErrorKind::Corruption, &format!("VersionEdit: {msg}"))
}

fn read_varint<VI: VarInt>(reader: &mut &[u8], field: &str) -> Result<VI> {
    reader
        .read_varint()
        .or_else(|_| corruption(&format!("Couldn't read {field}")))
}

/// Reads a file number, which may not be 0.
fn read_file_num(reader: &mut &[u8], field: &str) -> Result<FileNum> {
    match FileNum::new(read_varint(reader, field)?) {
        Some(num) => Ok(num),
        None => corruption(&format!("{field} is 0")),
    }
}

/// Reads a WAL number, where 0 stands for none.
fn read_log_num(reader: &mut &[u8], field: &str) -> Result<Option<FileNum>> {
    Ok(FileNum::new(read_varint(reader, field)?))
}

fn read_length_prefixed(reader: &mut &[u8], field: &str) -> Result<Vec<u8>> {
    let len: usize = read_varint(reader, field)?;
    if len > reader.len() {
        return corruption(&format!("Length of {field} exceeds input"));
    }
    let (data, rest) = reader.split_at(len);
    *reader = rest;
    Ok(data.to_vec())
}

/// Reads a length-prefixed internal key, which must at least hold its 8-byte sequence/type tag.
fn read_internal_key(reader: &mut &[u8], field: &str) -> Result<InternalKeyBuf> {
    let key = read_length_prefixed(reader, field)?;
    if key.len() < 8 {
        return corruption(&format!("Internal key {field} too short"));
    }
    Ok(InternalKeyBuf::from_vec(key))
}

impl Level {
    fn decode(reader: &mut &[u8]) -> Result<Level> {
        let level = read_varint(reader, "level")?;
        match Level::new(level) {
            Some(level) => Ok(level),
            None => corruption(&format!("Level {level} out of range")),
        }
    }
}

/// Manages changes to the set of managed SSTables and logfiles.
pub struct VersionEdit {
    comparator: Option<String>,
    // The outer `Option` is whether the edit records the field at all; the WAL numbers it records
    // may be none (0 in the MANIFEST), e.g. in a new database's first edit.
    // Both levels carry meaning; an enum in their place would only rename `Option`'s variants and
    // lose `flatten`.
    #[allow(clippy::option_option)]
    pub log_number: Option<Option<FileNum>>,
    #[allow(clippy::option_option)] // As for `log_number`.
    pub prev_log_number: Option<Option<FileNum>>,
    pub next_file_number: Option<FileNum>,
    pub last_seq: Option<SequenceNumber>,

    pub compaction_ptrs: Vec<CompactionPointer>,
    /// Ordered, so that the deleted files are encoded in a deterministic order, as in LevelDB.
    pub deleted: BTreeSet<(Level, FileNum)>,
    pub new_files: Vec<(Level, NewFile)>,
}

impl VersionEdit {
    pub fn new() -> VersionEdit {
        VersionEdit {
            comparator: None,
            log_number: None,
            prev_log_number: None,
            next_file_number: None,
            last_seq: None,
            compaction_ptrs: Vec::with_capacity(8),
            deleted: BTreeSet::new(),
            new_files: Vec::with_capacity(8),
        }
    }

    pub fn add_file(&mut self, level: Level, file: NewFile) {
        self.new_files.push((level, file));
    }

    pub fn delete_file(&mut self, level: Level, file_num: FileNum) {
        self.deleted.insert((level, file_num));
    }

    pub fn set_comparator_name(&mut self, name: &str) {
        self.comparator = Some(name.to_string());
    }

    /// Returns the comparator name recorded in this edit, if any. Used by
    /// `Recovery::feed` to validate that a reopened DB uses the same comparator it was created
    /// with.
    pub fn comparator_name(&self) -> Option<&str> {
        self.comparator.as_deref()
    }

    pub fn set_log_num(&mut self, num: Option<FileNum>) {
        self.log_number = Some(num);
    }

    pub fn set_prev_log_num(&mut self, num: Option<FileNum>) {
        self.prev_log_number = Some(num);
    }

    pub fn set_last_seq(&mut self, num: SequenceNumber) {
        self.last_seq = Some(num);
    }

    pub fn set_next_file(&mut self, num: FileNum) {
        self.next_file_number = Some(num);
    }

    pub fn set_compact_pointer(&mut self, level: Level, key: InternalKey<'_>) {
        self.compaction_ptrs.push(CompactionPointer {
            level,
            key: key.to_owned(),
        });
    }

    /// Encode this `VersionEdit` into a buffer.
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(256);

        if let Some(ref cmp) = self.comparator {
            // swallow errors, because it's a pure in-memory write
            buf.write_varint(EditTag::Comparator as u32).unwrap();
            // data is prefixed by a varint32 describing the length of the following chunk
            buf.write_varint(cmp.len()).unwrap();
            buf.write_all(cmp.as_bytes()).unwrap();
        }

        if let Some(lognum) = self.log_number {
            buf.write_varint(EditTag::LogNumber as u32).unwrap();
            buf.write_varint(lognum.map_or(0, FileNum::get)).unwrap();
        }

        if let Some(prevlognum) = self.prev_log_number {
            buf.write_varint(EditTag::PrevLogNumber as u32).unwrap();
            buf.write_varint(prevlognum.map_or(0, FileNum::get))
                .unwrap();
        }

        if let Some(nfn) = self.next_file_number {
            buf.write_varint(EditTag::NextFileNumber as u32).unwrap();
            buf.write_varint(nfn.get()).unwrap();
        }

        if let Some(ls) = self.last_seq {
            buf.write_varint(EditTag::LastSequence as u32).unwrap();
            buf.write_varint(ls.get()).unwrap();
        }

        for cptr in &self.compaction_ptrs {
            buf.write_varint(EditTag::CompactPointer as u32).unwrap();
            buf.write_varint(cptr.level.as_usize()).unwrap();
            buf.write_varint(cptr.key.as_key().len()).unwrap();
            buf.write_all(cptr.key.as_key().as_bytes()).unwrap();
        }

        for df in &self.deleted {
            buf.write_varint(EditTag::DeletedFile as u32).unwrap();
            buf.write_varint(df.0.as_usize()).unwrap();
            buf.write_varint(df.1.get()).unwrap();
        }

        for nf in &self.new_files {
            buf.write_varint(EditTag::NewFile as u32).unwrap();
            buf.write_varint(nf.0.as_usize()).unwrap();
            buf.write_varint(nf.1.num.get()).unwrap();
            buf.write_varint(nf.1.size).unwrap();

            buf.write_varint(nf.1.smallest.as_key().len()).unwrap();
            buf.write_all(nf.1.smallest.as_key().as_bytes()).unwrap();
            buf.write_varint(nf.1.largest.as_key().len()).unwrap();
            buf.write_all(nf.1.largest.as_key().as_bytes()).unwrap();
        }

        buf
    }

    pub fn decode_from(src: &[u8]) -> Result<VersionEdit> {
        let mut reader = src;
        let mut ve = VersionEdit::new();

        while !reader.is_empty() {
            let tag = read_varint(&mut reader, "tag")?;
            let Some(tag) = tag_to_enum(tag) else {
                return corruption(&format!("Invalid tag number {tag}"));
            };
            match tag {
                EditTag::Comparator => {
                    let buf = read_length_prefixed(&mut reader, "comparator")?;
                    let Ok(c) = String::from_utf8(buf) else {
                        return corruption("Bad comparator encoding");
                    };
                    ve.comparator = Some(c);
                }
                EditTag::LogNumber => {
                    ve.log_number = Some(read_log_num(&mut reader, "log number")?);
                }
                EditTag::PrevLogNumber => {
                    ve.prev_log_number = Some(read_log_num(&mut reader, "prev log number")?);
                }
                EditTag::NextFileNumber => {
                    ve.next_file_number = Some(read_file_num(&mut reader, "next file number")?);
                }
                EditTag::LastSequence => {
                    let ls = read_varint(&mut reader, "last sequence")?;
                    let Some(ls) = SequenceNumber::new(ls) else {
                        return corruption(&format!("Last sequence {ls} out of range"));
                    };
                    ve.last_seq = Some(ls);
                }
                EditTag::CompactPointer => {
                    let level = Level::decode(&mut reader)?;
                    let key = read_internal_key(&mut reader, "compaction pointer")?;
                    ve.compaction_ptrs.push(CompactionPointer { level, key });
                }
                EditTag::DeletedFile => {
                    let level = Level::decode(&mut reader)?;
                    let num = read_file_num(&mut reader, "deleted file number")?;
                    ve.deleted.insert((level, num));
                }
                EditTag::NewFile => {
                    let level = Level::decode(&mut reader)?;
                    let num = read_file_num(&mut reader, "new file number")?;
                    let size = read_varint(&mut reader, "new file size")?;
                    let smallest = read_internal_key(&mut reader, "smallest")?;
                    let largest = read_internal_key(&mut reader, "largest")?;
                    ve.new_files.push((
                        level,
                        NewFile {
                            num,
                            size,
                            smallest,
                            largest,
                        },
                    ));
                }
            }
        }

        Ok(ve)
    }
}

impl Default for VersionEdit {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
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

    // Compares the decoded content field by field, so that a mismatch names the field.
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

        // Re-encoding the parsed edit and decoding *that* must still match: round-tripping
        // twice doesn't lose or corrupt anything.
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

    /// The exact MANIFEST bytes of a fixed edit, so that refactoring the edit types cannot change
    /// the on-disk encoding unnoticed.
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
            // Comparator.
            1, 26, 108, 101, 118, 101, 108, 100, 98, 46, 66, 121, 116, 101, 119, 105, 115, 101,
            67, 111, 109, 112, 97, 114, 97, 116, 111, 114,
            // Log number, prev log number, next file number, last sequence.
            2, 11,
            9, 7,
            3, 172, 2,
            4, 128, 128, 128, 128, 128, 32,
            // Compaction pointer at level 2.
            5, 2, 11, 112, 116, 114, 1, 99, 0, 0, 0, 0, 0, 0,
            // Deleted files, ordered by level, then number.
            6, 0, 12,
            6, 0, 172, 2,
            6, 3, 150, 1,
            // New file 21 at level 0.
            7, 0, 21, 128, 32,
            9, 97, 1, 5, 0, 0, 0, 0, 0, 0,
            9, 109, 1, 6, 0, 0, 0, 0, 0, 0,
            // New file 200 at level 3.
            7, 3, 200, 1, 240, 162, 4,
            9, 110, 1, 1, 0, 0, 0, 0, 0, 0,
            10, 122, 122, 1, 2, 0, 0, 0, 0, 0, 0,
        ];
        assert_eq!(expected, ve.encode().as_slice());
    }

    #[test]
    fn test_version_edit_decode_rejects_truncated_tag() {
        // 0x80 is a varint continuation byte with nothing following it.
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
        // Each record ends in a varint continuation byte (0x80) where a field should be.
        let records: [&[u8]; 10] = [
            &[1, 0x80],       // comparator length
            &[2, 0x80],       // log number
            &[9, 0x80],       // prev log number
            &[3, 0x80],       // next file number
            &[4, 0x80],       // last sequence
            &[5, 0x80],       // compact pointer level
            &[5, 0, 0x80],    // compact pointer key length
            &[6, 0, 0x80],    // deleted file number
            &[7, 0, 0x80],    // new file number
            &[7, 0, 1, 0x80], // new file size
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
        // A Comparator tag whose length prefix (2^63) far exceeds the remaining input.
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

    /// Encodes `ve`, a single record at level 0, with its level byte replaced by `NUM_LEVELS`.
    fn encode_out_of_range_level(ve: &VersionEdit) -> Vec<u8> {
        let mut encoded = ve.encode();
        // The one-byte tag is followed by the level.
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
        // Shorter than the 8-byte sequence/type tag every internal key ends with.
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
        // The tag's upper 56 bits hold the sequence number: 2^56 does not fit.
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
}
