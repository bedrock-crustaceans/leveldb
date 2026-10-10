use crate::util::error::{err, Result, StatusCode};
use crate::util::key_types::InternalKey;
use crate::util::types::{FileMetaData, FileNum, SequenceNumber, NUM_LEVELS};

use integer_encoding::{VarIntReader, VarIntWriter};

use std::collections::HashSet;
use std::io::Write;

#[derive(PartialEq, Debug, Clone)]
pub struct CompactionPointer {
    pub level: usize,
    // This key is in InternalKey format.
    pub key: Vec<u8>,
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

fn read_length_prefixed(reader: &mut &[u8]) -> Result<Vec<u8>> {
    let Ok(len) = reader.read_varint::<usize>() else {
        return err(StatusCode::IOError, "Couldn't read key length");
    };
    if len > reader.len() {
        return err(StatusCode::Corruption, "Length prefix exceeds input");
    }
    let (data, rest) = reader.split_at(len);
    *reader = rest;
    Ok(data.to_vec())
}

/// Reads a length-prefixed internal key, which must at least hold its 8-byte sequence/type tag.
fn read_internal_key(reader: &mut &[u8]) -> Result<Vec<u8>> {
    let key = read_length_prefixed(reader)?;
    if key.len() < 8 {
        return err(StatusCode::Corruption, "Internal key too short");
    }
    Ok(key)
}

fn read_level(reader: &mut &[u8]) -> Result<usize> {
    let Ok(level) = reader.read_varint::<usize>() else {
        return err(StatusCode::IOError, "Couldn't read level");
    };
    if level >= NUM_LEVELS {
        return err(
            StatusCode::Corruption,
            &format!("Level {} out of range", level),
        );
    }
    Ok(level)
}

/// Manages changes to the set of managed SSTables and logfiles.
pub struct VersionEdit {
    comparator: Option<String>,
    pub log_number: Option<FileNum>,
    pub prev_log_number: Option<FileNum>,
    pub next_file_number: Option<FileNum>,
    pub last_seq: Option<SequenceNumber>,

    pub compaction_ptrs: Vec<CompactionPointer>,
    pub deleted: HashSet<(usize, FileNum)>,
    pub new_files: Vec<(usize, FileMetaData)>,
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
            deleted: HashSet::with_capacity(8),
            new_files: Vec::with_capacity(8),
        }
    }

    pub fn clear(&mut self) {
        *self = VersionEdit::new();
    }

    pub fn add_file(&mut self, level: usize, file: FileMetaData) {
        self.new_files.push((level, file))
    }

    pub fn delete_file(&mut self, level: usize, file_num: FileNum) {
        self.deleted.insert((level, file_num));
    }

    pub fn set_comparator_name(&mut self, name: &str) {
        self.comparator = Some(name.to_string())
    }

    /// Returns the comparator name recorded in this edit, if any. Used by
    /// `VersionSet::recover` to validate that a reopened DB uses the same comparator it was created
    /// with.
    pub fn comparator_name(&self) -> Option<&str> {
        self.comparator.as_deref()
    }

    pub fn set_log_num(&mut self, num: u64) {
        self.log_number = Some(num)
    }

    pub fn set_prev_log_num(&mut self, num: u64) {
        self.prev_log_number = Some(num);
    }

    pub fn set_last_seq(&mut self, num: u64) {
        self.last_seq = Some(num)
    }

    pub fn set_next_file(&mut self, num: FileNum) {
        self.next_file_number = Some(num)
    }

    pub fn set_compact_pointer(&mut self, level: usize, key: InternalKey) {
        self.compaction_ptrs.push(CompactionPointer {
            level,
            key: key.to_vec(),
        })
    }

    /// Encode this VersionEdit into a buffer.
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
            buf.write_varint(lognum).unwrap();
        }

        if let Some(prevlognum) = self.prev_log_number {
            buf.write_varint(EditTag::PrevLogNumber as u32).unwrap();
            buf.write_varint(prevlognum).unwrap();
        }

        if let Some(nfn) = self.next_file_number {
            buf.write_varint(EditTag::NextFileNumber as u32).unwrap();
            buf.write_varint(nfn).unwrap();
        }

        if let Some(ls) = self.last_seq {
            buf.write_varint(EditTag::LastSequence as u32).unwrap();
            buf.write_varint(ls).unwrap();
        }

        for cptr in self.compaction_ptrs.iter() {
            buf.write_varint(EditTag::CompactPointer as u32).unwrap();
            buf.write_varint(cptr.level).unwrap();
            buf.write_varint(cptr.key.len()).unwrap();
            buf.write_all(cptr.key.as_ref()).unwrap();
        }

        for df in self.deleted.iter() {
            buf.write_varint(EditTag::DeletedFile as u32).unwrap();
            buf.write_varint(df.0).unwrap();
            buf.write_varint(df.1).unwrap();
        }

        for nf in self.new_files.iter() {
            buf.write_varint(EditTag::NewFile as u32).unwrap();
            buf.write_varint(nf.0).unwrap();
            buf.write_varint(nf.1.num).unwrap();
            buf.write_varint(nf.1.size).unwrap();

            buf.write_varint(nf.1.smallest.len()).unwrap();
            buf.write_all(nf.1.smallest.as_ref()).unwrap();
            buf.write_varint(nf.1.largest.len()).unwrap();
            buf.write_all(nf.1.largest.as_ref()).unwrap();
        }

        buf
    }

    pub fn decode_from(src: &[u8]) -> Result<VersionEdit> {
        let mut reader = src;
        let mut ve = VersionEdit::new();

        while !reader.is_empty() {
            let Ok(tag) = reader.read_varint::<u32>() else {
                return err(StatusCode::Corruption, "Invalid tag");
            };
            if let Some(tag) = tag_to_enum(tag) {
                match tag {
                    EditTag::Comparator => {
                        let buf = read_length_prefixed(&mut reader)?;
                        if let Ok(c) = String::from_utf8(buf) {
                            ve.comparator = Some(c);
                        } else {
                            return err(StatusCode::Corruption, "Bad comparator encoding");
                        }
                    }

                    EditTag::LogNumber => {
                        if let Ok(ln) = reader.read_varint() {
                            ve.log_number = Some(ln);
                        } else {
                            return err(StatusCode::IOError, "Couldn't read lognumber");
                        }
                    }

                    EditTag::PrevLogNumber => {
                        if let Ok(ln) = reader.read_varint() {
                            ve.prev_log_number = Some(ln);
                        } else {
                            return err(StatusCode::IOError, "Couldn't read prevlognumber");
                        }
                    }

                    EditTag::NextFileNumber => {
                        if let Ok(nfn) = reader.read_varint() {
                            ve.next_file_number = Some(nfn);
                        } else {
                            return err(StatusCode::IOError, "Couldn't read next_file_number");
                        }
                    }

                    EditTag::LastSequence => {
                        if let Ok(ls) = reader.read_varint() {
                            ve.last_seq = Some(ls);
                        } else {
                            return err(StatusCode::IOError, "Couldn't read last_sequence");
                        }
                    }

                    EditTag::CompactPointer => {
                        let level = read_level(&mut reader)?;
                        let key = read_internal_key(&mut reader)?;
                        ve.compaction_ptrs.push(CompactionPointer { level, key });
                    }

                    EditTag::DeletedFile => {
                        let lvl = read_level(&mut reader)?;
                        if let Ok(num) = reader.read_varint() {
                            ve.deleted.insert((lvl, num));
                        } else {
                            return err(StatusCode::IOError, "Couldn't read file num");
                        }
                    }

                    EditTag::NewFile => {
                        let lvl = read_level(&mut reader)?;
                        if let Ok(num) = reader.read_varint() {
                            if let Ok(size) = reader.read_varint() {
                                let smallest = read_internal_key(&mut reader)?;
                                let largest = read_internal_key(&mut reader)?;
                                ve.new_files.push((
                                    lvl,
                                    FileMetaData {
                                        num,
                                        size,
                                        smallest,
                                        largest,
                                        allowed_seeks: std::sync::atomic::AtomicUsize::new(0),
                                    },
                                ))
                            } else {
                                return err(StatusCode::IOError, "Couldn't read file size");
                            }
                        } else {
                            return err(StatusCode::IOError, "Couldn't read file num");
                        }
                    }
                }
            } else {
                return err(
                    StatusCode::Corruption,
                    &format!("Invalid tag number {}", tag),
                );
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
    use crate::util::error::StatusCode;
    use crate::util::key_types::LookupKey;
    use crate::util::types::{FileMetaData, NUM_LEVELS};

    use integer_encoding::VarIntWriter;

    #[test]
    fn test_version_edit_encode_decode() {
        let mut ve = VersionEdit::new();

        ve.set_comparator_name(DefaultCmp.id());
        ve.set_log_num(123);
        ve.set_next_file(456);
        ve.set_compact_pointer(0, &[0, 1, 2, 3, 4, 5, 6, 7]);
        ve.set_compact_pointer(1, &[3, 4, 5, 6, 7, 8, 9, 10]);
        ve.set_compact_pointer(2, &[6, 7, 8, 9, 10, 11, 12, 13]);
        ve.add_file(
            0,
            FileMetaData {
                allowed_seeks: std::sync::atomic::AtomicUsize::new(12345),
                num: 901,
                size: 234,
                smallest: vec![5, 6, 7, 8, 9, 10, 11, 12],
                largest: vec![8, 9, 0, 1, 2, 3, 4, 5],
            },
        );
        ve.delete_file(1, 132);

        let encoded = ve.encode();

        let decoded = VersionEdit::decode_from(encoded.as_ref()).unwrap();

        assert_eq!(decoded.comparator, Some(DefaultCmp.id().to_string()));
        assert_eq!(decoded.log_number, Some(123));
        assert_eq!(decoded.next_file_number, Some(456));
        assert_eq!(decoded.compaction_ptrs.len(), 3);
        assert_eq!(
            decoded.compaction_ptrs[0],
            CompactionPointer {
                level: 0,
                key: vec![0, 1, 2, 3, 4, 5, 6, 7],
            }
        );
        assert_eq!(
            decoded.compaction_ptrs[1],
            CompactionPointer {
                level: 1,
                key: vec![3, 4, 5, 6, 7, 8, 9, 10],
            }
        );
        assert_eq!(
            decoded.compaction_ptrs[2],
            CompactionPointer {
                level: 2,
                key: vec![6, 7, 8, 9, 10, 11, 12, 13],
            }
        );
        assert_eq!(decoded.new_files.len(), 1);
        assert_eq!(
            decoded.new_files[0],
            (
                0,
                FileMetaData {
                    allowed_seeks: std::sync::atomic::AtomicUsize::new(0),
                    num: 901,
                    size: 234,
                    smallest: vec![5, 6, 7, 8, 9, 10, 11, 12],
                    largest: vec![8, 9, 0, 1, 2, 3, 4, 5],
                }
            )
        );
        assert_eq!(decoded.deleted.len(), 1);
        assert!(decoded.deleted.contains(&(1, 132)));
    }

    // `deleted` is a `HashSet` with randomized iteration order, so re-encoding a decoded
    // `VersionEdit` is not guaranteed to reproduce the original byte sequence even though the
    // decoded content is equivalent. Asserting structural/semantic equality (rather than a raw
    // byte comparison) is therefore both correct and a strictly stronger check, since MANIFEST
    // correctness only depends on the set of edits, not their serialized byte order.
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
        use crate::util::key_types::LookupKey;
        use crate::util::key_types::ValueType;
        use std::sync::atomic::AtomicUsize;

        const K_BIG: u64 = 1u64 << 50;

        fn ikey(k: &str, seq: u64, vt: ValueType) -> Vec<u8> {
            LookupKey::new_full(k.as_bytes(), seq, vt)
                .internal_key()
                .to_vec()
        }

        let mut edit = VersionEdit::new();
        for i in 0..4u64 {
            test_encode_decode(&edit);
            edit.add_file(
                3,
                FileMetaData {
                    allowed_seeks: AtomicUsize::new(0),
                    num: K_BIG + 300 + i,
                    size: (K_BIG + 400 + i) as usize,
                    smallest: ikey("foo", K_BIG + 500 + i, ValueType::TypeValue),
                    largest: ikey("zoo", K_BIG + 600 + i, ValueType::TypeDeletion),
                },
            );
            edit.delete_file(4, K_BIG + 700 + i);
            edit.set_compact_pointer(
                i as usize,
                &ikey("x", K_BIG + 900 + i, ValueType::TypeValue),
            );
        }

        edit.set_comparator_name("foo");
        edit.set_log_num(K_BIG + 100);
        edit.set_next_file(K_BIG + 200);
        edit.set_last_seq(K_BIG + 1000);
        test_encode_decode(&edit);
    }

    #[test]
    fn test_version_edit_decode_rejects_truncated_tag() {
        // 0x80 is a varint continuation byte with nothing following it.
        let e = VersionEdit::decode_from(&[0x80])
            .err()
            .expect("decode must fail");
        assert_eq!(e.code, StatusCode::Corruption);

        let mut ve = VersionEdit::new();
        ve.set_log_num(5);
        let mut encoded = ve.encode();
        encoded.push(0x80);
        let e = VersionEdit::decode_from(&encoded)
            .err()
            .expect("decode must fail");
        assert_eq!(e.code, StatusCode::Corruption);
    }

    #[test]
    fn test_version_edit_decode_rejects_oversized_length_prefix() {
        // A Comparator tag whose length prefix (2^63) far exceeds the remaining input.
        let mut buf = vec![1u8];
        buf.write_varint(1u64 << 63).unwrap();

        let e = VersionEdit::decode_from(&buf)
            .err()
            .expect("decode must fail");
        assert_eq!(e.code, StatusCode::Corruption);
    }

    fn file_meta(smallest: &[u8], largest: &[u8]) -> FileMetaData {
        FileMetaData {
            allowed_seeks: std::sync::atomic::AtomicUsize::new(0),
            num: 1,
            size: 1,
            smallest: smallest.to_vec(),
            largest: largest.to_vec(),
        }
    }

    fn assert_decode_corruption(ve: &VersionEdit) {
        let e = VersionEdit::decode_from(&ve.encode())
            .err()
            .expect("decode must fail");
        assert_eq!(e.code, StatusCode::Corruption);
    }

    #[test]
    fn test_version_edit_decode_rejects_out_of_range_level() {
        let key = LookupKey::new(b"k", 1).internal_key().to_vec();

        let mut ve = VersionEdit::new();
        ve.set_compact_pointer(NUM_LEVELS, &key);
        assert_decode_corruption(&ve);

        let mut ve = VersionEdit::new();
        ve.delete_file(NUM_LEVELS, 1);
        assert_decode_corruption(&ve);

        let mut ve = VersionEdit::new();
        ve.add_file(NUM_LEVELS, file_meta(&key, &key));
        assert_decode_corruption(&ve);
    }

    #[test]
    fn test_version_edit_decode_rejects_short_internal_keys() {
        let key = LookupKey::new(b"k", 1).internal_key().to_vec();
        // Shorter than the 8-byte sequence/type tag every internal key ends with.
        let short = b"short";

        let mut ve = VersionEdit::new();
        ve.set_compact_pointer(0, short);
        assert_decode_corruption(&ve);

        let mut ve = VersionEdit::new();
        ve.add_file(0, file_meta(short, &key));
        assert_decode_corruption(&ve);

        let mut ve = VersionEdit::new();
        ve.add_file(0, file_meta(&key, short));
        assert_decode_corruption(&ve);
    }
}
