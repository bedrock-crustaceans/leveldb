#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::util::coding::put_varint;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::{InternalKey, InternalKeyBuf};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::NewFile;
use crate::versions::level::Level;

use integer_encoding::{VarInt, VarIntReader};

use std::collections::BTreeSet;

/// The key at which the next compaction of a level starts.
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
    PrevLogNumber = 9,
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

fn corruption<T>(msg: &str) -> Result<T> {
    err(ErrorKind::Corruption, &format!("VersionEdit: {msg}"))
}

fn read_varint<VI: VarInt>(reader: &mut &[u8], field: &str) -> Result<VI> {
    reader
        .read_varint()
        .or_else(|_| corruption(&format!("Couldn't read {field}")))
}

fn read_file_num(reader: &mut &[u8], field: &str) -> Result<FileNum> {
    match FileNum::new(read_varint(reader, field)?) {
        Some(num) => Ok(num),
        None => corruption(&format!("{field} is 0")),
    }
}

fn read_log_num(reader: &mut &[u8], field: &str) -> Result<Option<FileNum>> {
    Ok(FileNum::new(read_varint(reader, field)?))
}

fn read_length_prefixed(reader: &mut &[u8], field: &str) -> Result<Vec<u8>> {
    let len: usize = read_varint(reader, field)?;
    let Some((data, rest)) = reader.split_at_checked(len) else {
        return corruption(&format!("Length of {field} exceeds input"));
    };
    *reader = rest;
    Ok(data.to_vec())
}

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

/// A change to the set of table files, log numbers and counters, stored as one MANIFEST record.
pub struct VersionEdit {
    comparator: Option<String>,
    #[allow(clippy::option_option)]
    pub log_number: Option<Option<FileNum>>,
    #[allow(clippy::option_option)]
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
            put_varint(&mut buf, EditTag::Comparator as u32);
            put_varint(&mut buf, cmp.len());
            buf.extend_from_slice(cmp.as_bytes());
        }

        if let Some(lognum) = self.log_number {
            put_varint(&mut buf, EditTag::LogNumber as u32);
            put_varint(&mut buf, lognum.map_or(0, FileNum::get));
        }

        if let Some(prevlognum) = self.prev_log_number {
            put_varint(&mut buf, EditTag::PrevLogNumber as u32);
            put_varint(&mut buf, prevlognum.map_or(0, FileNum::get));
        }

        if let Some(nfn) = self.next_file_number {
            put_varint(&mut buf, EditTag::NextFileNumber as u32);
            put_varint(&mut buf, nfn.get());
        }

        if let Some(ls) = self.last_seq {
            put_varint(&mut buf, EditTag::LastSequence as u32);
            put_varint(&mut buf, ls.get());
        }

        for cptr in &self.compaction_ptrs {
            put_varint(&mut buf, EditTag::CompactPointer as u32);
            put_varint(&mut buf, cptr.level.as_usize());
            put_varint(&mut buf, cptr.key.as_key().len());
            buf.extend_from_slice(cptr.key.as_key().as_bytes());
        }

        for df in &self.deleted {
            put_varint(&mut buf, EditTag::DeletedFile as u32);
            put_varint(&mut buf, df.0.as_usize());
            put_varint(&mut buf, df.1.get());
        }

        for nf in &self.new_files {
            put_varint(&mut buf, EditTag::NewFile as u32);
            put_varint(&mut buf, nf.0.as_usize());
            put_varint(&mut buf, nf.1.num.get());
            put_varint(&mut buf, nf.1.size);

            put_varint(&mut buf, nf.1.smallest.as_key().len());
            buf.extend_from_slice(nf.1.smallest.as_key().as_bytes());
            put_varint(&mut buf, nf.1.largest.as_key().len());
            buf.extend_from_slice(nf.1.largest.as_key().as_bytes());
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
mod tests;
