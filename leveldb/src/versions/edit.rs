#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::util::coding::put_varint;
use crate::util::error::{Error, ErrorKind, Result};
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tag {
    Comparator = 1,
    LogNumber = 2,
    NextFileNumber = 3,
    LastSequence = 4,
    CompactPointer = 5,
    DeletedFile = 6,
    NewFile = 7,
    PrevLogNumber = 9,
}

impl Tag {
    const ALL: [Tag; 8] = [
        Tag::Comparator,
        Tag::LogNumber,
        Tag::NextFileNumber,
        Tag::LastSequence,
        Tag::CompactPointer,
        Tag::DeletedFile,
        Tag::NewFile,
        Tag::PrevLogNumber,
    ];

    fn from_code(code: u32) -> Option<Tag> {
        Tag::ALL.into_iter().find(|tag| *tag as u32 == code)
    }
}

fn corrupt(detail: impl std::fmt::Display) -> Error {
    Error::new(ErrorKind::Corruption, &format!("VersionEdit: {detail}"))
}

fn put_tag(out: &mut Vec<u8>, tag: Tag) {
    put_varint(out, tag as u32);
}

fn put_blob(out: &mut Vec<u8>, blob: &[u8]) {
    put_varint(out, blob.len());
    out.extend_from_slice(blob);
}

fn put_level(out: &mut Vec<u8>, level: Level) {
    put_varint(out, level.as_usize());
}

fn put_key(out: &mut Vec<u8>, key: &InternalKeyBuf) {
    put_blob(out, key.as_key().as_bytes());
}

struct Fields<'a> {
    rest: &'a [u8],
}

impl<'a> Fields<'a> {
    fn varint<T: VarInt>(&mut self, what: &str) -> Result<T> {
        self.rest
            .read_varint()
            .map_err(|_| corrupt(format_args!("Couldn't read {what}")))
    }

    fn blob(&mut self, what: &str) -> Result<&'a [u8]> {
        let len: usize = self.varint(what)?;
        let (blob, rest) = self
            .rest
            .split_at_checked(len)
            .ok_or_else(|| corrupt(format_args!("Length of {what} exceeds input")))?;
        self.rest = rest;
        Ok(blob)
    }

    fn file_num(&mut self, what: &str) -> Result<FileNum> {
        FileNum::new(self.varint(what)?).ok_or_else(|| corrupt(format_args!("{what} is 0")))
    }

    fn optional_file_num(&mut self, what: &str) -> Result<Option<FileNum>> {
        Ok(FileNum::new(self.varint(what)?))
    }

    fn level(&mut self) -> Result<Level> {
        let raw: usize = self.varint("level")?;
        Level::new(raw).ok_or_else(|| corrupt(format_args!("Level {raw} out of range")))
    }

    fn internal_key(&mut self, what: &str) -> Result<InternalKeyBuf> {
        let bytes = self.blob(what)?;
        if bytes.len() < 8 {
            return Err(corrupt(format_args!("Internal key {what} too short")));
        }
        Ok(InternalKeyBuf::from_vec(bytes.to_vec()))
    }
}

/// A change to the set of table files, log numbers and counters, stored as one MANIFEST record.
#[derive(Default)]
pub struct VersionEdit {
    comparator: Option<String>,
    #[allow(clippy::option_option)]
    pub log_number: Option<Option<FileNum>>,
    #[allow(clippy::option_option)]
    pub prev_log_number: Option<Option<FileNum>>,
    pub next_file_number: Option<FileNum>,
    pub last_seq: Option<SequenceNumber>,

    pub compaction_ptrs: Vec<CompactionPointer>,
    /// Ordered so that encoding is deterministic.
    pub deleted: BTreeSet<(Level, FileNum)>,
    pub new_files: Vec<(Level, NewFile)>,
}

impl VersionEdit {
    pub fn new() -> VersionEdit {
        VersionEdit::default()
    }

    pub fn add_file(&mut self, level: Level, file: NewFile) {
        self.new_files.push((level, file));
    }

    pub fn delete_file(&mut self, level: Level, file_num: FileNum) {
        self.deleted.insert((level, file_num));
    }

    pub fn set_comparator_name(&mut self, name: &str) {
        self.comparator = Some(name.to_owned());
    }

    /// The comparator name recorded in this edit, if any.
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

    /// Encodes this edit into a buffer.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(256);

        if let Some(name) = &self.comparator {
            put_tag(&mut out, Tag::Comparator);
            put_blob(&mut out, name.as_bytes());
        }
        let numbers = [
            (Tag::LogNumber, self.log_number),
            (Tag::PrevLogNumber, self.prev_log_number),
        ];
        for (tag, number) in numbers {
            if let Some(number) = number {
                put_tag(&mut out, tag);
                put_varint(&mut out, number.map_or(0, FileNum::get));
            }
        }
        if let Some(next) = self.next_file_number {
            put_tag(&mut out, Tag::NextFileNumber);
            put_varint(&mut out, next.get());
        }
        if let Some(seq) = self.last_seq {
            put_tag(&mut out, Tag::LastSequence);
            put_varint(&mut out, seq.get());
        }
        for pointer in &self.compaction_ptrs {
            put_tag(&mut out, Tag::CompactPointer);
            put_level(&mut out, pointer.level);
            put_key(&mut out, &pointer.key);
        }
        for &(level, num) in &self.deleted {
            put_tag(&mut out, Tag::DeletedFile);
            put_level(&mut out, level);
            put_varint(&mut out, num.get());
        }
        for (level, file) in &self.new_files {
            put_tag(&mut out, Tag::NewFile);
            put_level(&mut out, *level);
            put_varint(&mut out, file.num.get());
            put_varint(&mut out, file.size);
            put_key(&mut out, &file.smallest);
            put_key(&mut out, &file.largest);
        }
        out
    }

    /// Decodes a MANIFEST record.
    ///
    /// # Errors
    ///
    /// Fails with `Corruption` if the record is truncated, names an unknown tag, or holds an
    /// out-of-range value.
    pub fn decode_from(record: &[u8]) -> Result<VersionEdit> {
        let mut fields = Fields { rest: record };
        let mut edit = VersionEdit::new();
        while !fields.rest.is_empty() {
            let code: u32 = fields.varint("tag")?;
            let tag = Tag::from_code(code)
                .ok_or_else(|| corrupt(format_args!("Invalid tag number {code}")))?;
            edit.read_field(tag, &mut fields)?;
        }
        Ok(edit)
    }

    fn read_field(&mut self, tag: Tag, fields: &mut Fields<'_>) -> Result<()> {
        match tag {
            Tag::Comparator => {
                let name = std::str::from_utf8(fields.blob("comparator")?)
                    .map_err(|_| corrupt("Bad comparator encoding"))?;
                self.comparator = Some(name.to_owned());
            }
            Tag::LogNumber => {
                self.log_number = Some(fields.optional_file_num("log number")?);
            }
            Tag::PrevLogNumber => {
                self.prev_log_number = Some(fields.optional_file_num("prev log number")?);
            }
            Tag::NextFileNumber => {
                self.next_file_number = Some(fields.file_num("next file number")?);
            }
            Tag::LastSequence => {
                let raw = fields.varint("last sequence")?;
                let seq = SequenceNumber::new(raw)
                    .ok_or_else(|| corrupt(format_args!("Last sequence {raw} out of range")))?;
                self.last_seq = Some(seq);
            }
            Tag::CompactPointer => {
                let level = fields.level()?;
                let key = fields.internal_key("compaction pointer")?;
                self.compaction_ptrs.push(CompactionPointer { level, key });
            }
            Tag::DeletedFile => {
                let level = fields.level()?;
                let num = fields.file_num("deleted file number")?;
                self.deleted.insert((level, num));
            }
            Tag::NewFile => {
                let level = fields.level()?;
                let file = NewFile {
                    num: fields.file_num("new file number")?,
                    size: fields.varint("new file size")?,
                    smallest: fields.internal_key("smallest")?,
                    largest: fields.internal_key("largest")?,
                };
                self.new_files.push((level, file));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
