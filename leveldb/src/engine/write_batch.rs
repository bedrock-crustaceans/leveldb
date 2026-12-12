#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::engine::memtable::MemTable;
use crate::integer_encoding::{FixedInt, VarInt};
use crate::util::coding::put_varint;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::ValueType;
use crate::util::types::SequenceNumber;

use std::fmt;

const SEQUENCE_WIDTH: usize = 8;
const COUNT_WIDTH: usize = 4;
const COUNT_OFFSET: usize = SEQUENCE_WIDTH;
const HEADER_SIZE: usize = COUNT_OFFSET + COUNT_WIDTH;

/// A set of puts and deletes that `Db::write` applies atomically.
///
/// The serialized form ([`as_bytes`](WriteBatch::as_bytes)) is the LevelDB write-ahead log format.
/// A 12-byte header holds the sequence number (8 bytes) and the record count (4 bytes). Each record
/// is a 1-byte tag, a varint key length and the key, then for puts a varint value length and the
/// value.
#[derive(Clone)]
pub struct WriteBatch {
    entries: Vec<u8>,
}

/// One operation of a [`WriteBatch`], as yielded by [`WriteBatch::iter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchOp<'a> {
    /// Sets `key` to `value`.
    Put {
        /// The key to set.
        key: &'a [u8],
        /// The value to store under the key.
        value: &'a [u8],
    },
    /// Removes `key`.
    Delete {
        /// The key to remove.
        key: &'a [u8],
    },
}

impl WriteBatch {
    /// Returns an empty batch.
    #[must_use]
    pub fn new() -> WriteBatch {
        let mut entries = Vec::with_capacity(128);
        entries.resize(HEADER_SIZE, 0);
        WriteBatch { entries }
    }

    /// Parses a serialized batch, such as one returned by [`as_bytes`](WriteBatch::as_bytes).
    /// The header's sequence number is kept, but `Db::write` replaces it.
    ///
    /// # Errors
    ///
    /// Returns a `Corruption` error unless `bytes` holds a header and exactly as many
    /// well-formed records as the header's count.
    pub fn from_bytes(bytes: &[u8]) -> Result<WriteBatch> {
        let mut batch = WriteBatch {
            entries: Vec::new(),
        };
        batch.set_contents(bytes)?;
        batch.validate()?;
        Ok(batch)
    }

    /// Returns the batch's serialized form (see [`WriteBatch`]).
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.entries
    }

    pub(crate) fn set_contents(&mut self, from: &[u8]) -> Result<()> {
        if from.len() < HEADER_SIZE {
            return err(ErrorKind::Corruption, "malformed WriteBatch (too small)");
        }
        self.entries.clear();
        self.entries.extend_from_slice(from);
        Ok(())
    }

    /// Adds a put of `key` with `value`. A write of a batch with `u32::MAX` or more entries fails with
    /// `InvalidArgument`.
    pub fn put(&mut self, key: &[u8], value: &[u8]) {
        self.entries.push(ValueType::TypeValue as u8);
        push_length_prefixed(&mut self.entries, key);
        push_length_prefixed(&mut self.entries, value);
        self.set_count(self.count().saturating_add(1));
    }

    /// Adds a delete of `key`.
    pub fn delete(&mut self, key: &[u8]) {
        self.entries.push(ValueType::TypeDeletion as u8);
        push_length_prefixed(&mut self.entries, key);
        self.set_count(self.count().saturating_add(1));
    }

    /// Empties the batch so it can be reused.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.entries.resize(HEADER_SIZE, 0);
    }

    /// Returns the size of the batch's serialized form in bytes. An empty batch is its 12-byte
    /// header.
    #[must_use]
    pub fn approximate_size(&self) -> usize {
        self.entries.len()
    }

    fn set_count(&mut self, count: u32) {
        if let Some(slot) = self
            .entries
            .get_mut(COUNT_OFFSET..HEADER_SIZE)
            .and_then(|field| <&mut [u8; COUNT_WIDTH]>::try_from(field).ok())
        {
            *slot = count.to_le_bytes();
        }
    }

    /// Returns how many operations are in a batch.
    #[must_use]
    pub fn count(&self) -> u32 {
        self.entries
            .get(COUNT_OFFSET..HEADER_SIZE)
            .and_then(u32::decode_fixed)
            .unwrap_or_default()
    }

    pub(crate) fn set_sequence(&mut self, sequence: SequenceNumber) {
        if let Some(slot) = self
            .entries
            .get_mut(..SEQUENCE_WIDTH)
            .and_then(|field| <&mut [u8; SEQUENCE_WIDTH]>::try_from(field).ok())
        {
            *slot = sequence.get().to_le_bytes();
        }
    }

    pub(crate) fn sequence(&self) -> Result<SequenceNumber> {
        let Some(seq) = self
            .entries
            .get(..SEQUENCE_WIDTH)
            .and_then(u64::decode_fixed)
        else {
            return err(ErrorKind::Corruption, "WriteBatch has no header");
        };
        match SequenceNumber::new(seq) {
            Some(seq) => Ok(seq),
            None => err(
                ErrorKind::Corruption,
                &format!("WriteBatch sequence number {seq} out of range"),
            ),
        }
    }

    /// Returns the batch's operations in the order they were added.
    pub fn iter(&self) -> impl Iterator<Item = BatchOp<'_>> {
        self.records()
            .map_while(Result::ok)
            .map(|(key, value)| match value {
                Some(value) => BatchOp::Put { key, value },
                None => BatchOp::Delete { key },
            })
    }

    pub(crate) fn records(&self) -> WriteBatchIter<'_> {
        WriteBatchIter {
            rest: self.entries.get(HEADER_SIZE..).unwrap_or_default(),
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        let mut found: u32 = 0;
        for entry in self.records() {
            entry?;
            found = found.saturating_add(1);
        }
        if found == self.count() {
            Ok(())
        } else {
            err(ErrorKind::Corruption, "WriteBatch has wrong count")
        }
    }

    pub(crate) fn insert_into_memtable(
        &self,
        first: SequenceNumber,
        memtable: &mut MemTable,
    ) -> Result<u32> {
        let mut found: u32 = 0;
        let mut duplicates: u32 = 0;
        for entry in self.records() {
            let (key, value) = entry?;
            let Some(seq) = first.checked_add(found.into()) else {
                return err(
                    ErrorKind::Corruption,
                    "WriteBatch sequence numbers out of range",
                );
            };
            found = found.saturating_add(1);
            let inserted = match value {
                Some(value) => memtable.add(seq, ValueType::TypeValue, key, value),
                None => memtable.add(seq, ValueType::TypeDeletion, key, b""),
            };
            if !inserted {
                duplicates = duplicates.saturating_add(1);
            }
        }
        if found != self.count() {
            return err(ErrorKind::Corruption, "WriteBatch has wrong count");
        }
        Ok(duplicates)
    }

    #[cfg(test)]
    pub(crate) fn encode(mut self, seq: SequenceNumber) -> Vec<u8> {
        self.set_sequence(seq);
        self.entries
    }

    /// Appends the entries of `src` after this batch's own, leaving `src` unchanged.
    pub fn append(&mut self, src: &WriteBatch) {
        let total = self.count().saturating_add(src.count());
        self.entries
            .extend_from_slice(src.entries.get(HEADER_SIZE..).unwrap_or_default());
        self.set_count(total);
    }
}

fn push_length_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) {
    put_varint(buf, bytes.len());
    buf.extend_from_slice(bytes);
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for WriteBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("WriteBatch")
            .field(&self.iter().collect::<Vec<_>>())
            .finish()
    }
}

pub(crate) struct WriteBatchIter<'a> {
    rest: &'a [u8],
}

impl<'a> WriteBatchIter<'a> {
    fn take_prefixed(&mut self) -> Result<&'a [u8]> {
        let Some((len, width)) = usize::decode_var(self.rest) else {
            return err(ErrorKind::Corruption, "bad WriteBatch length prefix");
        };
        let payload = self
            .rest
            .get(width..)
            .and_then(|after| after.split_at_checked(len));
        let Some((bytes, rest)) = payload else {
            return err(ErrorKind::Corruption, "truncated WriteBatch record");
        };
        self.rest = rest;
        Ok(bytes)
    }

    fn take_record(&mut self, tag: u8) -> Result<(&'a [u8], Option<&'a [u8]>)> {
        match ValueType::try_from(tag) {
            Ok(ValueType::TypeValue) => {
                let key = self.take_prefixed()?;
                Ok((key, Some(self.take_prefixed()?)))
            }
            Ok(ValueType::TypeDeletion) => Ok((self.take_prefixed()?, None)),
            Err(_) => err(ErrorKind::Corruption, "unknown WriteBatch tag"),
        }
    }
}

impl<'a> Iterator for WriteBatchIter<'a> {
    type Item = Result<(&'a [u8], Option<&'a [u8]>)>;

    fn next(&mut self) -> Option<Self::Item> {
        let (&tag, after_tag) = self.rest.split_first()?;
        self.rest = after_tag;
        let record = self.take_record(tag);
        if record.is_err() {
            self.rest = &[];
        }
        Some(record)
    }
}

#[cfg(test)]
mod golden;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::options;
    use proptest::prelude::*;

    type Op = (Vec<u8>, Option<Vec<u8>>);

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let bytes = || proptest::collection::vec(any::<u8>(), 0..64);
        proptest::collection::vec((bytes(), proptest::option::of(bytes())), 0..30)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn arbitrary_bytes_are_handled(noise in proptest::collection::vec(any::<u8>(), 0..512)) {
            let mut batch = WriteBatch::new();
            let _ = batch.set_contents(&noise);
            let _ = (batch.count(), batch.sequence());
            batch.records().for_each(drop);
            let mut memtable = MemTable::new(options::for_test().cmp);
            let _ = batch.insert_into_memtable(SequenceNumber::of(1), &mut memtable);
            batch.put(b"k", b"v");
            batch.delete(b"k");
        }

        #[test]
        fn encoded_batches_decode_to_their_ops(ops in ops()) {
            let mut batch = WriteBatch::new();
            for (key, value) in &ops {
                match value {
                    Some(value) => batch.put(key, value),
                    None => batch.delete(key),
                }
            }
            let reread = WriteBatch::from_bytes(&batch.encode(SequenceNumber::of(42))).unwrap();
            prop_assert_eq!(reread.count() as usize, ops.len());
            prop_assert_eq!(reread.sequence().unwrap(), SequenceNumber::of(42));
            let decoded: Vec<Op> = reread
                .records()
                .map(|record| {
                    let (key, value) = record.unwrap();
                    (key.to_vec(), value.map(<[u8]>::to_vec))
                })
                .collect();
            prop_assert_eq!(decoded, ops);
        }
    }
}
