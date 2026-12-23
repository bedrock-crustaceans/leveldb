#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::engine::memtable::MemTable;
use crate::util::coding::put_varint;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::ValueType;
use crate::util::types::SequenceNumber;
use integer_encoding::{FixedInt, VarInt};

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
///
/// A batch can be collected from [`BatchOp`]s, or from key and value pairs to put:
///
/// ```
/// use leveldb::{BatchOp, WriteBatch};
///
/// let mut batch: WriteBatch = [("a", "1"), ("b", "2")].into_iter().collect();
/// batch.delete("c");
/// assert_eq!(batch.len(), 3);
///
/// let puts = batch.iter().filter(|op| matches!(op, BatchOp::Put { .. }));
/// assert_eq!(puts.collect::<WriteBatch>().len(), 2);
/// ```
#[derive(Clone)]
pub struct WriteBatch {
    entries: Vec<u8>,
}

/// One operation of a [`WriteBatch`], as yielded by [`WriteBatch::iter`].
///
/// This enum is exhaustive on purpose: the LevelDB format has no other
/// operations, and code that replays a batch must not skip one.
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

    /// Adds a put of `key` with `value`. A write of a batch with `u32::MAX` or more entries, or of
    /// more than 3 GiB, fails with `InvalidArgument`.
    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) {
        self.entries.push(ValueType::Value as u8);
        push_length_prefixed(&mut self.entries, key.as_ref());
        push_length_prefixed(&mut self.entries, value.as_ref());
        self.set_count(self.count().saturating_add(1));
    }

    /// Adds a delete of `key`.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) {
        self.entries.push(ValueType::Deletion as u8);
        push_length_prefixed(&mut self.entries, key.as_ref());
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

    /// Returns how many operations are in the batch.
    #[must_use]
    pub fn len(&self) -> usize {
        self.count() as usize
    }

    /// Whether the batch holds no operations.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    pub(crate) fn count(&self) -> u32 {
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
                format!("WriteBatch sequence number {seq} out of range"),
            ),
        }
    }

    /// Returns the batch's operations in the order they were added.
    #[must_use]
    pub fn iter(&self) -> BatchIter<'_> {
        BatchIter(self.records())
    }

    pub(crate) fn records(&self) -> Records<'_> {
        Records {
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
                Some(value) => memtable.add(seq, ValueType::Value, key, value),
                None => memtable.add(seq, ValueType::Deletion, key, b""),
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

impl<'a> Extend<BatchOp<'a>> for WriteBatch {
    fn extend<I: IntoIterator<Item = BatchOp<'a>>>(&mut self, ops: I) {
        for op in ops {
            match op {
                BatchOp::Put { key, value } => self.put(key, value),
                BatchOp::Delete { key } => self.delete(key),
            }
        }
    }
}

impl<K: AsRef<[u8]>, V: AsRef<[u8]>> Extend<(K, V)> for WriteBatch {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, puts: I) {
        for (key, value) in puts {
            self.put(key, value);
        }
    }
}

impl<T> FromIterator<T> for WriteBatch
where
    WriteBatch: Extend<T>,
{
    fn from_iter<I: IntoIterator<Item = T>>(items: I) -> WriteBatch {
        let mut batch = WriteBatch::new();
        batch.extend(items);
        batch
    }
}

impl<'a> IntoIterator for &'a WriteBatch {
    type Item = BatchOp<'a>;
    type IntoIter = BatchIter<'a>;

    fn into_iter(self) -> BatchIter<'a> {
        self.iter()
    }
}

/// The operations of a [`WriteBatch`], from [`WriteBatch::iter`].
#[derive(Clone, Debug)]
pub struct BatchIter<'a>(Records<'a>);

impl<'a> Iterator for BatchIter<'a> {
    type Item = BatchOp<'a>;

    fn next(&mut self) -> Option<BatchOp<'a>> {
        let (key, value) = self.0.next()?.ok()?;
        Some(match value {
            Some(value) => BatchOp::Put { key, value },
            None => BatchOp::Delete { key },
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Records<'a> {
    rest: &'a [u8],
}

impl<'a> Records<'a> {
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
            Ok(ValueType::Value) => {
                let key = self.take_prefixed()?;
                Ok((key, Some(self.take_prefixed()?)))
            }
            Ok(ValueType::Deletion) => Ok((self.take_prefixed()?, None)),
            Err(_) => err(ErrorKind::Corruption, "unknown WriteBatch tag"),
        }
    }
}

impl<'a> Iterator for Records<'a> {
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
mod proptests;
