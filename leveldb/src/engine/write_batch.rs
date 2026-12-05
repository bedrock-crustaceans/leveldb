use crate::engine::memtable::MemTable;
use crate::integer_encoding::{FixedInt, VarInt};
use crate::util::coding::put_varint;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::ValueType;
use crate::util::types::SequenceNumber;

use std::fmt;

const SEQNUM_OFFSET: usize = 0;
const COUNT_OFFSET: usize = 8;
const HEADER_SIZE: usize = 12;

/// A set of puts and deletes that `Db::write` applies atomically.
///
/// The serialized form ([`as_bytes`](WriteBatch::as_bytes)) is LevelDB's, as stored in the
/// write-ahead log (with the respective length in bytes):
///
/// [seq: 8, count: 4] followed by `count` records of
/// [tag: 1, keylen: ~var, key: keylen, vallen: ~var, val: vallen]
///
/// The 12-byte header is always present.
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
        let mut v = Vec::with_capacity(128);
        v.resize(HEADER_SIZE, 0);

        WriteBatch { entries: v }
    }

    /// Parses a serialized batch, such as one returned by [`as_bytes`](WriteBatch::as_bytes).
    /// The header's sequence number is kept, but `Db::write` replaces it.
    ///
    /// # Errors
    ///
    /// Returns a `Corruption` error unless `bytes` holds a header and exactly as many
    /// well-formed records as the header's count.
    pub fn from_bytes(bytes: &[u8]) -> Result<WriteBatch> {
        let mut batch = WriteBatch::new();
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

    /// Adds an entry to a `WriteBatch`, to be added to the database. A batch holds fewer than
    /// `u32::MAX` entries; a write of one that reaches it fails with `InvalidArgument`.
    pub fn put(&mut self, k: &[u8], v: &[u8]) {
        self.entries.push(ValueType::TypeValue as u8);
        push_length_prefixed(&mut self.entries, k);
        push_length_prefixed(&mut self.entries, v);

        let c = self.count();
        self.set_count(c.saturating_add(1));
    }

    /// Marks an entry to be deleted from the database.
    pub fn delete(&mut self, k: &[u8]) {
        self.entries.push(ValueType::TypeDeletion as u8);
        push_length_prefixed(&mut self.entries, k);

        let c = self.count();
        self.set_count(c.saturating_add(1));
    }

    /// Clear the contents of a `WriteBatch`, resetting it back to an empty (header-only) batch
    /// that can be reused for further `put`/`delete`/`append` calls.
    ///
    /// NOTE: must resize back to `HEADER_SIZE` rather than just clearing the buffer.
    /// `put`/`delete`/`count`/`set_count` all assume the header is always present (indices 0..12
    /// exist); clearing without restoring it would make a subsequent `put`/`delete` panic in
    /// `set_count` once the header-less buffer stayed shorter than `HEADER_SIZE`, or silently
    /// mis-set the count at the wrong offset for a large enough put/delete. This matters for
    /// callers (such as group commit) that reuse a batch via `clear()` followed by further
    /// `put`/`delete` calls.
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

    fn set_count(&mut self, c: u32) {
        if let Some(slot) = self.entries.get_mut(COUNT_OFFSET..COUNT_OFFSET + 4) {
            slot.copy_from_slice(&c.to_le_bytes());
        }
    }

    /// Returns how many operations are in a batch.
    #[must_use]
    pub fn count(&self) -> u32 {
        self.entries
            .get(COUNT_OFFSET..COUNT_OFFSET + 4)
            .and_then(u32::decode_fixed)
            .unwrap_or_default()
    }

    pub(crate) fn set_sequence(&mut self, s: SequenceNumber) {
        if let Some(slot) = self.entries.get_mut(SEQNUM_OFFSET..SEQNUM_OFFSET + 8) {
            slot.copy_from_slice(&s.get().to_le_bytes());
        }
    }

    pub(crate) fn sequence(&self) -> Result<SequenceNumber> {
        let Some(seq) = self
            .entries
            .get(SEQNUM_OFFSET..SEQNUM_OFFSET + 8)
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
            batch: self,
            ix: HEADER_SIZE,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        let mut found: u32 = 0;
        for entry in self.records() {
            entry?;
            found = found.saturating_add(1);
        }
        if found != self.count() {
            return err(ErrorKind::Corruption, "WriteBatch has wrong count");
        }
        Ok(())
    }

    pub(crate) fn insert_into_memtable(
        &self,
        first: SequenceNumber,
        mt: &mut MemTable,
    ) -> Result<u32> {
        let mut found: u32 = 0;
        let mut duplicates: u32 = 0;
        for entry in self.records() {
            let (k, v) = entry?;
            let Some(seq) = first.checked_add(found.into()) else {
                return err(
                    ErrorKind::Corruption,
                    "WriteBatch sequence numbers out of range",
                );
            };
            found += 1;
            let inserted = match v {
                Some(v_) => mt.add(seq, ValueType::TypeValue, k, v_),
                None => mt.add(seq, ValueType::TypeDeletion, k, b""),
            };
            if !inserted {
                duplicates += 1;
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
    batch: &'a WriteBatch,
    ix: usize,
}

impl<'a> WriteBatchIter<'a> {
    fn read_length_prefixed(&mut self) -> Result<&'a [u8]> {
        let buf = &self.batch.entries;
        let Some((len, l)) = buf.get(self.ix..).and_then(usize::decode_var) else {
            return err(ErrorKind::Corruption, "bad WriteBatch length prefix");
        };
        self.ix += l;
        let Some(s) = self
            .ix
            .checked_add(len)
            .and_then(|end| buf.get(self.ix..end))
        else {
            return err(ErrorKind::Corruption, "truncated WriteBatch record");
        };
        self.ix += len;
        Ok(s)
    }
}

impl<'a> Iterator for WriteBatchIter<'a> {
    type Item = Result<(&'a [u8], Option<&'a [u8]>)>;
    fn next(&mut self) -> Option<Self::Item> {
        let &tag = self.batch.entries.get(self.ix)?;
        self.ix += 1;

        if tag == ValueType::TypeValue as u8 {
            let k = match self.read_length_prefixed() {
                Ok(k) => k,
                Err(e) => {
                    self.ix = self.batch.entries.len();
                    return Some(Err(e));
                }
            };
            let v = match self.read_length_prefixed() {
                Ok(v) => v,
                Err(e) => {
                    self.ix = self.batch.entries.len();
                    return Some(Err(e));
                }
            };
            Some(Ok((k, Some(v))))
        } else if tag == ValueType::TypeDeletion as u8 {
            let k = match self.read_length_prefixed() {
                Ok(k) => k,
                Err(e) => {
                    self.ix = self.batch.entries.len();
                    return Some(Err(e));
                }
            };
            Some(Ok((k, None)))
        } else {
            self.ix = self.batch.entries.len();
            Some(err(ErrorKind::Corruption, "unknown WriteBatch tag"))
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::engine::memtable::MemTable;
    use crate::options;
    use proptest::prelude::*;

    fn memtable_for_test() -> MemTable {
        MemTable::new(options::for_test().cmp)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn write_batch_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..512),
        ) {
            let mut b = WriteBatch::new();
            let _ = b.set_contents(&data);

            let _ = b.count();
            let _ = b.sequence();

            for entry in b.records() {
                let _ = entry;
            }

            let mut mt = memtable_for_test();
            let _ = b.insert_into_memtable(SequenceNumber::of(1), &mut mt);

            b.put(b"k", b"v");
            b.delete(b"k");
        }

        #[test]
        fn write_batch_roundtrip(
            ops in proptest::collection::vec(
                (any::<bool>(),
                 proptest::collection::vec(any::<u8>(), 0..64),
                 proptest::collection::vec(any::<u8>(), 0..64)),
                0..30
            ),
        ) {
            let mut b = WriteBatch::new();
            let mut expected: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();

            for (is_put, k, v) in &ops {
                if *is_put {
                    b.put(k, v);
                    expected.push((k.clone(), Some(v.clone())));
                } else {
                    b.delete(k);
                    expected.push((k.clone(), None));
                }
            }

            let encoded = b.encode(SequenceNumber::of(42));

            let mut b2 = WriteBatch::new();
            b2.set_contents(&encoded).unwrap();
            assert_eq!(b2.count() as usize, expected.len());
            assert_eq!(b2.sequence().unwrap(), SequenceNumber::of(42));

            let recovered: Vec<(Vec<u8>, Option<Vec<u8>>)> = b2.records()
                .map(|r| {
                    let (k, v) = r.expect("roundtrip entry must be Ok");
                    (k.to_vec(), v.map(<[u8]>::to_vec))
                })
                .collect();
            assert_eq!(recovered, expected);
        }
    }
}
