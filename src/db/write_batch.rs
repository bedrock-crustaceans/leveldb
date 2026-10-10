use crate::db::memtable::MemTable;
use crate::integer_encoding::{FixedInt, VarInt};
use crate::util::error::{Result, StatusCode, err};
use crate::util::key_types::ValueType;
use crate::util::types::SequenceNumber;

use std::fmt;

const SEQNUM_OFFSET: usize = 0;
const COUNT_OFFSET: usize = 8;
const HEADER_SIZE: usize = 12;

/// A set of puts and deletes that [`DB::write`](crate::DB::write) applies atomically.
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
    Put { key: &'a [u8], value: &'a [u8] },
    Delete { key: &'a [u8] },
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
    /// The header's sequence number is kept, but [`DB::write`](crate::DB::write) replaces it.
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

    /// Initializes a `WriteBatch` with a serialized `WriteBatch`.
    ///
    /// Contents too short to hold the 12-byte header are rejected with `Corruption` and leave the
    /// batch unchanged. The records themselves are not checked here, so recovery can replay a
    /// damaged log record up to its first bad entry: `DB::write` rejects a malformed batch, and
    /// `insert_into_memtable` reports one as `Corruption`. Use `from_bytes` for a checked parse.
    pub(crate) fn set_contents(&mut self, from: &[u8]) -> Result<()> {
        if from.len() < HEADER_SIZE {
            return err(StatusCode::Corruption, "malformed WriteBatch (too small)");
        }
        self.entries.clear();
        self.entries.extend_from_slice(from);
        Ok(())
    }

    /// Adds an entry to a `WriteBatch`, to be added to the database.
    pub fn put(&mut self, k: &[u8], v: &[u8]) {
        self.entries.push(ValueType::TypeValue as u8);
        push_length_prefixed(&mut self.entries, k);
        push_length_prefixed(&mut self.entries, v);

        let c = self.count();
        self.set_count(c + 1);
    }

    /// Marks an entry to be deleted from the database.
    pub fn delete(&mut self, k: &[u8]) {
        self.entries.push(ValueType::TypeDeletion as u8);
        push_length_prefixed(&mut self.entries, k);

        let c = self.count();
        self.set_count(c + 1);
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
        self.entries[COUNT_OFFSET..COUNT_OFFSET + 4].copy_from_slice(&c.encode_fixed_light());
    }

    /// Returns how many operations are in a batch.
    #[must_use]
    // Cannot panic: `entries` always holds a full header, and a 4-byte slice always decodes.
    #[allow(clippy::missing_panics_doc)]
    pub fn count(&self) -> u32 {
        u32::decode_fixed(&self.entries[COUNT_OFFSET..COUNT_OFFSET + 4]).unwrap()
    }

    #[cfg(test)]
    fn set_sequence(&mut self, s: SequenceNumber) {
        self.entries[SEQNUM_OFFSET..SEQNUM_OFFSET + 8]
            .copy_from_slice(&s.get().encode_fixed_light());
    }

    /// Returns the sequence number stored in the batch header, or `Corruption` if it is out of
    /// range (a batch read back from a damaged log may hold one).
    pub(crate) fn sequence(&self) -> Result<SequenceNumber> {
        let seq = u64::decode_fixed(&self.entries[SEQNUM_OFFSET..SEQNUM_OFFSET + 8]).unwrap();
        match SequenceNumber::new(seq) {
            Some(seq) => Ok(seq),
            None => err(
                StatusCode::Corruption,
                &format!("WriteBatch sequence number {seq} out of range"),
            ),
        }
    }

    /// Returns the batch's operations in the order they were added.
    pub fn iter(&self) -> impl Iterator<Item = BatchOp<'_>> {
        // Every batch built through the public API (`new`, `put`, `delete`, `append`,
        // `from_bytes`) is well-formed, so decoding cannot fail here.
        self.records()
            .map_while(Result::ok)
            .map(|(key, value)| match value {
                Some(value) => BatchOp::Put { key, value },
                None => BatchOp::Delete { key },
            })
    }

    /// Decodes the records one by one, reporting a malformed one as `Corruption` (a batch read
    /// back from a damaged log may hold one).
    pub(crate) fn records(&self) -> WriteBatchIter<'_> {
        WriteBatchIter {
            batch: self,
            ix: HEADER_SIZE,
        }
    }

    /// Checks that the batch holds exactly `count()` well-formed records.
    pub(crate) fn validate(&self) -> Result<()> {
        let mut found: u32 = 0;
        for entry in self.records() {
            entry?;
            found += 1;
        }
        if found != self.count() {
            return err(StatusCode::Corruption, "WriteBatch has wrong count");
        }
        Ok(())
    }

    /// Decodes every record in the batch and inserts it into `mt`. The batch may
    /// originate from on-disk (untrusted-after-corruption) bytes during WAL
    /// replay, so any malformed record results in a `Corruption` error rather
    /// than a panic or a silently corrupt memtable.
    ///
    /// An entry whose (key, sequence number, type) is already in `mt` can only come from a
    /// replayed log that repeats a record. Re-inserting it would change nothing, so it is
    /// skipped; the number of skipped entries is returned.
    pub(crate) fn insert_into_memtable(&self, first: SequenceNumber, mt: &MemTable) -> Result<u32> {
        let mut found: u32 = 0;
        let mut duplicates: u32 = 0;
        for entry in self.records() {
            let (k, v) = entry?;
            let Some(seq) = first.checked_add(found.into()) else {
                return err(
                    StatusCode::Corruption,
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
            return err(StatusCode::Corruption, "WriteBatch has wrong count");
        }
        Ok(duplicates)
    }

    #[cfg(test)]
    pub(crate) fn encode(mut self, seq: SequenceNumber) -> Vec<u8> {
        self.set_sequence(seq);
        self.entries
    }

    /// Returns the serialized batch bytes with `seq` written into the header, WITHOUT consuming the
    /// batch. Used by the group-commit path, which must both append these bytes to the WAL and
    /// insert the batch into the memtable from a shared `&WriteBatch`.
    pub(crate) fn encode_with_seq(&self, seq: SequenceNumber) -> Vec<u8> {
        let mut bytes = self.entries.clone();
        bytes[SEQNUM_OFFSET..SEQNUM_OFFSET + 8].copy_from_slice(&seq.get().encode_fixed_light());
        bytes
    }

    /// Appends the entries of `src` after this batch's own, leaving `src` unchanged.
    pub fn append(&mut self, src: &WriteBatch) {
        let total = self.count().wrapping_add(src.count());
        self.entries.extend_from_slice(&src.entries[HEADER_SIZE..]);
        self.set_count(total);
    }
}

/// Appends `bytes` to `buf`, preceded by their length as a varint.
fn push_length_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) {
    let mut len = [0; 10];
    let n = bytes.len().encode_var(&mut len);
    buf.extend_from_slice(&len[..n]);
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
    /// Reads a length-prefixed slice starting at `self.ix`, advancing `ix` past
    /// it. Returns `Corruption` (rather than panicking or underflowing) if the
    /// varint length or the payload runs past the end of the buffer.
    fn read_length_prefixed(&mut self) -> Result<&'a [u8]> {
        let buf = &self.batch.entries;
        let Some((len, l)) = usize::decode_var(&buf[self.ix..]) else {
            return err(StatusCode::Corruption, "bad WriteBatch length prefix");
        };
        self.ix += l;
        // `len` is decoded from untrusted bytes and can be arbitrarily large
        // (up to usize::MAX). Use checked arithmetic so a corrupt length prefix
        // yields Corruption instead of overflowing (debug) or wrapping past the
        // bounds check and panicking on the slice index (release).
        match self.ix.checked_add(len) {
            Some(end) if end <= buf.len() => {}
            _ => return err(StatusCode::Corruption, "truncated WriteBatch record"),
        }
        let s = &buf[self.ix..self.ix + len];
        self.ix += len;
        Ok(s)
    }
}

/// The iterator also plays the role of the decoder. Each item is a `Result`:
/// decoding a malformed record yields `Err(Corruption)`. After such an error
/// the iterator is exhausted (the byte position is no longer trustworthy).
impl<'a> Iterator for WriteBatchIter<'a> {
    type Item = Result<(&'a [u8], Option<&'a [u8]>)>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.ix >= self.batch.entries.len() {
            return None;
        }

        let tag = self.batch.entries[self.ix];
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
            // Any other tag is corruption; do NOT treat it as a deletion.
            self.ix = self.batch.entries.len();
            Some(err(StatusCode::Corruption, "unknown WriteBatch tag"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integer_encoding::VarIntWriter;
    use crate::util::types::SequenceNumber;
    use std::iter::Iterator;

    #[test]
    fn test_write_batch() {
        let mut b = WriteBatch::new();
        let entries: [(&[u8], &[u8]); 5] = [
            (b"abc", b"def"),
            (b"123", b"456"),
            (b"xxx", b"yyy"),
            (b"zzz", b""),
            (b"010", b""),
        ];

        for &(k, v) in &entries {
            if v.is_empty() {
                b.delete(k);
            } else {
                b.put(k, v);
            }
        }

        eprintln!("{:?}", b.entries);
        assert_eq!(b.approximate_size(), 49);
        assert_eq!(b.records().count(), 5);

        let mut i = 0;

        for entry in b.records() {
            let (k, v) = entry.unwrap();
            assert_eq!(k, entries[i].0);

            match v {
                None => assert!(entries[i].1.is_empty()),
                Some(v_) => assert_eq!(v_, entries[i].1),
            }

            i += 1;
        }

        assert_eq!(i, 5);
        assert_eq!(b.encode(SequenceNumber::of(1)).len(), 49);
    }

    fn memtable_for_test() -> MemTable {
        MemTable::new(crate::options::for_test().cmp)
    }

    /// Happy-path regression: a normal put/delete batch round-trips through the
    /// iterator and inserts into a memtable correctly.
    #[test]
    fn test_insert_into_memtable_happy() {
        let mut b = WriteBatch::new();
        b.put(b"key1", b"val1");
        b.delete(b"key2");
        b.put(b"key3", b"val3");
        assert_eq!(b.count(), 3);

        let mt = memtable_for_test();
        b.insert_into_memtable(SequenceNumber::of(10), &mt).unwrap();
        // 3 entries inserted at sequence 10, 11, 12.
        assert_eq!(mt.len(), 3);
    }

    /// Replaying the same batch twice (a WAL that repeats a record) skips and counts the
    /// repeated entries instead of panicking; entries not yet present are still inserted.
    #[test]
    fn test_insert_into_memtable_duplicate() {
        let mut b = WriteBatch::new();
        b.put(b"key1", b"val1");
        b.delete(b"key2");

        let mt = memtable_for_test();
        assert_eq!(b.insert_into_memtable(SequenceNumber::of(10), &mt), Ok(0));
        b.put(b"key3", b"val3");
        assert_eq!(b.insert_into_memtable(SequenceNumber::of(10), &mt), Ok(2));
        assert_eq!(mt.len(), 3);
    }

    /// A header sequence number past 2^56 - 1, or one that leaves no room for every record, is
    /// corrupt: it would not fit into the entries' tags.
    #[test]
    fn test_out_of_range_sequence_is_corruption() {
        let mut b = WriteBatch::new();
        b.put(b"k1", b"v");
        b.put(b"k2", b"v");

        let mut bytes = b.as_bytes().to_vec();
        bytes[..8].copy_from_slice(&(1u64 << 56).to_le_bytes());
        let mut corrupt = WriteBatch::new();
        corrupt.set_contents(&bytes).unwrap();
        assert_eq!(corrupt.sequence().unwrap_err().code, StatusCode::Corruption);

        let mt = memtable_for_test();
        let r = b.insert_into_memtable(SequenceNumber::MAX, &mt);
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
        // The entry that fits is inserted, as with any other malformed batch.
        assert_eq!(mt.len(), 1);
    }

    /// (a) Contents shorter than the 12-byte header are rejected and leave the batch as it was,
    /// so its own methods keep working.
    #[test]
    fn test_set_contents_rejects_short_header() {
        let mut b = WriteBatch::new();
        b.put(b"k", b"v");
        let r = b.set_contents(&[0u8; 5]);
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
        assert_eq!(b.count(), 1);

        b.put(b"k2", b"v2");
        b.delete(b"k");
        assert_eq!(b.count(), 3);
        let mt = memtable_for_test();
        b.insert_into_memtable(SequenceNumber::of(1), &mt).unwrap();
        assert_eq!(mt.len(), 3);
    }

    /// (b) A batch with a bad tag byte reports Corruption and does NOT insert a
    /// bogus deletion.
    #[test]
    fn test_bad_tag_no_silent_deletion() {
        let mut b = WriteBatch::new();
        b.put(b"realkey", b"realval");
        // Append a record with an invalid tag (0xff) followed by a key.
        {
            let raw = b.encode(SequenceNumber::of(1));
            let mut bytes = raw;
            bytes.push(0xff); // invalid tag
            bytes.write_varint(3usize).unwrap();
            bytes.extend_from_slice(b"bad");
            // count still 1 in header; raise it so we exercise the tag check, not
            // the count check.
            let mut b2 = WriteBatch::new();
            b2.set_contents(&bytes).unwrap();
            b2.set_count(2);

            let mt = memtable_for_test();
            let r = b2.insert_into_memtable(SequenceNumber::of(1), &mt);
            assert!(r.is_err());
            assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
            // Only valid records before the bad tag may have been added; the bad
            // "deletion" must NOT be present.
            assert!(!matches!(
                mt.get(&crate::util::key_types::LookupKey::new(
                    b"bad",
                    SequenceNumber::of(100)
                )),
                crate::db::memtable::LookupResult::Value(_)
            ));
        }
    }

    /// (c) A batch whose decoded entry count != header count reports Corruption.
    #[test]
    fn test_wrong_count() {
        let mut b = WriteBatch::new();
        b.put(b"a", b"b");
        b.put(b"c", b"d");
        // Lie about the count.
        b.set_count(5);

        let mt = memtable_for_test();
        let r = b.insert_into_memtable(SequenceNumber::of(1), &mt);
        assert!(r.is_err());
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
    }

    /// (e) A record whose varint length prefix encodes a huge value (here
    /// `usize::MAX`) must report Corruption, not panic via integer overflow.
    #[test]
    fn test_huge_length_prefix_no_panic() {
        let b = WriteBatch::new();
        let mut bytes = b.encode(SequenceNumber::of(1));
        bytes.push(ValueType::TypeValue as u8);
        // varint for usize::MAX as the key length
        bytes.write_varint(usize::MAX).unwrap();
        bytes.extend_from_slice(b"x");
        let mut b2 = WriteBatch::new();
        b2.set_contents(&bytes).unwrap();
        b2.set_count(1);

        let mt = memtable_for_test();
        let r = b2.insert_into_memtable(SequenceNumber::of(1), &mt);
        assert!(r.is_err());
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
    }

    #[test]
    fn test_validate() {
        let mut b = WriteBatch::new();
        assert!(b.validate().is_ok());
        b.put(b"k", b"v");
        b.delete(b"d");
        assert!(b.validate().is_ok());

        let bytes = b.encode(SequenceNumber::of(1));
        let mut truncated = WriteBatch::new();
        truncated.set_contents(&bytes[..bytes.len() - 1]).unwrap();
        let mut wrong_count = WriteBatch::new();
        wrong_count.set_contents(&bytes).unwrap();
        wrong_count.set_count(3);
        for bad in [truncated, wrong_count] {
            assert_eq!(bad.validate().unwrap_err().code, StatusCode::Corruption);
        }
    }

    #[test]
    fn test_from_bytes_round_trips_and_validates() {
        let mut b = WriteBatch::new();
        b.put(b"k", b"v");
        b.delete(b"d");
        let parsed = WriteBatch::from_bytes(b.as_bytes()).unwrap();
        assert_eq!(parsed.as_bytes(), b.as_bytes());
        assert_eq!(
            parsed.iter().collect::<Vec<_>>(),
            [
                BatchOp::Put {
                    key: b"k",
                    value: b"v"
                },
                BatchOp::Delete { key: b"d" },
            ]
        );

        let bytes = b.as_bytes();
        let mut wrong_count = bytes.to_vec();
        wrong_count[COUNT_OFFSET] += 1;
        for bad in [&bytes[..5], &bytes[..bytes.len() - 1], &wrong_count[..]] {
            let e = WriteBatch::from_bytes(bad).unwrap_err();
            assert_eq!(e.code, StatusCode::Corruption);
        }
    }

    #[test]
    fn test_clone_and_debug() {
        let mut b = WriteBatch::new();
        b.put(b"k", b"v");
        let c = b.clone();
        b.delete(b"k");
        assert_eq!(c.count(), 1);
        assert_eq!(
            format!("{c:?}"),
            "WriteBatch([Put { key: [107], value: [118] }])"
        );
    }

    /// A batch holding a single `key => value` put whose header claims `count` entries. Only the
    /// crate can build one: `from_bytes` rejects it.
    fn batch_with_count(key: &[u8], value: &[u8], count: u32) -> WriteBatch {
        let mut good = WriteBatch::default();
        good.put(key, value);
        let mut bytes = good.encode(SequenceNumber::of(0));
        bytes[8..12].copy_from_slice(&count.to_le_bytes());
        let mut bad = WriteBatch::default();
        bad.set_contents(&bytes).unwrap();
        bad
    }

    fn db_options(env: std::sync::Arc<dyn crate::env::Env + Send + Sync>) -> crate::Options {
        crate::Options {
            env,
            create_if_missing: true,
            ..crate::Options::default()
        }
    }

    #[test]
    fn test_write_rejects_batch_with_wrong_count_without_logging_it() {
        use crate::{DB, MemEnv};
        use std::sync::Arc;

        let env = Arc::new(MemEnv::new());
        let db = DB::open("wrong_count", db_options(env.clone())).unwrap();
        db.put(b"a", b"1").unwrap();

        let r = db.write(batch_with_count(b"x", b"y", 5), true);
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);

        db.put(b"b", b"2").unwrap();
        drop(db);

        let db = DB::open("wrong_count", db_options(env)).unwrap();
        assert_eq!(db.get(b"a"), Some(b"1".to_vec()));
        assert_eq!(db.get(b"x"), None);
        assert_eq!(db.get(b"b"), Some(b"2".to_vec()));
    }

    #[test]
    fn test_write_after_rejected_batch_does_not_reuse_its_entries() {
        use crate::{DB, MemEnv};
        use std::sync::{Arc, mpsc};
        use std::time::Duration;

        let db = Arc::new(DB::open("rejected_batch", db_options(Arc::new(MemEnv::new()))).unwrap());

        assert!(
            db.write(batch_with_count(b"dup", b"bad", 2), false)
                .is_err()
        );
        assert_eq!(db.get(b"dup"), None);

        // Run the put on another thread, so a wedged writer queue fails the test instead of
        // hanging it.
        let db2 = db.clone();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(db2.put(b"dup", b"good"));
        });
        let r = rx.recv_timeout(Duration::from_secs(5)).ok();
        assert!(
            r.expect("put after a rejected batch hung or panicked")
                .is_ok()
        );
        assert_eq!(db.get(b"dup"), Some(b"good".to_vec()));
    }

    // Ports of the reference write batch tests below.

    /// Inserts the batch (at its own header sequence number) into a fresh
    /// memtable, then renders each entry as it comes back out of the
    /// (key-sorted, newest-seq-first-for-ties) memtable iterator, in the
    /// format `Put(key, val)@seq` / `Delete(key)@seq`, appending `ParseError()`
    /// if insertion failed or `CountMismatch()` if fewer entries were inserted
    /// than the header count claims (the latter can't actually happen given
    /// `insert_into_memtable`'s own count check).
    fn print_contents(b: &WriteBatch) -> String {
        use crate::util::key_types::{InternalKey, ParsedInternalKey};
        use crate::util::types::LdbIterator;

        let mt = memtable_for_test();
        let insert_result = b.insert_into_memtable(b.sequence().unwrap(), &mt);

        let mut state = String::new();
        let mut count = 0;
        let mut it = mt.iter();
        it.seek_to_first();
        while it.valid() {
            let (ikey, val) = it.current().unwrap();
            let ParsedInternalKey {
                user_key: ukey,
                seq,
                value_type: typ,
            } = InternalKey::from_bytes(&ikey).parse().unwrap();
            match typ {
                ValueType::TypeValue => {
                    state.push_str("Put(");
                    state.push_str(&String::from_utf8_lossy(ukey.as_bytes()));
                    state.push_str(", ");
                    state.push_str(&String::from_utf8_lossy(&val));
                    state.push(')');
                    count += 1;
                }
                ValueType::TypeDeletion => {
                    state.push_str("Delete(");
                    state.push_str(&String::from_utf8_lossy(ukey.as_bytes()));
                    state.push(')');
                    count += 1;
                }
            }
            state.push('@');
            state.push_str(&seq.to_string());
            it.advance();
        }
        if insert_result.is_err() {
            state.push_str("ParseError()");
        } else if count != b.count() {
            state.push_str("CountMismatch()");
        }
        state
    }

    #[test]
    fn test_cpp_port_write_batch_empty() {
        let b = WriteBatch::new();
        assert_eq!(print_contents(&b), "");
        assert_eq!(b.count(), 0);
    }

    #[test]
    fn test_cpp_port_write_batch_multiple() {
        let mut b = WriteBatch::new();
        b.put(b"foo", b"bar");
        b.delete(b"box");
        b.put(b"baz", b"boo");
        b.set_sequence(SequenceNumber::of(100));
        assert_eq!(b.sequence().unwrap(), SequenceNumber::of(100));
        assert_eq!(b.count(), 3);
        assert_eq!(
            print_contents(&b),
            "Put(baz, boo)@102Delete(box)@101Put(foo, bar)@100"
        );
    }

    #[test]
    fn test_cpp_port_write_batch_corruption() {
        let mut b = WriteBatch::new();
        b.put(b"foo", b"bar");
        b.delete(b"box");
        b.set_sequence(SequenceNumber::of(200));
        // Truncate the last byte of the encoded contents.
        let contents = b.entries.clone();
        b.set_contents(&contents[0..contents.len() - 1]).unwrap();
        // The first record ("foo"/"bar") is still fully parseable and gets
        // inserted before the truncated second record ("box") triggers Corruption.
        assert_eq!(print_contents(&b), "Put(foo, bar)@200ParseError()");
    }

    #[test]
    fn test_cpp_port_write_batch_append() {
        let mut b1 = WriteBatch::new();
        let mut b2 = WriteBatch::new();
        b1.set_sequence(SequenceNumber::of(200));
        b2.set_sequence(SequenceNumber::of(300));

        b1.append(&b2);
        assert_eq!(print_contents(&b1), "");

        b2.put(b"a", b"va");
        b1.append(&b2);
        assert_eq!(print_contents(&b1), "Put(a, va)@200");

        b2.clear();
        b2.put(b"b", b"vb");
        b1.append(&b2);
        assert_eq!(print_contents(&b1), "Put(a, va)@200Put(b, vb)@201");

        b2.delete(b"foo");
        b1.append(&b2);
        assert_eq!(
            print_contents(&b1),
            "Put(a, va)@200Put(b, vb)@202Put(b, vb)@201Delete(foo)@203"
        );
    }

    /// A forged count must not panic; `DB::write` rejects the resulting mismatch.
    #[test]
    fn test_append_wraps_a_forged_count() {
        let mut header = [0u8; HEADER_SIZE];
        header[COUNT_OFFSET..].copy_from_slice(&u32::MAX.to_le_bytes());
        let mut forged = WriteBatch::new();
        forged.set_contents(&header).unwrap();
        let mut one = WriteBatch::new();
        one.put(b"k", b"v");

        forged.append(&one);
        assert_eq!(forged.count(), 0);
        assert!(forged.validate().is_err());
    }

    #[test]
    fn test_cpp_port_write_batch_approximate_size() {
        let mut b = WriteBatch::new();
        let empty_size = b.approximate_size();

        b.put(b"foo", b"bar");
        let one_key_size = b.approximate_size();
        assert!(empty_size < one_key_size);

        b.put(b"baz", b"boo");
        let two_keys_size = b.approximate_size();
        assert!(one_key_size < two_keys_size);

        b.delete(b"box");
        let post_delete_size = b.approximate_size();
        assert!(two_keys_size < post_delete_size);
    }

    /// (d) A truncated length-prefixed key/value reports Corruption, no panic.
    #[test]
    fn test_truncated_record() {
        let mut b = WriteBatch::new();
        b.put(b"hello", b"world");
        let mut bytes = b.encode(SequenceNumber::of(1));
        // Chop off the trailing bytes of the value payload.
        bytes.truncate(bytes.len() - 3);

        let mut b2 = WriteBatch::new();
        b2.set_contents(&bytes).unwrap();

        let mt = memtable_for_test();
        let r = b2.insert_into_memtable(SequenceNumber::of(1), &mt);
        assert!(r.is_err());
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
    }
}

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::db::memtable::MemTable;
    use crate::options;
    use proptest::prelude::*;

    fn memtable_for_test() -> MemTable {
        MemTable::new(options::for_test().cmp)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes fed into a WriteBatch via set_contents must never
        /// panic. count(), sequence(), iterate, insert_into_memtable, and
        /// further puts/deletes may return errors but must not panic.
        #[test]
        fn write_batch_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..512),
        ) {
            let mut b = WriteBatch::new();
            let _ = b.set_contents(&data);

            // These accessors must not panic on short/corrupt data.
            let _ = b.count();
            let _ = b.sequence();

            // Iterate: each item is Ok or Err, never panics.
            for entry in b.records() {
                let _ = entry;
            }

            // insert_into_memtable: Ok or Err, never panics.
            let mt = memtable_for_test();
            let _ = b.insert_into_memtable(SequenceNumber::of(1), &mt);

            b.put(b"k", b"v");
            b.delete(b"k");
        }

        /// Roundtrip: build a batch from arbitrary key-value puts and deletes,
        /// encode it, set_contents back, and verify iteration reproduces the
        /// same entries.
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
