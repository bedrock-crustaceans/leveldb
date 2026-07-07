use crate::util::error::{err, Result, StatusCode};
use crate::integer_encoding::{FixedInt, VarInt, VarIntWriter};
use crate::util::key_types::ValueType;
use crate::db::memtable::MemTable;
use crate::util::types::SequenceNumber;

use std::io::Write;

const SEQNUM_OFFSET: usize = 0;
const COUNT_OFFSET: usize = 8;
const HEADER_SIZE: usize = 12;

/// A WriteBatch contains entries to be written to a MemTable (for example) in a compact form.
///
/// The storage format is (with the respective length in bytes)
///
/// [tag: 1, keylen: ~var, key: keylen, vallen: ~var, val: vallen]
pub struct WriteBatch {
    entries: Vec<u8>,
}

impl WriteBatch {
    pub(crate) fn new() -> WriteBatch {
        let mut v = Vec::with_capacity(128);
        v.resize(HEADER_SIZE, 0);

        WriteBatch { entries: v }
    }

    /// Initializes a WriteBatch with a serialized WriteBatch.
    pub fn set_contents(&mut self, from: &[u8]) {
        self.entries.clear();
        self.entries.extend_from_slice(from);
    }

    /// Adds an entry to a WriteBatch, to be added to the database.
    #[allow(unused_assignments)]
    pub fn put(&mut self, k: &[u8], v: &[u8]) {
        self.entries
            .write_all(&[ValueType::TypeValue as u8])
            .unwrap();
        self.entries.write_varint(k.len()).unwrap();
        self.entries.write_all(k).unwrap();
        self.entries.write_varint(v.len()).unwrap();
        self.entries.write_all(v).unwrap();

        let c = self.count();
        self.set_count(c + 1);
    }

    /// Marks an entry to be deleted from the database.
    #[allow(unused_assignments)]
    pub fn delete(&mut self, k: &[u8]) {
        self.entries
            .write_all(&[ValueType::TypeDeletion as u8])
            .unwrap();
        self.entries.write_varint(k.len()).unwrap();
        self.entries.write_all(k).unwrap();

        let c = self.count();
        self.set_count(c + 1);
    }

    /// Clear the contents of a WriteBatch, resetting it back to an empty (header-only) batch
    /// that can be reused for further `put`/`delete`/`append_batch` calls.
    ///
    /// BUG FIX (found by porting C++ WriteBatchTest.Append, which does exactly this --
    /// `b2.Clear(); b2.Put(...)` -- on a batch that's later reused): this used to call
    /// `self.entries.clear()`, wiping out the fixed HEADER_SIZE header along with the entries.
    /// Since `put`/`delete`/`count`/`set_count` all assume the header is always present (indices
    /// 0..12 exist), any subsequent `put`/`delete` on a cleared batch would panic in `set_count`
    /// once the header-less buffer stayed shorter than HEADER_SIZE (or, for a large enough
    /// put/delete, silently mis-set the count at the wrong offset instead of the real header).
    /// C++ `WriteBatch::Clear()` (`db/write_batch.cc`) instead does `rep_.clear();
    /// rep_.resize(kHeader, 0)`, preserving the header slot. No current production call site in
    /// this crate happens to `put`/`delete` after `clear()` (recovery's `batch.clear()` calls are
    /// always followed by `set_contents`, which replaces the whole buffer), so this was latent,
    /// not yet user-visible -- but it's exactly the kind of reuse the group-commit path could hit.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.entries.resize(HEADER_SIZE, 0);
    }

    pub(crate) fn byte_size(&self) -> usize {
        self.entries.len()
    }

    fn set_count(&mut self, c: u32) {
        c.encode_fixed(&mut self.entries[COUNT_OFFSET..COUNT_OFFSET + 4]);
    }

    /// Returns how many operations are in a batch.
    ///
    /// The count lives in a fixed header slot. On a buffer too short to contain
    /// the header (only possible for an externally-supplied, corrupt batch) this
    /// returns 0 rather than panicking; the iterate path additionally
    /// cross-checks this value and surfaces a `Corruption` error.
    pub fn count(&self) -> u32 {
        if self.entries.len() < HEADER_SIZE {
            return 0;
        }
        u32::decode_fixed(&self.entries[COUNT_OFFSET..COUNT_OFFSET + 4])
    }

    fn set_sequence(&mut self, s: SequenceNumber) {
        s.encode_fixed(&mut self.entries[SEQNUM_OFFSET..SEQNUM_OFFSET + 8]);
    }

    /// Returns the sequence number stored in the batch header.
    ///
    /// As with `count()`, a buffer too short to contain the header yields 0
    /// instead of panicking.
    pub fn sequence(&self) -> SequenceNumber {
        if self.entries.len() < HEADER_SIZE {
            return 0;
        }
        u64::decode_fixed(&self.entries[SEQNUM_OFFSET..SEQNUM_OFFSET + 8])
    }

    pub fn iter<'a>(&'a self) -> WriteBatchIter<'a> {
        WriteBatchIter {
            batch: self,
            ix: HEADER_SIZE,
        }
    }

    /// Decodes every record in the batch and inserts it into `mt`. This is the
    /// equivalent of C++ `WriteBatch::Iterate`: the batch may originate from
    /// on-disk (untrusted-after-corruption) bytes during WAL replay, so any
    /// malformed record results in a `Corruption` error rather than a panic or
    /// a silently corrupt memtable.
    pub fn insert_into_memtable(&self, mut seq: SequenceNumber, mt: &MemTable) -> Result<()> {
        if self.entries.len() < HEADER_SIZE {
            return err(StatusCode::Corruption, "malformed WriteBatch (too small)");
        }

        let mut found: u32 = 0;
        for entry in self.iter() {
            let (k, v) = entry?;
            found += 1;
            match v {
                Some(v_) => mt.add(seq, ValueType::TypeValue, k, v_),
                None => mt.add(seq, ValueType::TypeDeletion, k, b""),
            }
            seq += 1;
        }

        if found != self.count() {
            return err(StatusCode::Corruption, "WriteBatch has wrong count");
        }
        Ok(())
    }

    pub fn encode(mut self, seq: SequenceNumber) -> Vec<u8> {
        self.set_sequence(seq);
        self.entries
    }

    /// Returns the serialized batch bytes with `seq` written into the header, WITHOUT consuming the
    /// batch. Used by the group-commit path, which must both append these bytes to the WAL and
    /// insert the batch into the memtable from a shared `&WriteBatch`.
    pub(crate) fn encode_with_seq(&self, seq: SequenceNumber) -> Vec<u8> {
        let mut bytes = self.entries.clone();
        seq.encode_fixed(&mut bytes[SEQNUM_OFFSET..SEQNUM_OFFSET + 8]);
        bytes
    }

    /// Appends all records from `src` into this batch, preserving order, and bumps this batch's
    /// entry count by `src`'s count. This is the equivalent of C++ `WriteBatchInternal::Append`,
    /// used by `BuildBatchGroup` to merge several queued writers' batches into a single group batch.
    /// The resulting header count equals the sum of both batches' counts, so a subsequent
    /// `insert_into_memtable` / WAL append sees the correct number of entries.
    pub(crate) fn append_batch(&mut self, src: &WriteBatch) {
        debug_assert!(src.entries.len() >= HEADER_SIZE);
        let total = self.count() + src.count();
        self.entries.extend_from_slice(&src.entries[HEADER_SIZE..]);
        self.set_count(total);
    }
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

pub struct WriteBatchIter<'a> {
    batch: &'a WriteBatch,
    ix: usize,
}

impl<'a> WriteBatchIter<'a> {
    /// Reads a length-prefixed slice starting at `self.ix`, advancing `ix` past
    /// it. Returns `Corruption` (rather than panicking or underflowing) if the
    /// varint length or the payload runs past the end of the buffer.
    fn read_length_prefixed(&mut self) -> Result<&'a [u8]> {
        let buf = &self.batch.entries;
        let (len, l) = match usize::decode_var(&buf[self.ix..]) {
            Some(x) => x,
            None => return err(StatusCode::Corruption, "bad WriteBatch length prefix"),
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

        for &(k, v) in entries.iter() {
            if !v.is_empty() {
                b.put(k, v);
            } else {
                b.delete(k)
            }
        }

        eprintln!("{:?}", b.entries);
        assert_eq!(b.byte_size(), 49);
        assert_eq!(b.iter().count(), 5);

        let mut i = 0;

        for entry in b.iter() {
            let (k, v) = entry.unwrap();
            assert_eq!(k, entries[i].0);

            match v {
                None => assert!(entries[i].1.is_empty()),
                Some(v_) => assert_eq!(v_, entries[i].1),
            }

            i += 1;
        }

        assert_eq!(i, 5);
        assert_eq!(b.encode(1).len(), 49);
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
        b.insert_into_memtable(10, &mt).unwrap();
        // 3 entries inserted at sequence 10, 11, 12.
        assert_eq!(mt.len(), 3);
    }

    /// (a) A too-short batch (< HEADER_SIZE bytes) reports Corruption instead of
    /// panicking, and count()/sequence() don't panic on it either.
    #[test]
    fn test_short_batch_no_panic() {
        let mut b = WriteBatch::new();
        b.set_contents(&[0u8; 4]); // shorter than the 12-byte header
        assert_eq!(b.count(), 0);
        assert_eq!(b.sequence(), 0);

        let mt = memtable_for_test();
        let r = b.insert_into_memtable(1, &mt);
        assert!(r.is_err());
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
        assert_eq!(mt.len(), 0);
    }

    /// (b) A batch with a bad tag byte reports Corruption and does NOT insert a
    /// bogus deletion.
    #[test]
    fn test_bad_tag_no_silent_deletion() {
        let mut b = WriteBatch::new();
        b.put(b"realkey", b"realval");
        // Append a record with an invalid tag (0xff) followed by a key.
        {
            let raw = b.encode(1);
            let mut bytes = raw;
            bytes.push(0xff); // invalid tag
            bytes.write_varint(3usize).unwrap();
            bytes.extend_from_slice(b"bad");
            // count still 1 in header; raise it so we exercise the tag check, not
            // the count check.
            let mut b2 = WriteBatch::new();
            b2.set_contents(&bytes);
            b2.set_count(2);

            let mt = memtable_for_test();
            let r = b2.insert_into_memtable(1, &mt);
            assert!(r.is_err());
            assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
            // Only valid records before the bad tag may have been added; the bad
            // "deletion" must NOT be present.
            assert!(mt
                .get(&crate::util::key_types::LookupKey::new(b"bad", 100))
                .0
                .is_none());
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
        let r = b.insert_into_memtable(1, &mt);
        assert!(r.is_err());
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
    }

    /// (e) A record whose varint length prefix encodes a huge value (here
    /// usize::MAX) must report Corruption, not panic via integer overflow.
    #[test]
    fn test_huge_length_prefix_no_panic() {
        let b = WriteBatch::new();
        let mut bytes = b.encode(1);
        bytes.push(ValueType::TypeValue as u8);
        // varint for usize::MAX as the key length
        bytes.write_varint(usize::MAX).unwrap();
        bytes.extend_from_slice(b"x");
        let mut b2 = WriteBatch::new();
        b2.set_contents(&bytes);
        b2.set_count(1);

        let mt = memtable_for_test();
        let r = b2.insert_into_memtable(1, &mt);
        assert!(r.is_err());
        assert_eq!(r.unwrap_err().code, StatusCode::Corruption);
    }

    // ---- C++ write_batch_test.cc ports below ----

    /// Mirrors C++ `PrintContents`: inserts the batch (at its own header sequence
    /// number) into a fresh memtable, then renders each entry as it comes back out
    /// of the (key-sorted, newest-seq-first-for-ties) memtable iterator, in the
    /// format "Put(key, val)@seq" / "Delete(key)@seq", appending "ParseError()" if
    /// insertion failed or "CountMismatch()" if fewer entries were inserted than
    /// the header count claims (the latter can't actually happen given
    /// insert_into_memtable's own count check, but mirrors the C++ structure).
    fn print_contents(b: &WriteBatch) -> String {
        use crate::util::key_types::parse_internal_key;
        use crate::util::types::LdbIterator;

        let mt = memtable_for_test();
        let insert_result = b.insert_into_memtable(b.sequence(), &mt);

        let mut state = String::new();
        let mut count = 0;
        let mut it = mt.iter();
        it.seek_to_first();
        while it.valid() {
            let (ikey, val) = it.current().unwrap();
            let (typ, seq, ukey) = parse_internal_key(&ikey);
            match typ {
                ValueType::TypeValue => {
                    state.push_str("Put(");
                    state.push_str(&String::from_utf8_lossy(ukey));
                    state.push_str(", ");
                    state.push_str(&String::from_utf8_lossy(&val));
                    state.push(')');
                    count += 1;
                }
                ValueType::TypeDeletion => {
                    state.push_str("Delete(");
                    state.push_str(&String::from_utf8_lossy(ukey));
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

    // C++: WriteBatchTest.Empty
    #[test]
    fn test_cpp_port_write_batch_empty() {
        let b = WriteBatch::new();
        assert_eq!(print_contents(&b), "");
        assert_eq!(b.count(), 0);
    }

    // C++: WriteBatchTest.Multiple
    #[test]
    fn test_cpp_port_write_batch_multiple() {
        let mut b = WriteBatch::new();
        b.put(b"foo", b"bar");
        b.delete(b"box");
        b.put(b"baz", b"boo");
        b.set_sequence(100);
        assert_eq!(b.sequence(), 100);
        assert_eq!(b.count(), 3);
        assert_eq!(
            print_contents(&b),
            "Put(baz, boo)@102Delete(box)@101Put(foo, bar)@100"
        );
    }

    // C++: WriteBatchTest.Corruption
    #[test]
    fn test_cpp_port_write_batch_corruption() {
        let mut b = WriteBatch::new();
        b.put(b"foo", b"bar");
        b.delete(b"box");
        b.set_sequence(200);
        // Truncate the last byte of the encoded contents (matches
        // WriteBatchInternal::SetContents(&batch, Slice(contents.data(), size - 1))).
        let contents = b.entries.clone();
        b.set_contents(&contents[0..contents.len() - 1]);
        // The first record ("foo"/"bar") is still fully parseable and gets
        // inserted before the truncated second record ("box") triggers Corruption.
        assert_eq!(print_contents(&b), "Put(foo, bar)@200ParseError()");
    }

    // C++: WriteBatchTest.Append
    #[test]
    fn test_cpp_port_write_batch_append() {
        let mut b1 = WriteBatch::new();
        let mut b2 = WriteBatch::new();
        b1.set_sequence(200);
        b2.set_sequence(300);

        b1.append_batch(&b2);
        assert_eq!(print_contents(&b1), "");

        b2.put(b"a", b"va");
        b1.append_batch(&b2);
        assert_eq!(print_contents(&b1), "Put(a, va)@200");

        b2.clear();
        b2.put(b"b", b"vb");
        b1.append_batch(&b2);
        assert_eq!(print_contents(&b1), "Put(a, va)@200Put(b, vb)@201");

        b2.delete(b"foo");
        b1.append_batch(&b2);
        assert_eq!(
            print_contents(&b1),
            "Put(a, va)@200Put(b, vb)@202Put(b, vb)@201Delete(foo)@203"
        );
    }

    // C++: WriteBatchTest.ApproximateSize (this Rust port exposes the equivalent
    // as `byte_size`, the raw encoded buffer length -- there's no separate
    // approximation vs. exact size distinction here).
    #[test]
    fn test_cpp_port_write_batch_approximate_size() {
        let mut b = WriteBatch::new();
        let empty_size = b.byte_size();

        b.put(b"foo", b"bar");
        let one_key_size = b.byte_size();
        assert!(empty_size < one_key_size);

        b.put(b"baz", b"boo");
        let two_keys_size = b.byte_size();
        assert!(one_key_size < two_keys_size);

        b.delete(b"box");
        let post_delete_size = b.byte_size();
        assert!(two_keys_size < post_delete_size);
    }

    /// (d) A truncated length-prefixed key/value reports Corruption, no panic.
    #[test]
    fn test_truncated_record() {
        let mut b = WriteBatch::new();
        b.put(b"hello", b"world");
        let mut bytes = b.encode(1);
        // Chop off the trailing bytes of the value payload.
        bytes.truncate(bytes.len() - 3);

        let mut b2 = WriteBatch::new();
        b2.set_contents(&bytes);

        let mt = memtable_for_test();
        let r = b2.insert_into_memtable(1, &mt);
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
        /// panic. count(), sequence(), iterate, and insert_into_memtable may
        /// return errors but must not panic.
        #[test]
        fn write_batch_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..512),
        ) {
            let mut b = WriteBatch::new();
            b.set_contents(&data);

            // These accessors must not panic on short/corrupt data.
            let _ = b.count();
            let _ = b.sequence();

            // Iterate: each item is Ok or Err, never panics.
            for entry in b.iter() {
                let _ = entry;
            }

            // insert_into_memtable: Ok or Err, never panics.
            let mt = memtable_for_test();
            let _ = b.insert_into_memtable(1, &mt);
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

            for (is_put, k, v) in ops.iter() {
                if *is_put {
                    b.put(k, v);
                    expected.push((k.clone(), Some(v.clone())));
                } else {
                    b.delete(k);
                    expected.push((k.clone(), None));
                }
            }

            let encoded = b.encode(42);

            let mut b2 = WriteBatch::new();
            b2.set_contents(&encoded);
            assert_eq!(b2.count() as usize, expected.len());
            assert_eq!(b2.sequence(), 42);

            let recovered: Vec<(Vec<u8>, Option<Vec<u8>>)> = b2.iter()
                .map(|r| {
                    let (k, v) = r.expect("roundtrip entry must be Ok");
                    (k.to_vec(), v.map(|v| v.to_vec()))
                })
                .collect();
            assert_eq!(recovered, expected);
        }
    }
}
