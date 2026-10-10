use crate::util::cmp::{Cmp, MemtableKeyCmp};
use crate::util::key_types::{
    build_memtable_key, InternalKey, LookupKey, MemtableKey, UserKey, ValueType,
};
use crate::util::skipmap::{SkipMap, SkipMapIter};
use crate::util::types::{current_key_val, LdbIterator, SequenceNumber};

use std::sync::Arc;

/// The outcome of looking a key up in a [`MemTable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupResult {
    /// The newest visible entry for the key holds this value.
    Value(Vec<u8>),
    /// The newest visible entry for the key is a deletion: older tables must not be consulted.
    Deleted,
    /// The memtable has no visible entry for the key.
    NotFound,
}

/// Provides Insert/Get/Iterate, based on the SkipMap implementation.
/// MemTable uses MemtableKeys internally, that is, it stores key and value in the [Skipmap] key.
///
/// `MemTable` is a cheap-to-clone handle: cloning shares the underlying `SkipMap` storage (an
/// `Arc`). This is what lets the writer-queue leader clone the live memtable handle under the core
/// lock, release the lock, and insert into it while readers concurrently read the same storage
/// lock-free (the `SkipMap` supports one writer + many readers -- see skipmap.rs). Because inserts
/// go through the `SkipMap`'s internal single-writer mutex, `add` takes `&self`.
#[derive(Clone)]
pub struct MemTable {
    map: SkipMap,
    /// The USER comparator (unwrapped), used by get() to test user-key equality
    /// the same way the ordering does.
    user_cmp: Arc<dyn Cmp + Send + Sync>,
}

impl MemTable {
    /// Returns a new MemTable.
    /// This wraps opt.cmp inside a MemtableKey-specific comparator.
    pub fn new(cmp: Arc<dyn Cmp + Send + Sync>) -> MemTable {
        MemTable {
            map: SkipMap::new(Arc::new(MemtableKeyCmp(cmp.clone()))),
            user_cmp: cmp,
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn approx_mem_usage(&self) -> usize {
        self.map.approx_memory()
    }

    /// Adds an entry. Returns false, leaving the memtable unchanged, if an entry with the same
    /// key, sequence number and type is already present.
    #[must_use]
    pub fn add(
        &self,
        seq: SequenceNumber,
        t: ValueType,
        key: &(impl AsRef<UserKey> + ?Sized),
        value: &[u8],
    ) -> bool {
        self.map
            .insert(build_memtable_key(key.as_ref(), value, t, seq), Vec::new())
    }

    /// Looks up the newest entry for `key`'s user key at or below its sequence number.
    pub fn get(&self, key: &LookupKey) -> LookupResult {
        let mut iter = self.map.iter();
        iter.seek(key.memtable_key().as_bytes());

        if let Some((foundkey, _)) = current_key_val(&iter) {
            let foundkey = MemtableKey::from_bytes(&foundkey);
            let ikey = foundkey.internal_key();

            // Compare user key with the USER comparator -- if equal, proceed. Byte equality is
            // wrong for custom comparators where distinct encodings compare equal.
            if self
                .user_cmp
                .cmp(key.user_key().as_bytes(), ikey.user_key().as_bytes())
                == std::cmp::Ordering::Equal
            {
                if ikey.value_type() == Some(ValueType::TypeValue) {
                    return LookupResult::Value(foundkey.value().to_vec());
                } else {
                    return LookupResult::Deleted;
                }
            }
        }
        LookupResult::NotFound
    }

    pub fn iter(&self) -> MemtableIterator {
        MemtableIterator {
            skipmapiter: self.map.iter(),
        }
    }
}

/// MemtableIterator is an iterator over a MemTable. It is mostly concerned with converting to and
/// from the MemtableKey format used in the inner map; all key-taking or -returning methods deal
/// with InternalKeys.
///
/// This iterator does not skip deleted entries.
pub struct MemtableIterator {
    skipmapiter: SkipMapIter,
}

impl LdbIterator for MemtableIterator {
    fn advance(&mut self) -> bool {
        if !self.skipmapiter.advance() {
            return false;
        }
        self.skipmapiter.valid()
    }
    fn reset(&mut self) {
        self.skipmapiter.reset();
    }
    fn prev(&mut self) -> bool {
        // Mirror advance(): expose EVERY entry (including deletion tombstones) in reverse order.
        // The DBIter layer (find_prev_user_entry) relies on seeing tombstones to hide older values
        // of the same key; skipping them here would let backward iteration over a key whose newest
        // version is a deletion incorrectly surface the older value.
        if !self.skipmapiter.prev() {
            return false;
        }
        self.skipmapiter.valid()
    }
    fn valid(&self) -> bool {
        self.skipmapiter.valid()
    }
    fn seek_to_last(&mut self) {
        // Delegate to the underlying skipmap iterator.
        self.skipmapiter.seek_to_last();
    }
    /// current returns the current key (in InternalKey format) and value.
    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        if !self.valid() {
            return None;
        }

        if let Some((key_bytes, _val_bytes)) = self.skipmapiter.current() {
            let mkey = MemtableKey::from_bytes(&key_bytes);
            Some((
                mkey.internal_key().as_bytes().to_vec(),
                mkey.value().to_vec(),
            ))
        } else {
            None
        }
    }
    /// seek takes an InternalKey.
    fn seek(&mut self, to: &[u8]) {
        // Assemble the correct memtable key from the supplied InternalKey.
        let ikey = InternalKey::from_bytes(to);
        let seq = ikey.seq().unwrap_or(SequenceNumber::ZERO);
        self.skipmapiter.seek(
            LookupKey::new(ikey.user_key(), seq)
                .memtable_key()
                .as_bytes(),
        );
    }
}

#[cfg(test)]
#[allow(unused_variables)]
mod tests {
    use super::*;
    use crate::options;
    use crate::util::key_types::{parse_memtable_key, InternalKeyBuf, Tag};
    use crate::util::test_util::{test_iterator_properties, LdbIteratorIter};

    fn get_memtable() -> MemTable {
        let mt = MemTable::new(options::for_test().cmp);
        let entries = vec![
            (ValueType::TypeValue, 115, "abc", "122"),
            (ValueType::TypeValue, 120, "abc", "123"),
            (ValueType::TypeValue, 121, "abd", "124"),
            (ValueType::TypeDeletion, 122, "abe", "125"),
            (ValueType::TypeValue, 123, "abf", "126"),
        ];

        for e in entries.iter() {
            assert!(mt.add(SequenceNumber::of(e.1), e.0, e.2.as_bytes(), e.3.as_bytes()));
        }
        mt
    }

    #[test]
    fn test_memtable_parse_tag() {
        let tag = Tag::from_u64((12345 << 8) | 1);
        assert_eq!(tag.value_type(), Some(ValueType::TypeValue));
        assert_eq!(tag.seq(), SequenceNumber::of(12345));
    }

    #[test]
    fn test_memtable_add() {
        let mt = MemTable::new(options::for_test().cmp);
        assert!(mt.add(
            SequenceNumber::of(123),
            ValueType::TypeValue,
            "abc".as_bytes(),
            "123".as_bytes(),
        ));

        assert_eq!(
            mt.map.iter().next().unwrap().0,
            &[11, 97, 98, 99, 1, 123, 0, 0, 0, 0, 0, 0, 3, 49, 50, 51]
        );
        assert_eq!(
            mt.iter().next().unwrap().0,
            &[97, 98, 99, 1, 123, 0, 0, 0, 0, 0, 0]
        );
    }

    #[test]
    fn test_memtable_add_get() {
        let mt = get_memtable();

        // Smaller sequence number doesn't find entry
        assert_eq!(
            mt.get(&LookupKey::new("abc".as_bytes(), SequenceNumber::of(110))),
            LookupResult::NotFound
        );
        assert_eq!(
            mt.get(&LookupKey::new("abf".as_bytes(), SequenceNumber::of(110))),
            LookupResult::NotFound
        );

        // Bigger sequence number falls back to next smaller
        assert_eq!(
            mt.get(&LookupKey::new("abc".as_bytes(), SequenceNumber::of(116))),
            LookupResult::Value(b"122".to_vec())
        );

        // Exact match works
        assert_eq!(
            mt.get(&LookupKey::new("abc".as_bytes(), SequenceNumber::of(120))),
            LookupResult::Value(b"123".to_vec())
        );

        assert_eq!(
            mt.get(&LookupKey::new("abe".as_bytes(), SequenceNumber::of(122))),
            LookupResult::Deleted
        );

        assert_eq!(
            mt.get(&LookupKey::new("abf".as_bytes(), SequenceNumber::of(129))),
            LookupResult::Value(b"126".to_vec())
        );
    }

    #[test]
    fn test_memtable_iterator_init() {
        let mt = get_memtable();
        let mut iter = mt.iter();

        assert!(!iter.valid());
        iter.next();
        assert!(iter.valid());
        assert_eq!(
            current_key_val(&iter).unwrap().0,
            vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
        );
        iter.reset();
        assert!(!iter.valid());
    }

    #[test]
    fn test_memtable_iterator_seek() {
        let mt = get_memtable();
        let mut iter = mt.iter();

        assert!(!iter.valid());

        iter.seek(
            LookupKey::new("abc".as_bytes(), SequenceNumber::of(400))
                .internal_key()
                .as_bytes(),
        );
        let (gotkey, gotval) = current_key_val(&iter).unwrap();
        let gotkey = InternalKeyBuf::from_vec(gotkey).into_user_key().into_vec();
        assert_eq!(
            ("abc".as_bytes(), "123".as_bytes()),
            (gotkey.as_slice(), gotval.as_slice())
        );

        iter.seek(
            LookupKey::new("xxx".as_bytes(), SequenceNumber::of(400))
                .internal_key()
                .as_bytes(),
        );
        assert!(!iter.valid());

        iter.seek(
            LookupKey::new("abd".as_bytes(), SequenceNumber::of(400))
                .internal_key()
                .as_bytes(),
        );
        let (gotkey, gotval) = current_key_val(&iter).unwrap();
        let gotkey = InternalKeyBuf::from_vec(gotkey).into_user_key().into_vec();
        assert_eq!(
            ("abd".as_bytes(), "124".as_bytes()),
            (gotkey.as_slice(), gotval.as_slice())
        );
    }

    #[test]
    fn test_memtable_iterator_fwd() {
        let mt = get_memtable();
        let mut iter = mt.iter();

        let expected = [
            "123".as_bytes(), /* i.e., the abc entry with
                               * higher sequence number comes first */
            "122".as_bytes(),
            "124".as_bytes(),
            // deleted entry:
            "125".as_bytes(),
            "126".as_bytes(),
        ];
        for (i, (k, v)) in LdbIteratorIter::wrap(&mut iter).enumerate() {
            assert_eq!(v, expected[i]);
        }
    }

    #[test]
    fn test_memtable_iterator_reverse() {
        let mt = get_memtable();
        let mut iter = mt.iter();

        // Bigger sequence number comes first
        iter.next();
        assert!(iter.valid());
        assert_eq!(
            current_key_val(&iter).unwrap().0,
            vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.next();
        assert!(iter.valid());
        assert_eq!(
            current_key_val(&iter).unwrap().0,
            vec![97, 98, 99, 1, 115, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.next();
        assert!(iter.valid());
        assert_eq!(
            current_key_val(&iter).unwrap().0,
            vec![97, 98, 100, 1, 121, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.prev();
        assert!(iter.valid());
        assert_eq!(
            current_key_val(&iter).unwrap().0,
            vec![97, 98, 99, 1, 115, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.prev();
        assert!(iter.valid());
        assert_eq!(
            current_key_val(&iter).unwrap().0,
            vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.prev();
        assert!(!iter.valid());
    }

    #[test]
    fn test_memtable_parse_key() {
        let key = vec![11, 1, 2, 3, 1, 123, 0, 0, 0, 0, 0, 0, 3, 4, 5, 6];
        let (keylen, keyoff, tag, vallen, valoff) =
            parse_memtable_key(MemtableKey::from_bytes(&key));
        assert_eq!(keylen, 3);
        assert_eq!(&key[keyoff..keyoff + keylen], vec![1, 2, 3].as_slice());
        assert_eq!(
            tag,
            Tag::pack(SequenceNumber::of(123), ValueType::TypeValue)
        );
        assert_eq!(vallen, 3);
        assert_eq!(&key[valoff..valoff + vallen], vec![4, 5, 6].as_slice());
    }

    #[test]
    fn test_memtable_iterator_behavior() {
        let mt = MemTable::new(options::for_test().cmp);
        let entries = [
            (115, "abc", "122"),
            (120, "abd", "123"),
            (121, "abe", "124"),
            (123, "abf", "126"),
        ];

        for e in entries.iter() {
            assert!(mt.add(
                SequenceNumber::of(e.0),
                ValueType::TypeValue,
                e.1.as_bytes(),
                e.2.as_bytes()
            ));
        }

        test_iterator_properties(mt.iter());
    }

    #[test]
    fn test_memtable_add_duplicate() {
        let mt = MemTable::new(options::for_test().cmp);
        assert!(mt.add(
            SequenceNumber::of(7),
            ValueType::TypeValue,
            b"abc",
            b"first"
        ));
        assert!(!mt.add(
            SequenceNumber::of(7),
            ValueType::TypeValue,
            b"abc",
            b"second"
        ));
        assert!(mt.add(
            SequenceNumber::of(8),
            ValueType::TypeValue,
            b"abc",
            b"third"
        ));
        assert_eq!(mt.len(), 2);
        assert_eq!(
            mt.get(&LookupKey::new(b"abc", SequenceNumber::of(7))),
            LookupResult::Value(b"first".to_vec())
        );
    }

    /// Splits a memtable iterator key into its user key and sequence number.
    fn split_internal_key(ikey: &[u8]) -> (&[u8], u64) {
        let ikey = InternalKey::from_bytes(ikey);
        (ikey.user_key().as_bytes(), ikey.tag().unwrap().seq().get())
    }

    /// Key and value lengths straddling the one/two-byte varint boundaries of the entry encoding
    /// (127/128, 16383/16384), checked against a `BTreeMap` model through get, forward and
    /// backward iteration.
    #[test]
    fn test_memtable_varint_boundaries_model() {
        use std::cmp::Reverse;
        use std::collections::BTreeMap;

        let mt = MemTable::new(options::for_test().cmp);
        let mut model = BTreeMap::new();
        let mut seq = 1;
        for (i, key_len) in [5, 118, 119, 120, 121, 127, 128, 200, 300]
            .iter()
            .enumerate()
        {
            for (j, value_len) in [0, 1, 127, 128, 129, 16383, 16384].iter().enumerate() {
                let mut key = format!("{:05}", i * 10 + j).into_bytes();
                key.resize(*key_len, b'x');
                // Each key is written twice, so every get must pick the right version.
                for fill in [b'v', b'w'] {
                    let value = vec![fill; *value_len];
                    assert!(mt.add(SequenceNumber::of(seq), ValueType::TypeValue, &key, &value));
                    model.insert((key.clone(), Reverse(seq)), value);
                    seq += 1;
                }
            }
        }

        for ((key, Reverse(seq)), value) in &model {
            assert_eq!(
                mt.get(&LookupKey::new(key, SequenceNumber::of(*seq))),
                LookupResult::Value(value.clone()),
                "{:?}@{}",
                &key[..5],
                seq
            );
        }

        let mut iter = mt.iter();
        for ((key, Reverse(seq)), value) in &model {
            assert!(iter.advance());
            let (ikey, v) = iter.current().unwrap();
            assert_eq!(split_internal_key(&ikey), (key.as_slice(), *seq));
            assert_eq!(&v, value);
        }
        assert!(!iter.advance());

        iter.seek_to_last();
        for ((key, Reverse(seq)), value) in model.iter().rev() {
            let (ikey, v) = iter.current().unwrap();
            assert_eq!(split_internal_key(&ikey), (key.as_slice(), *seq));
            assert_eq!(&v, value);
            iter.prev();
        }
        assert!(!iter.valid());
    }

    #[test]
    fn test_memtable_empty_user_key() {
        let mt = MemTable::new(options::for_test().cmp);
        assert!(mt.add(SequenceNumber::of(5), ValueType::TypeValue, b"", b"v5"));
        assert!(mt.add(SequenceNumber::of(6), ValueType::TypeDeletion, b"", b""));
        assert!(mt.add(SequenceNumber::of(7), ValueType::TypeValue, b"a", b"va"));
        assert_eq!(
            mt.get(&LookupKey::new(b"", SequenceNumber::of(5))),
            LookupResult::Value(b"v5".to_vec())
        );
        assert_eq!(
            mt.get(&LookupKey::new(b"", SequenceNumber::of(9))),
            LookupResult::Deleted
        );
        assert_eq!(
            mt.get(&LookupKey::new(b"", SequenceNumber::of(4))),
            LookupResult::NotFound
        );

        let mut iter = mt.iter();
        iter.seek(
            LookupKey::new(b"", SequenceNumber::of(100))
                .internal_key()
                .as_bytes(),
        );
        let (ikey, _) = iter.current().unwrap();
        assert_eq!(split_internal_key(&ikey), (&b""[..], 6));
    }

    #[test]
    fn test_memtable_get_does_not_match_prefix_keys() {
        let mt = MemTable::new(options::for_test().cmp);
        assert!(mt.add(SequenceNumber::of(1), ValueType::TypeValue, b"abc", b"1"));
        assert_eq!(
            mt.get(&LookupKey::new(b"ab", SequenceNumber::of(10))),
            LookupResult::NotFound
        );
        assert_eq!(
            mt.get(&LookupKey::new(b"abcd", SequenceNumber::of(10))),
            LookupResult::NotFound
        );
        assert_eq!(
            mt.get(&LookupKey::new(b"abc", SequenceNumber::of(10))),
            LookupResult::Value(b"1".to_vec())
        );
    }

    #[test]
    fn test_memtable_max_sequence_number() {
        use crate::util::types::SequenceNumber;
        let mt = MemTable::new(options::for_test().cmp);
        assert!(mt.add(SequenceNumber::MAX, ValueType::TypeValue, b"k", b"max"));
        assert!(mt.add(SequenceNumber::of(1), ValueType::TypeValue, b"k", b"one"));
        assert_eq!(
            mt.get(&LookupKey::new(b"k", SequenceNumber::MAX)),
            LookupResult::Value(b"max".to_vec())
        );
        assert_eq!(
            mt.get(&LookupKey::new(
                b"k",
                SequenceNumber::of(SequenceNumber::MAX.get() - 1)
            )),
            LookupResult::Value(b"one".to_vec())
        );
    }

    /// A comparator under which distinct byte strings are equal: lookups follow the comparator.
    #[test]
    fn test_memtable_get_uses_user_comparator() {
        struct CaseInsensitive;
        impl Cmp for CaseInsensitive {
            fn cmp(&self, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
                a.to_ascii_lowercase().cmp(&b.to_ascii_lowercase())
            }
            fn id(&self) -> &'static str {
                "test.CaseInsensitive"
            }
            fn find_shortest_sep(&self, a: &[u8], _: &[u8]) -> Vec<u8> {
                a.to_vec()
            }
            fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
                a.to_vec()
            }
        }

        let mt = MemTable::new(Arc::new(CaseInsensitive));
        assert!(mt.add(SequenceNumber::of(1), ValueType::TypeValue, b"Key", b"1"));
        assert!(mt.add(SequenceNumber::of(2), ValueType::TypeDeletion, b"KEY", b""));
        assert!(mt.add(SequenceNumber::of(3), ValueType::TypeValue, b"kEy", b"3"));
        assert_eq!(
            mt.get(&LookupKey::new(b"key", SequenceNumber::of(1))),
            LookupResult::Value(b"1".to_vec())
        );
        assert_eq!(
            mt.get(&LookupKey::new(b"key", SequenceNumber::of(2))),
            LookupResult::Deleted
        );
        assert_eq!(
            mt.get(&LookupKey::new(b"KEY", SequenceNumber::of(3))),
            LookupResult::Value(b"3".to_vec())
        );
    }

    /// One writer publishes each added sequence number; readers looking up at a published
    /// sequence number must see exactly the newest write at or below it.
    #[test]
    fn test_memtable_concurrent_snapshot_reads() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::thread;

        const KEYS: u64 = 7;
        const WRITES: u64 = 5000;
        let mt = MemTable::new(options::for_test().cmp);
        let published = Arc::new(AtomicU64::new(0));
        let done = Arc::new(AtomicBool::new(false));

        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (mt, published, done) = (mt.clone(), published.clone(), done.clone());
                thread::spawn(move || {
                    let mut checks = 0;
                    loop {
                        let finished = done.load(Ordering::Acquire);
                        let seq = published.load(Ordering::Acquire);
                        for k in 0..KEYS {
                            let key = format!("key{}", k);
                            // Key k is written at every sequence number s with s % KEYS == k.
                            let expected = match (1..=seq).rev().find(|s| s % KEYS == k) {
                                Some(s) => LookupResult::Value(s.to_string().into_bytes()),
                                None => LookupResult::NotFound,
                            };
                            assert_eq!(
                                mt.get(&LookupKey::new(key.as_bytes(), SequenceNumber::of(seq))),
                                expected,
                                "key {} at {}",
                                k,
                                seq
                            );
                            checks += 1;
                        }
                        if finished {
                            break checks;
                        }
                    }
                })
            })
            .collect();

        for seq in 1..=WRITES {
            let key = format!("key{}", seq % KEYS);
            let value = seq.to_string();
            assert!(mt.add(
                SequenceNumber::of(seq),
                ValueType::TypeValue,
                key.as_bytes(),
                value.as_bytes()
            ));
            published.store(seq, Ordering::Release);
        }
        done.store(true, Ordering::Release);
        for r in readers {
            assert!(r.join().unwrap() > 0);
        }
    }
}
