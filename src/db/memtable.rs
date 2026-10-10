use crate::util::cmp::{Cmp, MemtableKeyCmp};
use crate::util::key_types::{
    build_memtable_key, parse_internal_key, parse_memtable_key, ValueType,
};
use crate::util::key_types::{LookupKey, UserKey};
use crate::util::skipmap::{SkipMap, SkipMapIter};
use crate::util::types::{current_key_val, LdbIterator, SequenceNumber};

use std::sync::Arc;

use integer_encoding::FixedInt;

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
    pub fn add(&self, seq: SequenceNumber, t: ValueType, key: UserKey<'_>, value: &[u8]) -> bool {
        self.map
            .insert(build_memtable_key(key, value, t, seq), Vec::new())
    }

    /// get returns the value for the given entry and whether the entry is marked as deleted. This
    /// is to distinguish between not-found and found-deleted.
    #[allow(unused_variables)]
    pub fn get(&self, key: &LookupKey) -> (Option<Vec<u8>>, bool) {
        let mut iter = self.map.iter();
        iter.seek(key.memtable_key());

        if let Some((foundkey, _)) = current_key_val(&iter) {
            let (fkeylen, fkeyoff, tag, vallen, valoff) = parse_memtable_key(&foundkey);

            // Compare user key with the USER comparator -- if equal, proceed. Byte equality is
            // wrong for custom comparators where distinct encodings compare equal.
            if self
                .user_cmp
                .cmp(key.user_key(), &foundkey[fkeyoff..fkeyoff + fkeylen])
                == std::cmp::Ordering::Equal
            {
                if tag & 0xff == ValueType::TypeValue as u64 {
                    return (Some(foundkey[valoff..valoff + vallen].to_vec()), false);
                } else {
                    return (None, true);
                }
            }
        }
        (None, false)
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
            let (keylen, keyoff, _, vallen, valoff) = parse_memtable_key(&key_bytes);
            let internal_key = key_bytes[keyoff..keyoff + keylen + u64::required_space()].to_vec();
            let value = key_bytes[valoff..valoff + vallen].to_vec();
            Some((internal_key, value))
        } else {
            None
        }
    }
    /// seek takes an InternalKey.
    fn seek(&mut self, to: &[u8]) {
        // Assemble the correct memtable key from the supplied InternalKey.
        let (_, seq, ukey) = parse_internal_key(to);
        self.skipmapiter
            .seek(LookupKey::new(ukey, seq).memtable_key());
    }
}

#[cfg(test)]
#[allow(unused_variables)]
mod tests {
    use super::*;
    use crate::options;
    use crate::util::key_types::{parse_tag, truncate_to_userkey};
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
            assert!(mt.add(e.1, e.0, e.2.as_bytes(), e.3.as_bytes()));
        }
        mt
    }

    #[test]
    fn test_memtable_parse_tag() {
        let tag = (12345 << 8) | 1;
        assert_eq!(parse_tag(tag), Some((ValueType::TypeValue, 12345)));
    }

    #[test]
    fn test_memtable_add() {
        let mt = MemTable::new(options::for_test().cmp);
        assert!(mt.add(
            123,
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
        if let Some(v) = mt.get(&LookupKey::new("abc".as_bytes(), 110)).0 {
            eprintln!("{:?}", v);
            panic!("found");
        }

        if let Some(v) = mt.get(&LookupKey::new("abf".as_bytes(), 110)).0 {
            eprintln!("{:?}", v);
            panic!("found");
        }

        // Bigger sequence number falls back to next smaller
        if let Some(v) = mt.get(&LookupKey::new("abc".as_bytes(), 116)).0 {
            assert_eq!(v, "122".as_bytes());
        } else {
            panic!("not found");
        }

        // Exact match works
        if let (Some(v), deleted) = mt.get(&LookupKey::new("abc".as_bytes(), 120)) {
            assert_eq!(v, "123".as_bytes());
            assert!(!deleted);
        } else {
            panic!("not found");
        }

        if let (None, deleted) = mt.get(&LookupKey::new("abe".as_bytes(), 122)) {
            assert!(deleted);
        } else {
            panic!("found deleted");
        }

        if let Some(v) = mt.get(&LookupKey::new("abf".as_bytes(), 129)).0 {
            assert_eq!(v, "126".as_bytes());
        } else {
            panic!("not found");
        }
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

        iter.seek(LookupKey::new("abc".as_bytes(), 400).internal_key());
        let (mut gotkey, gotval) = current_key_val(&iter).unwrap();
        truncate_to_userkey(&mut gotkey);
        assert_eq!(
            ("abc".as_bytes(), "123".as_bytes()),
            (gotkey.as_slice(), gotval.as_slice())
        );

        iter.seek(LookupKey::new("xxx".as_bytes(), 400).internal_key());
        assert!(!iter.valid());

        iter.seek(LookupKey::new("abd".as_bytes(), 400).internal_key());
        let (mut gotkey, gotval) = current_key_val(&iter).unwrap();
        truncate_to_userkey(&mut gotkey);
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
        let (keylen, keyoff, tag, vallen, valoff) = parse_memtable_key(&key);
        assert_eq!(keylen, 3);
        assert_eq!(&key[keyoff..keyoff + keylen], vec![1, 2, 3].as_slice());
        assert_eq!(tag, (123 << 8) | 1);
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
            assert!(mt.add(e.0, ValueType::TypeValue, e.1.as_bytes(), e.2.as_bytes()));
        }

        test_iterator_properties(mt.iter());
    }

    #[test]
    fn test_memtable_add_duplicate() {
        let mt = MemTable::new(options::for_test().cmp);
        assert!(mt.add(7, ValueType::TypeValue, b"abc", b"first"));
        assert!(!mt.add(7, ValueType::TypeValue, b"abc", b"second"));
        assert!(mt.add(8, ValueType::TypeValue, b"abc", b"third"));
        assert_eq!(mt.len(), 2);
        assert_eq!(
            mt.get(&LookupKey::new(b"abc", 7)).0,
            Some(b"first".to_vec())
        );
    }
}
