use crate::engine::memtables::Memtables;
use crate::util::cmp::Comparator;
use crate::util::error::{Error, Result};
use crate::util::key_types::{
    InternalKey, LookupKey, UserKey, ValueType, append_internal_key, cmp_internal_key,
};
use crate::util::types::SequenceNumber;

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::mem::size_of;
use std::ops::Bound;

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

fn encode_entry(ukey: &[u8], seq: SequenceNumber, t: ValueType, value: &[u8]) -> Box<[u8]> {
    let mut data = Vec::with_capacity(ukey.len() + size_of::<u64>() + value.len());
    append_internal_key(&mut data, ukey, seq, t);
    data.extend_from_slice(value);
    data.into_boxed_slice()
}

fn key_len(len: usize) -> u32 {
    u32::try_from(len).expect("memtable keys stay below 4 GiB")
}

fn user_key_prefix(internal_key: &[u8]) -> u64 {
    let user_key = InternalKey::from_bytes(internal_key).user_key().as_bytes();
    let mut padded = [0_u8; 8];
    let head = &user_key[..user_key.len().min(8)];
    padded[..head.len()].copy_from_slice(head);
    u64::from_be_bytes(padded)
}

trait Slot: Ord {
    fn new(data: Box<[u8]>, key_len: u32, cmp: &Comparator) -> Self;
    fn data(&self) -> &[u8];
    fn key_len(&self) -> usize;

    fn key(&self) -> &[u8] {
        &self.data()[..self.key_len()]
    }

    fn value(&self) -> &[u8] {
        &self.data()[self.key_len()..]
    }
}

struct Bytewise {
    prefix: u64,
    data: Box<[u8]>,
    key_len: u32,
}

impl Slot for Bytewise {
    fn new(data: Box<[u8]>, key_len: u32, _cmp: &Comparator) -> Bytewise {
        let prefix = user_key_prefix(&data[..key_len as usize]);
        Bytewise {
            prefix,
            data,
            key_len,
        }
    }

    fn data(&self) -> &[u8] {
        &self.data
    }

    fn key_len(&self) -> usize {
        self.key_len as usize
    }
}

impl Ord for Bytewise {
    fn cmp(&self, other: &Bytewise) -> Ordering {
        self.prefix.cmp(&other.prefix).then_with(|| {
            let a = InternalKey::from_bytes(self.key());
            let b = InternalKey::from_bytes(other.key());
            cmp_internal_key(&Comparator::Bytewise, a, b)
        })
    }
}

impl PartialOrd for Bytewise {
    fn partial_cmp(&self, other: &Bytewise) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Bytewise {
    fn eq(&self, other: &Bytewise) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Bytewise {}

struct Custom {
    data: Box<[u8]>,
    cmp: Comparator,
    key_len: u32,
}

impl Slot for Custom {
    fn new(data: Box<[u8]>, key_len: u32, cmp: &Comparator) -> Custom {
        Custom {
            data,
            cmp: cmp.clone(),
            key_len,
        }
    }

    fn data(&self) -> &[u8] {
        &self.data
    }

    fn key_len(&self) -> usize {
        self.key_len as usize
    }
}

impl Ord for Custom {
    fn cmp(&self, other: &Custom) -> Ordering {
        let a = InternalKey::from_bytes(self.key());
        let b = InternalKey::from_bytes(other.key());
        cmp_internal_key(&self.cmp, a, b)
    }
}

impl PartialOrd for Custom {
    fn partial_cmp(&self, other: &Custom) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Custom {
    fn eq(&self, other: &Custom) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Custom {}

enum Entries {
    Bytewise(BTreeSet<Bytewise>),
    Custom(BTreeSet<Custom>),
}

#[derive(Clone, Copy)]
enum Read<'k> {
    First,
    Last,
    Seek(&'k [u8]),
    After(&'k [u8]),
    Before(&'k [u8]),
}

fn find<'a, S: Slot>(
    set: &'a BTreeSet<S>,
    cmp: &Comparator,
    read: Read<'_>,
) -> Option<(&'a [u8], &'a [u8])> {
    let probe = |key: &[u8]| S::new(key.into(), key_len(key.len()), cmp);
    let found = match read {
        Read::First => set.iter().next(),
        Read::Last => set.iter().next_back(),
        Read::Seek(key) => set
            .range((Bound::Included(probe(key)), Bound::Unbounded))
            .next(),
        Read::After(key) => set
            .range((Bound::Excluded(probe(key)), Bound::Unbounded))
            .next(),
        Read::Before(key) => set.range(..probe(key)).next_back(),
    };
    found.map(|slot| (slot.key(), slot.value()))
}

fn after<'a, S: Slot>(
    set: &'a BTreeSet<S>,
    cmp: &Comparator,
    after: Option<&[u8]>,
) -> impl Iterator<Item = (&'a [u8], &'a [u8])> + use<'a, S> {
    let start = match after {
        Some(key) => Bound::Excluded(S::new(key.into(), key_len(key.len()), cmp)),
        None => Bound::Unbounded,
    };
    set.range((start, Bound::Unbounded))
        .map(|slot| (slot.key(), slot.value()))
}

enum Either<A, B> {
    A(A),
    B(B),
}

impl<T, A: Iterator<Item = T>, B: Iterator<Item = T>> Iterator for Either<A, B> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        match self {
            Either::A(iter) => iter.next(),
            Either::B(iter) => iter.next(),
        }
    }
}

const BYTEWISE_OVERHEAD: usize = size_of::<Bytewise>();
const CUSTOM_OVERHEAD: usize = size_of::<Custom>();

/// The writes not yet in a table, ordered by internal key: user key, then newest first. It is
/// plain data owned by the engine; readers that outlive a borrow go through a [`MemCursor`].
pub struct MemTable {
    entries: Entries,
    cmp: Comparator,
    usage: usize,
}

impl MemTable {
    /// Returns an empty memtable ordered by `cmp` on user keys.
    pub fn new(cmp: Comparator) -> MemTable {
        let entries = if matches!(cmp, Comparator::Bytewise) {
            Entries::Bytewise(BTreeSet::new())
        } else {
            Entries::Custom(BTreeSet::new())
        };
        MemTable {
            entries,
            cmp,
            usage: 0,
        }
    }

    pub fn len(&self) -> usize {
        match &self.entries {
            Entries::Bytewise(set) => set.len(),
            Entries::Custom(set) => set.len(),
        }
    }

    pub fn approx_mem_usage(&self) -> usize {
        self.usage
    }

    fn overhead(&self) -> usize {
        match &self.entries {
            Entries::Bytewise(_) => BYTEWISE_OVERHEAD,
            Entries::Custom(_) => CUSTOM_OVERHEAD,
        }
    }

    /// The bytes of keys and values held, without the per-entry bookkeeping.
    pub fn payload_bytes(&self) -> usize {
        self.usage - self.len() * self.overhead()
    }

    fn user_cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.cmp.cmp(a, b)
    }

    /// Adds an entry. Returns false, leaving the memtable unchanged, if an entry with the same
    /// key and sequence number is already present.
    #[must_use]
    pub fn add<'k>(
        &mut self,
        seq: SequenceNumber,
        t: ValueType,
        key: impl Into<UserKey<'k>>,
        value: &[u8],
    ) -> bool {
        let ukey = key.into().as_bytes();
        let klen = key_len(ukey.len() + size_of::<u64>());
        let data = encode_entry(ukey, seq, t, value);
        let added = self.overhead() + data.len();
        let inserted = match &mut self.entries {
            Entries::Bytewise(set) => set.insert(Bytewise::new(data, klen, &self.cmp)),
            Entries::Custom(set) => set.insert(Custom::new(data, klen, &self.cmp)),
        };
        if inserted {
            self.usage += added;
        }
        inserted
    }

    /// Looks up the newest entry for `key`'s user key at or below its sequence number.
    pub fn get(&self, key: &LookupKey) -> LookupResult {
        let Some((found, value)) = self.seek(key.internal_key().as_bytes()) else {
            return LookupResult::NotFound;
        };
        let ikey = InternalKey::from_bytes(found);
        if self.user_cmp(key.user_key().as_bytes(), ikey.user_key().as_bytes()) != Ordering::Equal {
            return LookupResult::NotFound;
        }
        if ikey.value_type() == Some(ValueType::TypeValue) {
            LookupResult::Value(value.to_vec())
        } else {
            LookupResult::Deleted
        }
    }

    fn find(&self, read: Read<'_>) -> Option<(&[u8], &[u8])> {
        match &self.entries {
            Entries::Bytewise(set) => find(set, &self.cmp, read),
            Entries::Custom(set) => find(set, &self.cmp, read),
        }
    }

    pub fn first(&self) -> Option<(&[u8], &[u8])> {
        self.find(Read::First)
    }

    pub fn last(&self) -> Option<(&[u8], &[u8])> {
        self.find(Read::Last)
    }

    pub fn seek(&self, key: &[u8]) -> Option<(&[u8], &[u8])> {
        self.find(Read::Seek(key))
    }

    pub fn after(&self, key: &[u8]) -> Option<(&[u8], &[u8])> {
        self.find(Read::After(key))
    }

    pub fn before(&self, key: &[u8]) -> Option<(&[u8], &[u8])> {
        self.find(Read::Before(key))
    }

    #[cfg(test)]
    /// Every entry, in order, as an internal key and a value.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.entries_after(None)
    }

    /// The entries after the one with internal key `after` (all of them if it is `None`), in
    /// order, so that a long scan can be resumed in slices.
    pub fn entries_after(&self, after_key: Option<&[u8]>) -> impl Iterator<Item = (&[u8], &[u8])> {
        match &self.entries {
            Entries::Bytewise(set) => Either::A(after(set, &self.cmp, after_key)),
            Entries::Custom(set) => Either::B(after(set, &self.cmp, after_key)),
        }
    }
}

enum Place {
    BeforeFirst,
    On,
    Exhausted,
    Stopped(Error),
}

/// A position in one memtable that holds nothing of it but a copy of the current entry and the id
/// of the memtable. Every move looks the entry it lands on up in the memtable it is given, so the
/// memtable may change or be replaced between moves.
///
/// This cursor does not skip deleted entries.
pub struct MemCursor {
    id: u64,
    place: Place,
    key: Vec<u8>,
    value: Vec<u8>,
}

impl MemCursor {
    pub fn new(id: u64) -> MemCursor {
        MemCursor {
            id,
            place: Place::BeforeFirst,
            key: Vec::new(),
            value: Vec::new(),
        }
    }

    fn land(&mut self, found: Option<(&[u8], &[u8])>) {
        match found {
            Some((key, value)) => {
                self.key.clear();
                self.key.extend_from_slice(key);
                self.value.clear();
                self.value.extend_from_slice(value);
                self.place = Place::On;
            }
            None => self.place = Place::Exhausted,
        }
    }

    fn table<'a>(&mut self, tables: &'a Memtables) -> Option<&'a MemTable> {
        match tables.table(self.id) {
            Ok(table) => Some(table),
            Err(e) => {
                self.place = Place::Stopped(e);
                None
            }
        }
    }

    pub(super) fn advance(&mut self, tables: &Memtables) {
        let before_first = match self.place {
            Place::BeforeFirst => true,
            Place::On => false,
            Place::Exhausted | Place::Stopped(_) => return,
        };
        let Some(table) = self.table(tables) else {
            return;
        };
        let found = if before_first {
            table.first()
        } else {
            table.after(&self.key)
        };
        self.land(found);
    }

    pub(super) fn seek(&mut self, tables: &Memtables, to: &[u8]) {
        if let Place::Stopped(_) = self.place {
            return;
        }
        let ikey = InternalKey::from_bytes(to);
        let seq = ikey.seq().unwrap_or(SequenceNumber::ZERO);
        let target = LookupKey::new(ikey.user_key(), seq);
        let Some(table) = self.table(tables) else {
            return;
        };
        self.land(table.seek(target.internal_key().as_bytes()));
    }

    pub(super) fn prev(&mut self, tables: &Memtables) {
        if !matches!(self.place, Place::On) {
            return;
        }
        let Some(table) = self.table(tables) else {
            return;
        };
        self.land(table.before(&self.key));
    }

    pub(super) fn seek_to_last(&mut self, tables: &Memtables) {
        if let Place::Stopped(_) = self.place {
            return;
        }
        let Some(table) = self.table(tables) else {
            return;
        };
        self.land(table.last());
    }

    pub fn rewind(&mut self) {
        if !matches!(self.place, Place::Stopped(_)) {
            self.place = Place::BeforeFirst;
        }
    }

    pub fn is_valid(&self) -> bool {
        matches!(self.place, Place::On)
    }

    pub fn entry(&self) -> Option<(&[u8], &[u8])> {
        matches!(self.place, Place::On).then_some((&self.key[..], &self.value[..]))
    }

    pub fn failure(&self) -> Result<()> {
        match &self.place {
            Place::Stopped(e) => Err(e.clone()),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use crate::util::iterator::LdbIterator;
    use crate::util::key_types::{InternalKeyBuf, Tag};
    use crate::util::test_util::{LdbIteratorIter, test_iterator_properties};

    struct Bound {
        tables: Memtables,
        cursor: MemCursor,
    }

    fn cursor(table: MemTable) -> Bound {
        Bound {
            tables: Memtables::new(table),
            cursor: MemCursor::new(0),
        }
    }

    impl LdbIterator for Bound {
        fn advance(&mut self) -> bool {
            self.cursor.advance(&self.tables);
            self.cursor.is_valid()
        }
        fn seek(&mut self, key: &[u8]) {
            self.cursor.seek(&self.tables, key);
        }
        fn prev(&mut self) -> bool {
            self.cursor.prev(&self.tables);
            self.cursor.is_valid()
        }
        fn seek_to_last(&mut self) {
            self.cursor.seek_to_last(&self.tables);
        }
        fn current_entry(&self) -> Option<(&[u8], &[u8])> {
            self.cursor.entry()
        }
        fn reset(&mut self) {
            self.cursor.rewind();
        }
        fn valid(&self) -> bool {
            self.cursor.is_valid()
        }
        fn status(&self) -> Result<()> {
            self.cursor.failure()
        }
    }

    fn get_memtable() -> MemTable {
        let mut mt = MemTable::new(options::for_test().cmp);
        let entries = [
            (ValueType::TypeValue, 115, "abc", "122"),
            (ValueType::TypeValue, 120, "abc", "123"),
            (ValueType::TypeValue, 121, "abd", "124"),
            (ValueType::TypeDeletion, 122, "abe", "125"),
            (ValueType::TypeValue, 123, "abf", "126"),
        ];

        for e in &entries {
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
        let mut mt = MemTable::new(options::for_test().cmp);
        assert!(mt.add(
            SequenceNumber::of(123),
            ValueType::TypeValue,
            "abc".as_bytes(),
            "123".as_bytes(),
        ));

        assert_eq!(
            mt.entries().next().unwrap(),
            (&[97, 98, 99, 1, 123, 0, 0, 0, 0, 0, 0][..], &b"123"[..])
        );
        assert_eq!(
            cursor(mt).next().unwrap().0,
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
        let mut iter = cursor(mt);

        assert!(!iter.valid());
        iter.next();
        assert!(iter.valid());
        assert_eq!(
            iter.current().unwrap().0,
            vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
        );
        iter.reset();
        assert!(!iter.valid());
    }

    #[test]
    fn test_memtable_iterator_seek() {
        let mt = get_memtable();
        let mut iter = cursor(mt);

        assert!(!iter.valid());

        iter.seek(
            LookupKey::new("abc".as_bytes(), SequenceNumber::of(400))
                .internal_key()
                .as_bytes(),
        );
        let (gotkey, gotval) = iter.current().unwrap();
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
        let (gotkey, gotval) = iter.current().unwrap();
        let gotkey = InternalKeyBuf::from_vec(gotkey).into_user_key().into_vec();
        assert_eq!(
            ("abd".as_bytes(), "124".as_bytes()),
            (gotkey.as_slice(), gotval.as_slice())
        );
    }

    #[test]
    fn test_memtable_iterator_fwd() {
        let mt = get_memtable();
        let mut iter = cursor(mt);

        let expected = [
            "123".as_bytes(), /* i.e., the abc entry with
                               * higher sequence number comes first */
            "122".as_bytes(),
            "124".as_bytes(),
            // deleted entry:
            "125".as_bytes(),
            "126".as_bytes(),
        ];
        for (i, (_k, v)) in LdbIteratorIter::wrap(&mut iter).enumerate() {
            assert_eq!(v, expected[i]);
        }
    }

    #[test]
    fn test_memtable_iterator_reverse() {
        let mt = get_memtable();
        let mut iter = cursor(mt);

        // Bigger sequence number comes first
        iter.next();
        assert!(iter.valid());
        assert_eq!(
            iter.current().unwrap().0,
            vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.next();
        assert!(iter.valid());
        assert_eq!(
            iter.current().unwrap().0,
            vec![97, 98, 99, 1, 115, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.next();
        assert!(iter.valid());
        assert_eq!(
            iter.current().unwrap().0,
            vec![97, 98, 100, 1, 121, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.prev();
        assert!(iter.valid());
        assert_eq!(
            iter.current().unwrap().0,
            vec![97, 98, 99, 1, 115, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.prev();
        assert!(iter.valid());
        assert_eq!(
            iter.current().unwrap().0,
            vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
        );

        iter.prev();
        assert!(!iter.valid());
    }

    #[test]
    fn test_memtable_iterator_behavior() {
        let mut mt = MemTable::new(options::for_test().cmp);
        let entries = [
            (115, "abc", "122"),
            (120, "abd", "123"),
            (121, "abe", "124"),
            (123, "abf", "126"),
        ];

        for e in &entries {
            assert!(mt.add(
                SequenceNumber::of(e.0),
                ValueType::TypeValue,
                e.1.as_bytes(),
                e.2.as_bytes()
            ));
        }

        test_iterator_properties(cursor(mt));
    }

    #[test]
    fn test_memtable_add_duplicate() {
        let mut mt = MemTable::new(options::for_test().cmp);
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

        let mut mt = MemTable::new(options::for_test().cmp);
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
                for fill in *b"vw" {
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

        let mut iter = cursor(mt);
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
        let mut mt = MemTable::new(options::for_test().cmp);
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

        let mut iter = cursor(mt);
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
        let mut mt = MemTable::new(options::for_test().cmp);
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
        let mut mt = MemTable::new(options::for_test().cmp);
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
        impl crate::util::cmp::Cmp for CaseInsensitive {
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

        let mut mt = MemTable::new(crate::util::cmp::Comparator::new(CaseInsensitive));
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

    fn many_keys() -> MemTable {
        let mut mt = MemTable::new(options::for_test().cmp);
        for (i, c) in ('a'..='z').enumerate() {
            let key = format!("ab{c}");
            assert!(mt.add(
                SequenceNumber::of(i as u64 + 1),
                ValueType::TypeValue,
                key.as_bytes(),
                b"def"
            ));
        }
        mt
    }

    fn user_key_of(iter: &impl LdbIterator) -> Option<Vec<u8>> {
        iter.key().map(|k| split_internal_key(k).0.to_vec())
    }

    fn lookup(key: &[u8]) -> Vec<u8> {
        LookupKey::new(key, SequenceNumber::MAX)
            .internal_key()
            .as_bytes()
            .to_vec()
    }

    #[test]
    fn test_memtable_cursor_on_an_empty_memtable() {
        let mt = MemTable::new(options::for_test().cmp);
        let mut iter = cursor(mt);
        iter.seek(&lookup(b"abc"));
        assert!(!iter.valid());
        iter.reset();
        assert!(!iter.advance());
        iter.seek_to_last();
        assert!(!iter.valid());
        assert!(iter.status().is_ok());
    }

    #[test]
    fn test_memtable_cursor_init_and_prev() {
        let mt = many_keys();
        let mut iter = cursor(mt);
        assert!(!iter.valid());
        iter.next();
        assert!(iter.valid());
        iter.prev();
        assert!(!iter.valid());
        assert!(!iter.prev());
        iter.seek(&lookup(b"abc"));
        assert!(iter.prev());
        assert_eq!(user_key_of(&iter), Some(b"abb".to_vec()));
    }

    #[test]
    fn test_memtable_cursor_seek_boundaries() {
        let mt = many_keys();
        let mut iter = cursor(mt);
        iter.seek(&lookup(b"abz"));
        assert_eq!(user_key_of(&iter), Some(b"abz".to_vec()));
        iter.seek(&lookup(b"ab{"));
        assert!(!iter.valid());
        iter.seek(&lookup(b""));
        assert_eq!(user_key_of(&iter), Some(b"aba".to_vec()));
        iter.prev();
        assert!(!iter.valid());
        iter.seek_to_last();
        assert_eq!(user_key_of(&iter), Some(b"abz".to_vec()));
        assert!(!iter.advance());
        assert!(!iter.advance());
        assert!(!iter.prev());
        assert_eq!(iter.current(), None);
    }

    #[test]
    fn test_memtable_cursor_walks_back_to_the_front() {
        let mt = many_keys();
        let mut iter = cursor(mt);
        iter.seek_to_last();
        let mut seen = 1;
        while iter.prev() {
            seen += 1;
        }
        assert_eq!(seen, 26);
        assert!(!iter.valid());
    }

    #[test]
    fn test_memtable_cursor_sees_a_memtable_that_changed_between_moves() {
        let mut iter = cursor(many_keys());
        iter.next();
        assert_eq!(user_key_of(&iter), Some(b"aba".to_vec()));

        assert!(iter.tables.active.add(
            SequenceNumber::of(100),
            ValueType::TypeValue,
            b"abaa",
            b"later"
        ));
        iter.next();
        assert_eq!(user_key_of(&iter), Some(b"abaa".to_vec()));
    }

    #[test]
    fn test_memtable_cursor_stops_when_its_memtable_is_gone() {
        let mut iter = cursor(many_keys());
        iter.cursor = MemCursor::new(7);
        assert!(!iter.advance());
        assert!(!iter.valid());
        assert!(iter.status().is_err());
        iter.reset();
        assert!(iter.status().is_err());
    }
}
