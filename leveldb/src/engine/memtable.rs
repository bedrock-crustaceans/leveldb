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
    Value(Vec<u8>),
    Deleted,
    NotFound,
}

fn encode_entry(ukey: &[u8], seq: SequenceNumber, kind: ValueType, value: &[u8]) -> Box<[u8]> {
    let mut data = Vec::with_capacity(ukey.len() + size_of::<u64>() + value.len());
    append_internal_key(&mut data, ukey, seq, kind);
    data.extend_from_slice(value);
    data.into_boxed_slice()
}

fn user_key_prefix(internal_key: &[u8]) -> u64 {
    let user_key = InternalKey::from_bytes(internal_key).user_key().as_bytes();
    let mut padded = [0_u8; 8];
    for (dst, &byte) in padded.iter_mut().zip(user_key) {
        *dst = byte;
    }
    u64::from_be_bytes(padded)
}

trait Slot: Ord {
    fn new(data: Box<[u8]>, key_len: usize, cmp: &Comparator) -> Self;
    fn data(&self) -> &[u8];
    fn key_len(&self) -> usize;

    fn key(&self) -> &[u8] {
        self.data().get(..self.key_len()).unwrap_or_default()
    }

    fn value(&self) -> &[u8] {
        self.data().get(self.key_len()..).unwrap_or_default()
    }
}

struct Bytewise {
    prefix: u64,
    data: Box<[u8]>,
    key_len: usize,
}

impl Slot for Bytewise {
    fn new(data: Box<[u8]>, key_len: usize, _cmp: &Comparator) -> Bytewise {
        debug_assert!(key_len <= data.len());
        let prefix = user_key_prefix(data.get(..key_len).unwrap_or_default());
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
        self.key_len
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
    key_len: usize,
}

impl Slot for Custom {
    fn new(data: Box<[u8]>, key_len: usize, cmp: &Comparator) -> Custom {
        debug_assert!(key_len <= data.len());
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
        self.key_len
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
    let probe = |key: &[u8]| S::new(key.into(), key.len(), cmp);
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
        Some(key) => Bound::Excluded(S::new(key.into(), key.len(), cmp)),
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
        let klen = ukey.len() + size_of::<u64>();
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
mod tests;
