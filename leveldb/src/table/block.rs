#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use std::cmp::Ordering;

use bytes::Bytes;
use integer_encoding::VarInt;
use smallvec::SmallVec;

use crate::util::cmp::KeyOrder;
use crate::util::coding::slice_within;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::{ErrorKind, Result, err};

const RESTART_WIDTH: usize = 4;
const INLINE_KEY_LEN: usize = 32;

/// The bytes of a decoded block, shared by cheap clones. Contents that borrow a range of a larger
/// buffer keep the whole buffer alive.
#[derive(Clone, Debug)]
pub struct BlockContents {
    bytes: Bytes,
}

impl BlockContents {
    /// Contents that own `bytes`.
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> BlockContents {
        BlockContents::from_bytes(Bytes::from(bytes))
    }

    /// Contents backed by `bytes` without copying them.
    #[must_use]
    pub fn from_bytes(bytes: Bytes) -> BlockContents {
        BlockContents { bytes }
    }

    /// Contents that share `len` bytes of `buffer` from `start`, or `None` if they lie outside it.
    #[must_use]
    pub fn shared(buffer: &Bytes, start: usize, len: usize) -> Option<BlockContents> {
        let end = start.checked_add(len)?;
        slice_within(buffer, start, end).map(BlockContents::from_bytes)
    }
}

impl From<Vec<u8>> for BlockContents {
    fn from(bytes: Vec<u8>) -> BlockContents {
        BlockContents::new(bytes)
    }
}

impl std::ops::Deref for BlockContents {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

impl AsRef<[u8]> for BlockContents {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

struct ParsedEntry<'a> {
    shared: usize,
    head_len: usize,
    suffix: &'a [u8],
    value: &'a [u8],
}

impl<'a> ParsedEntry<'a> {
    fn parse(region: &'a [u8]) -> Option<ParsedEntry<'a>> {
        let (shared, unshared, value_len, head_len) = match *region {
            [a, b, c, ..] if (a | b | c) < 0x80 => {
                (usize::from(a), usize::from(b), usize::from(c), 3)
            }
            _ => ParsedEntry::parse_wide_head(region)?,
        };
        let (suffix, rest) = region.get(head_len..)?.split_at_checked(unshared)?;
        Some(ParsedEntry {
            shared,
            head_len,
            suffix,
            value: rest.get(..value_len)?,
        })
    }

    fn parse_wide_head(region: &[u8]) -> Option<(usize, usize, usize, usize)> {
        let mut fields = [0_usize; 3];
        let mut used = 0_usize;
        for field in &mut fields {
            let (number, width) = u64::decode_var(region.get(used..)?)?;
            *field = usize::try_from(number).ok()?;
            used = used.checked_add(width)?;
        }
        let [shared, unshared, value_len] = fields;
        Some((shared, unshared, value_len, used))
    }
}

#[derive(Clone, Copy)]
struct Restarts {
    start: usize,
    count: usize,
}

impl Restarts {
    fn locate(block: &[u8]) -> Option<Restarts> {
        let (body, count_bytes) = block.split_last_chunk::<RESTART_WIDTH>()?;
        let count = u32::from_le_bytes(*count_bytes) as usize;
        let start = body.len().checked_sub(count.checked_mul(RESTART_WIDTH)?)?;
        let restarts = Restarts { start, count };
        (count > 0 && restarts.offset(block, 0) == Some(0)).then_some(restarts)
    }

    fn offset(self, block: &[u8], index: usize) -> Option<usize> {
        let at = index.checked_mul(RESTART_WIDTH)?.checked_add(self.start)?;
        let (word, _) = block.get(at..)?.split_first_chunk::<RESTART_WIDTH>()?;
        Some(u32::from_le_bytes(*word) as usize)
    }

    fn key(self, block: &[u8], index: usize) -> Option<&[u8]> {
        let at = self.offset(block, index)?;
        let entry = ParsedEntry::parse(block.get(at..self.start)?)?;
        (entry.shared == 0).then_some(entry.suffix)
    }

    fn index_before(self, block: &[u8], offset: usize) -> Option<usize> {
        let (mut low, mut high) = (0, self.count);
        while low < high {
            let mid = low.midpoint(high);
            if self.offset(block, mid)? < offset {
                low = mid.saturating_add(1);
            } else {
                high = mid;
            }
        }
        low.checked_sub(1)
    }
}

/// An immutable ordered set of key/value entries.
///
/// A block is a list of entries, then a list of restarts, then a fixed u32 restart count. An
/// entry is three varints (shared, non-shared, value size) followed by the key suffix and the
/// value. `shared` is how many bytes the key shares with the previous entry's key. A restart is
/// a fixed u32 offset of an entry.
#[derive(Clone)]
pub struct Block {
    contents: BlockContents,
    cmp: KeyOrder,
    restarts: Restarts,
}

impl Block {
    /// Returns a block over `contents`, ordered by `cmp`. Fails with `Corruption` if the restart
    /// array is too short, has an impossible count, or does not start at offset 0.
    pub fn new(cmp: KeyOrder, contents: BlockContents) -> Result<Block> {
        match Restarts::locate(&contents) {
            Some(restarts) => Ok(Block {
                contents,
                cmp,
                restarts,
            }),
            None => err(ErrorKind::Corruption, "bad block contents"),
        }
    }

    /// Returns an iterator over this block. It shares the block's contents, so it can outlive
    /// the block.
    ///
    /// Reading a corrupt entry stops the iterator with a `Corruption` status.
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> BlockCursor {
        BlockCursor {
            block: self.contents.clone(),
            cmp: self.cmp.clone(),
            cursor: Position::new(self.restarts),
        }
    }

    /// Finds the first entry at or after `key` and returns what `found` makes of its key and
    /// value, or `None` if there is no such entry.
    pub fn seek_with<R>(
        &self,
        key: &[u8],
        found: impl FnOnce(&[u8], &[u8]) -> R,
    ) -> Result<Option<R>> {
        let mut cursor = Position::new(self.restarts);
        cursor.seek_ge(&self.contents, &self.cmp, key);
        cursor.failure()?;
        Ok(cursor
            .current_entry(&self.contents)
            .map(|(k, v)| found(k, v)))
    }

    #[cfg(test)]
    pub fn contents(&self) -> BlockContents {
        self.contents.clone()
    }

    /// The size of the block's contents in bytes.
    pub fn len(&self) -> usize {
        self.contents.len()
    }
}

#[derive(Clone, Copy)]
struct Entry {
    start: usize,
    value: usize,
    end: usize,
}

#[derive(Clone, Copy)]
enum Place {
    Before(usize),
    On(Entry),
    Done,
}

/// A position in a block's entries. The block bytes are passed to each call.
struct Position {
    restarts: Restarts,
    place: Place,
    key: SmallVec<[u8; INLINE_KEY_LEN]>,
    error: Option<&'static str>,
}

#[allow(clippy::arithmetic_side_effects)]
impl Position {
    fn new(restarts: Restarts) -> Position {
        Position {
            restarts,
            place: Place::Before(0),
            key: SmallVec::new(),
            error: None,
        }
    }

    fn start_at(&mut self, offset: usize) {
        self.key.clear();
        self.place = Place::Before(offset);
    }

    fn rewind(&mut self) {
        self.start_at(0);
    }

    fn finish(&mut self) -> bool {
        self.place = Place::Done;
        false
    }

    fn corrupt(&mut self) -> bool {
        self.error.get_or_insert("bad entry in block");
        self.finish()
    }

    fn is_valid(&self) -> bool {
        matches!(self.place, Place::On(_))
    }

    fn entry(&self) -> Option<Entry> {
        match self.place {
            Place::On(entry) => Some(entry),
            _ => None,
        }
    }

    fn step_forward(&mut self, block: &[u8]) -> bool {
        if self.error.is_some() {
            return false;
        }
        let at = match self.place {
            Place::Done => return false,
            Place::Before(at) => at,
            Place::On(entry) => entry.end,
        };
        if at >= self.restarts.start {
            return self.finish();
        }
        let key_len = self.key.len();
        let parsed = block
            .get(at..self.restarts.start)
            .and_then(ParsedEntry::parse)
            .filter(|parsed| parsed.shared <= key_len);
        let Some(parsed) = parsed else {
            return self.corrupt();
        };
        self.key.truncate(parsed.shared);
        self.key.extend_from_slice(parsed.suffix);
        let value = at + parsed.head_len + parsed.suffix.len();
        self.place = Place::On(Entry {
            start: at,
            value,
            end: value + parsed.value.len(),
        });
        true
    }

    fn step_back(&mut self, block: &[u8]) -> bool {
        let Some(from) = self.entry() else {
            return false;
        };
        if from.start == 0 {
            return self.finish();
        }
        let Some(restart) = self
            .restarts
            .index_before(block, from.start)
            .and_then(|index| self.restarts.offset(block, index))
        else {
            return self.corrupt();
        };
        self.start_at(restart);
        while self.step_forward(block) {
            if self.entry().is_some_and(|entry| entry.end >= from.start) {
                return true;
            }
        }
        false
    }

    fn seek_ge(&mut self, block: &[u8], cmp: &KeyOrder, target: &[u8]) {
        self.rewind();
        if self.error.is_some() {
            self.finish();
            return;
        }
        let (mut low, mut high) = (1, self.restarts.count);
        while low < high {
            let mid = low.midpoint(high);
            let Some(key) = self.restarts.key(block, mid) else {
                self.corrupt();
                return;
            };
            if cmp.compare(key, target) == Ordering::Less {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        let Some(restart) = self.restarts.offset(block, low - 1) else {
            self.corrupt();
            return;
        };
        self.start_at(restart);
        while self.step_forward(block) {
            if cmp.compare(&self.key, target) != Ordering::Less {
                return;
            }
        }
    }

    fn seek_last(&mut self, block: &[u8]) {
        let last_restart = self.restarts.offset(block, self.restarts.count - 1);
        if self.error.is_some() || self.restarts.start == 0 {
            self.finish();
            return;
        }
        match last_restart {
            Some(restart) if restart < self.restarts.start => self.start_at(restart),
            _ => {
                self.corrupt();
                return;
            }
        }
        while self.step_forward(block) {
            if self.entry().is_some_and(|e| e.end >= self.restarts.start) {
                return;
            }
        }
    }

    fn last_key_and_count(&mut self, block: &[u8]) -> Option<(Vec<u8>, usize)> {
        self.rewind();
        let mut count = 0_usize;
        while self.step_forward(block) {
            count = count.saturating_add(1);
            if self.entry()?.end >= self.restarts.start {
                return Some((self.key.to_vec(), count));
            }
        }
        None
    }

    fn current_entry<'b>(&self, block: &'b [u8]) -> Option<(&[u8], &'b [u8])> {
        let entry = self.entry()?;
        Some((&self.key, block.get(entry.value..entry.end)?))
    }

    fn failure(&self) -> Result<()> {
        match self.error {
            Some(msg) => err(ErrorKind::Corruption, msg),
            None => Ok(()),
        }
    }
}

/// An iterator over the entries in a block. It does not borrow the [`Block`].
pub struct BlockCursor {
    block: BlockContents,
    cmp: KeyOrder,
    cursor: Position,
}

impl BlockCursor {
    /// The contents this iterator reads, shared with the block.
    pub fn contents(&self) -> BlockContents {
        self.block.clone()
    }

    /// Whether the iterator is on the first entry of the block.
    pub fn at_first_entry(&self) -> bool {
        self.cursor.entry().is_some_and(|entry| entry.start == 0)
    }

    /// The last key and the entry count of the whole block, or `None` if the block is empty or
    /// corrupt.
    pub fn last_key_and_entries(&self) -> Option<(Vec<u8>, usize)> {
        Position::new(self.cursor.restarts).last_key_and_count(&self.block)
    }
}

impl EntryCursor for BlockCursor {
    fn is_valid(&self) -> bool {
        self.cursor.is_valid()
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.cursor.current_entry(&self.block)
    }

    fn rewind(&mut self) {
        self.cursor.rewind();
    }

    fn failure(&self) -> Result<()> {
        self.cursor.failure()
    }
}

impl BlockingCursor for BlockCursor {
    fn step_forward(&mut self) -> bool {
        self.cursor.step_forward(&self.block)
    }

    fn step_back(&mut self) -> bool {
        self.cursor.step_back(&self.block)
    }

    fn seek_ge(&mut self, to: &[u8]) {
        self.cursor.seek_ge(&self.block, &self.cmp, to);
    }

    fn seek_last(&mut self) {
        self.cursor.seek_last(&self.block);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::options;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    const STEP_LIMIT: usize = 100_000;

    fn tamper(
        entries: &BTreeMap<Vec<u8>, Vec<u8>>,
        interval: usize,
        restart_edits: &[(u8, u32)],
        flips: &[(prop::sample::Index, u8)],
    ) -> Block {
        let mut opt = options::for_test();
        opt.block_restart_interval = interval;
        let mut builder = opt.table_options().data_block_builder();
        for (k, v) in entries {
            builder.add(k, v);
        }
        let mut data = builder.finish().unwrap().to_vec();
        let restarts = Restarts::locate(&data).unwrap();
        let total = u32::try_from(data.len()).unwrap();
        let entries_len = u32::try_from(restarts.start).unwrap();
        for (index, &(kind, noise)) in (1..restarts.count).zip(restart_edits) {
            let value = match kind {
                0 => 0,
                1 => noise % (entries_len + 1),
                2 => entries_len,
                3 => u32::MAX,
                4 => total + noise % 16,
                5 => noise,
                _ => continue,
            };
            let at = restarts.start + RESTART_WIDTH * index;
            data[at..at + RESTART_WIDTH].copy_from_slice(&value.to_le_bytes());
        }
        if restarts.start > 0 {
            for (position, mask) in flips {
                data[position.index(restarts.start)] ^= mask;
            }
        }
        Block::new(opt.cmp, BlockContents::new(data)).unwrap()
    }

    fn check_invariants(it: &BlockCursor) {
        if let Place::On(entry) = it.cursor.place {
            assert!(entry.start < entry.value || entry.value == entry.end);
            assert!(entry.value <= entry.end && entry.end <= it.cursor.restarts.start);
            assert!(it.entry().is_some());
        } else {
            assert!(it.entry().is_none());
        }
    }

    fn drain(it: &mut BlockCursor) {
        let mut steps = 0;
        while it.step_forward() {
            steps += 1;
            assert!(steps <= STEP_LIMIT, "forward walk did not end");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn arbitrary_bytes_never_panic(
            data in proptest::collection::vec(any::<u8>(), 0..1024),
            target in proptest::collection::vec(any::<u8>(), 0..64),
        ) {
            let Ok(block) = Block::new(options::for_test().cmp, BlockContents::new(data)) else {
                return Ok(());
            };
            let mut it = block.iter();
            drain(&mut it);
            it.seek_ge(&target);
            drain(&mut it);
            it.seek_last();
            let mut steps = 0;
            while it.step_back() {
                steps += 1;
                assert!(steps <= STEP_LIMIT, "backward walk did not end");
            }
            let _ = it.last_key_and_entries();
            let _ = block.seek_with(&target, |k, v| (k.len(), v.len()));
        }

        #[test]
        fn tampered_blocks_keep_the_cursor_consistent(
            entries in proptest::collection::btree_map(
                proptest::collection::vec(b'a'..=b'd', 1..6),
                proptest::collection::vec(any::<u8>(), 0..6),
                0..24,
            ),
            interval in 1usize..=3,
            restart_edits in proptest::collection::vec((0u8..7, any::<u32>()), 0..24),
            flips in proptest::collection::vec((any::<prop::sample::Index>(), 1u8..=255), 0..=3),
            ops in proptest::collection::vec(
                (0u8..5, proptest::collection::vec(b'a'..=b'd', 0..6)),
                0..60,
            ),
        ) {
            let block = tamper(&entries, interval, &restart_edits, &flips);
            let mut it = block.iter();
            for (op, key) in ops {
                match op {
                    0 => {
                        it.step_forward();
                    }
                    1 => {
                        if it.step_back() {
                            assert!(it.is_valid());
                        }
                    }
                    2 => it.seek_ge(&key),
                    3 => it.seek_last(),
                    _ => it.rewind(),
                }
                check_invariants(&it);
            }
        }

        #[test]
        fn built_blocks_read_back_in_order(
            pairs in proptest::collection::btree_map(
                proptest::collection::vec(any::<u8>(), 1..64),
                proptest::collection::vec(any::<u8>(), 0..64),
                0..50,
            ),
            interval in 1usize..20,
        ) {
            let mut opt = options::for_test();
            opt.block_restart_interval = interval;
            let mut builder = opt.table_options().data_block_builder();
            for (k, v) in &pairs {
                builder.add(k, v);
            }
            let block = Block::new(opt.cmp, builder.finish().unwrap()).unwrap();
            let mut it = block.iter();
            let mut seen = Vec::new();
            while let Some(pair) = it.next_entry() {
                seen.push(pair);
            }
            assert!(it.failure().is_ok());
            assert!(seen.into_iter().eq(pairs.clone()));
            let expected = pairs.keys().next_back().map(|k| (k.clone(), pairs.len()));
            assert_eq!(it.last_key_and_entries(), expected);
        }
    }
}
