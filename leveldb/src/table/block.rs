use std::cmp::Ordering;

use crate::util::cmp::Comparator;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::iterator::LdbIterator;

use integer_encoding::FixedInt;

use std::sync::Arc;

/// The bytes of a decoded block, shared by cheap clones. A block may borrow a range of a larger
/// buffer, such as a compaction's read window, in which case it keeps the whole buffer alive.
#[derive(Clone, Debug)]
pub struct BlockContents {
    buffer: Arc<Vec<u8>>,
    start: usize,
    end: usize,
}

impl BlockContents {
    /// Contents that own `bytes`.
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> BlockContents {
        let end = bytes.len();
        BlockContents {
            buffer: Arc::new(bytes),
            start: 0,
            end,
        }
    }

    /// Contents that share `len` bytes of `buffer` from `start`, or `None` if they lie outside it.
    #[must_use]
    pub fn shared(buffer: &Arc<Vec<u8>>, start: usize, len: usize) -> Option<BlockContents> {
        let end = start.checked_add(len)?;
        (end <= buffer.len()).then(|| BlockContents {
            buffer: buffer.clone(),
            start,
            end,
        })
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
        &self.buffer[self.start..self.end]
    }
}

impl AsRef<[u8]> for BlockContents {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

/// Decode a LEB128 varint into a `usize` from the front of `buf`, returning (value, bytes
/// consumed). Returns None if the varint is truncated (continuation bit set with no following
/// byte) within `buf`, or if the decoded value doesn't fit in a `usize` (only reachable on 32-bit targets, where
/// silently truncating a value from a larger/corrupt block would produce a wrong offset instead of
/// failing). This is an inlined fast path replacing the generic `integer_encoding` decoder, which
/// the profile showed at ~10% of read-path instructions; the common single-byte case is
/// branch-light.
// Forced: this runs three times per entry in `BlockIter`'s hot loop, and a plain `#[inline]` hint
// leaves the call in when the caller grows.
#[allow(clippy::inline_always)]
#[inline(always)]
fn decode_varint_usize(buf: &[u8]) -> Option<(usize, usize)> {
    let mut result: u64 = 0;
    let mut shift = 0;
    let mut i = 0;
    while i < buf.len() {
        let b = buf[i];
        result |= u64::from(b & 0x7f) << shift;
        i += 1;
        if b & 0x80 == 0 {
            return usize::try_from(result).ok().map(|v| (v, i));
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    None
}

/// Parses the entry header at `offset` and returns SHARED, `NON_SHARED`, VALSIZE and the length
/// of the header. The header, key and value must all reside before `limit`, and SHARED cannot
/// exceed `key_len`, so a corrupt length can never slice out of bounds. The offsets involved are
/// at most `limit`, so they cannot wrap.
#[inline]
fn parse_entry_at(
    block: &[u8],
    offset: usize,
    limit: usize,
    key_len: usize,
) -> Option<(usize, usize, usize, usize)> {
    if offset >= limit {
        return None;
    }
    let region = &block[offset..limit];
    let (shared, shared_len) = decode_varint_usize(region)?;
    let (non_shared, non_shared_len) = decode_varint_usize(&region[shared_len..])?;
    let head = shared_len + non_shared_len;
    let (valsize, valsize_len) = decode_varint_usize(&region[head..])?;
    let head_len = head + valsize_len;
    if shared > key_len {
        return None;
    }
    let end = head_len.checked_add(non_shared)?.checked_add(valsize)?;
    if end > region.len() {
        return None;
    }
    Some((shared, non_shared, valsize, head_len))
}

/// A Block is an immutable ordered set of key/value entries.
///
/// The structure internally looks like follows:
///
/// A block is a list of ENTRIES followed by a list of RESTARTS, terminated by a fixed u32
/// `N_RESTARTS`.
///
/// An ENTRY consists of three varints, SHARED, `NON_SHARED`, VALSIZE, a KEY and a VALUE.
///
/// SHARED denotes how many bytes the entry's key shares with the previous one.
///
/// `NON_SHARED` is the size of the key minus SHARED.
///
/// VALSIZE is the size of the value.
///
/// KEY and VALUE are byte strings; the length of KEY is `NON_SHARED`.
///
/// A RESTART is a fixed u32 pointing to the beginning of an ENTRY.
///
/// `N_RESTARTS` contains the number of restarts.
#[derive(Clone)]
pub struct Block {
    contents: BlockContents,
    cmp: Comparator,
    /// Offset of the restart array, validated by `new`.
    restarts_off: usize,
    /// Number of restart points, validated by `new`; at least 1.
    num_restarts: usize,
}

impl Block {
    /// Returns a block over `contents`, ordered by `cmp`, or Corruption if its restart array is
    /// corrupt: too short, an impossible restart count, or a first restart point that isn't at
    /// offset 0 (every builder writes one there, even for an empty block).
    pub fn new(cmp: Comparator, contents: BlockContents) -> Result<Block> {
        let Some((restarts_off, num_restarts)) = valid_restarts(&contents) else {
            return err(ErrorKind::Corruption, "bad block contents");
        };
        Ok(Block {
            contents,
            cmp,
            restarts_off,
            num_restarts,
        })
    }

    /// Return an iterator over this block.
    /// Note that the iterator isn't bound to the block's lifetime; the iterator uses the same
    /// refcounted block contents as this block, meaning that if the iterator isn't released,
    /// the memory occupied by the block isn't, either)
    ///
    /// Entry parsing is bounded by the data region (see `BlockIter::parse_entry_and_advance`), so
    /// reading a corrupt entry stops the iterator with a Corruption status instead of panicking.
    // `BlockIter` is an `LdbIterator` cursor, which hands out entries by reference and can't be an
    // `Iterator`; `iter` is the name `Table` uses for the same cursors.
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> BlockIter {
        BlockIter {
            block: self.contents.clone(),
            cmp: self.cmp.clone(),

            offset: 0,
            restarts_off: self.restarts_off,
            num_restarts: self.num_restarts,
            current_entry_offset: 0,
            current_restart_ix: 0,

            key: Vec::new(),
            val_offset: None,
            exhausted: false,
            error: None,
        }
    }

    #[cfg(test)]
    pub fn contents(&self) -> BlockContents {
        self.contents.clone()
    }

    /// Returns the size of the block's contents in bytes. Used as the cache charge for this block.
    pub fn len(&self) -> usize {
        self.contents.len()
    }
}

/// Returns the (offset of the restarts array, number of restarts) within `block`, or None if they
/// are corrupt (see `Block::new`).
fn valid_restarts(block: &[u8]) -> Option<(usize, usize)> {
    let len = block.len();
    if len < 4 {
        return None;
    }
    let restarts = u32::decode_fixed(&block[len - 4..])? as usize;
    // The restart array is `restarts` u32s, plus the trailing u32 restart count.
    let max_restarts = (len - 4) / 4;
    if restarts == 0 || restarts > max_restarts {
        return None;
    }
    let restarts_off = len - 4 - 4 * restarts;
    if u32::decode_fixed(&block[restarts_off..restarts_off + 4])? != 0 {
        return None;
    }
    Some((restarts_off, restarts))
}

/// `BlockIter` is an iterator over the entries in a block. It doesn't depend on the Block's
/// lifetime, as it uses a refcounted block underneath.
pub struct BlockIter {
    /// The underlying block contents.
    /// TODO: Maybe (probably...) this needs an Arc.
    block: BlockContents,
    /// Key comparator (the only piece of `Options` the iterator needs). Holding just the `Arc<dyn
    /// Cmp>` instead of a full cloned `Options` avoids copying the whole options struct (and its
    /// several Arc refcount bumps + drop) on every `Block::iter()` -- and there are two such
    /// iterators built per point lookup (index block + data block).
    cmp: Comparator,
    /// offset of restarts area within the block.
    restarts_off: usize,
    /// number of restarts in the block, validated against the block length at construction time.
    /// 0 for a corrupt/invalid block.
    num_restarts: usize,

    /// start of next entry to be parsed.
    offset: usize,
    /// offset of the current entry.
    current_entry_offset: usize,
    /// index of the most recent restart.
    current_restart_ix: usize,

    /// We assemble the key from two parts usually, so we keep the current full key here.
    key: Vec<u8>,
    /// Offset of the current entry's value within the block (the value ends at `offset`), or
    /// None if the iterator isn't positioned on an entry.
    val_offset: Option<usize>,
    /// Whether the iterator ran off either end (or a seek found nothing), as opposed to being
    /// before the first entry; it then stays invalid until repositioned.
    exhausted: bool,
    /// Set once the block turns out to be corrupt; the iterator then stays invalid.
    error: Option<&'static str>,
}

impl BlockIter {
    /// Leaves the iterator invalid until it is repositioned.
    fn exhaust(&mut self) {
        self.reset();
        self.exhausted = true;
    }

    /// Stops the iterator at a corrupt entry (LevelDB's `CorruptionError`).
    fn corruption_error(&mut self) {
        self.error.get_or_insert("bad entry in block");
        self.reset();
    }

    /// Return the number of restarts in this block. This is validated against the block length
    /// when the iterator is constructed and is 0 for a corrupt/invalid block, so callers that index
    /// the restart array via `get_restart_point()` never read out of bounds.
    fn number_restarts(&self) -> usize {
        self.num_restarts
    }

    /// Seek to restart point `ix`. After the seek, `current()` will return the entry at that
    /// restart point. Returns false, with the iterator stopped at a corruption error, if there is
    /// no well-formed entry there.
    fn seek_to_restart_point(&mut self, ix: usize) -> bool {
        let off = self.get_restart_point(ix);

        self.offset = off;
        self.current_entry_offset = off;
        self.current_restart_ix = ix;
        // advances self.offset to point to the next entry. A well-formed restart point begins a
        // fresh key (shared == 0).
        let Some((0, non_shared, _, head_len)) = self.parse_entry_and_advance() else {
            self.corruption_error();
            return false;
        };
        self.assemble_key(off + head_len, 0, non_shared);
        true
    }

    /// Return the offset that restart `ix` points to.
    fn get_restart_point(&self, ix: usize) -> usize {
        let restart = self.restarts_off + 4 * ix;
        u32::decode_fixed(&self.block[restart..restart + 4]).unwrap() as usize
    }

    /// The layout of an entry is
    /// [SHARED varint, `NON_SHARED` varint, VALSIZE varint, KEY (`NON_SHARED` bytes),
    ///  VALUE (VALSIZE bytes)].
    ///
    /// Returns SHARED, `NON_SHARED`, VALSIZE and [length of length spec] from the current
    /// position, where 'length spec' is the length of the three values in the entry header, as
    /// described above.
    /// Advances `self.offset` to the beginning of the next entry.
    ///
    /// Entries only live in the data region `[0, restarts_off)`. All varint decodes and the
    /// resulting key/value byte ranges are bounded against `restarts_off` so a block that passes
    /// restart validation but carries corrupt entry data (e.g. an absurd or truncated length) can
    /// never slice out of bounds. On corruption this returns None; callers stop the iterator with
    /// a corruption error.
    fn parse_entry_and_advance(&mut self) -> Option<(usize, usize, usize, usize)> {
        let (shared, non_shared, valsize, head_len) =
            parse_entry_at(&self.block, self.offset, self.restarts_off, self.key.len())?;
        let val_offset = self.offset + head_len + non_shared;
        self.val_offset = Some(val_offset);
        self.offset = val_offset + valsize;
        Some((shared, non_shared, valsize, head_len))
    }

    /// The full key of restart point `ix`, borrowed from the block, or `None` if there is no
    /// well-formed entry there.
    fn restart_key(&self, ix: usize) -> Option<&[u8]> {
        let off = self.get_restart_point(ix);
        let (0, non_shared, _, head_len) = parse_entry_at(&self.block, off, self.restarts_off, 0)?
        else {
            return None;
        };
        let start = off + head_len;
        Some(&self.block[start..start + non_shared])
    }

    /// Assemble the current key from shared and non-shared parts (an entry usually contains only
    /// the part of the key that is different from the previous key).
    ///
    /// `off` is the offset of the key string within the whole block
    /// (`self.current_entry_offset` + entry header length); `shared` and
    /// `non_shared` are the lengths of the shared respectively non-shared parts of the key.
    /// Only `self.key` is mutated.
    fn assemble_key(&mut self, off: usize, shared: usize, non_shared: usize) {
        self.key.truncate(shared);
        if non_shared > 0 {
            let block_slice_ref: &[u8] = self.block.as_ref();
            self.key
                .extend_from_slice(&block_slice_ref[off..off + non_shared]);
        }
    }
}

impl LdbIterator for BlockIter {
    fn advance(&mut self) -> bool {
        if self.error.is_some() || self.exhausted {
            return false;
        }
        if self.offset >= self.restarts_off {
            self.exhaust();
            return false;
        }
        self.current_entry_offset = self.offset;

        let current_off = self.current_entry_offset;

        if let Some((shared, non_shared, _valsize, entry_head_len)) = self.parse_entry_and_advance()
        {
            self.assemble_key(current_off + entry_head_len, shared, non_shared);

            // Adjust current_restart_ix
            let num_restarts = self.number_restarts();
            while self.current_restart_ix + 1 < num_restarts
                && self.get_restart_point(self.current_restart_ix + 1) < self.current_entry_offset
            {
                self.current_restart_ix += 1;
            }
            true
        } else {
            // The entry at current_off is corrupt (a length runs past the data region, a varint is
            // truncated, or `shared` exceeds the current key).
            self.corruption_error();
            false
        }
    }

    fn reset(&mut self) {
        self.offset = 0;
        self.current_entry_offset = 0;
        self.val_offset = None;
        self.current_restart_ix = 0;
        self.key.clear();
        self.exhausted = false;
    }

    fn prev(&mut self) -> bool {
        if !self.valid() {
            return false;
        }
        // Seek to the last restart point, then scan forward looking for the key.
        let orig_offset = self.current_entry_offset;

        // On the first entry: nothing to go back to.
        if orig_offset == 0 {
            self.exhaust();
            return false;
        }

        // Restart 0 is at offset 0 (see `Block::valid_restarts`) and orig_offset > 0, so this stops
        // at index 0 at the latest.
        while self.get_restart_point(self.current_restart_ix) >= orig_offset {
            self.current_restart_ix -= 1;
        }

        self.offset = self.get_restart_point(self.current_restart_ix);

        let mut result;

        // Stop if the next entry would be the original one (self.offset always points to the start
        // of the next entry).
        //
        // advance() returns false on a corrupt entry; break in that case so a corrupt entry
        // between this restart point and orig_offset can't spin the loop forever.
        loop {
            result = self.advance();
            if !result || self.offset >= orig_offset {
                break;
            }
        }
        result
    }

    fn seek(&mut self, to: &[u8]) {
        self.reset();

        // No restarts means a corrupt block; the restart array can't be indexed safely.
        if self.error.is_some() || self.number_restarts() == 0 {
            self.exhausted = true;
            return;
        }

        let mut left = 0;
        let mut right = self.number_restarts() - 1;

        // Do a binary search over the restart points.
        while left < right {
            let middle = (left + right).div_ceil(2);
            let Some(restart_key) = self.restart_key(middle) else {
                self.corruption_error();
                return;
            };

            let c = self.cmp.cmp(restart_key, to);

            if c == Ordering::Less {
                left = middle;
            } else {
                right = middle - 1;
            }
        }

        assert_eq!(left, right);
        self.current_restart_ix = left;
        self.offset = self.get_restart_point(left);

        // Linear search from here on. Compare against the assembled key in place instead of
        // materializing an owned (key, value) pair per entry (as `self.next()` would), which
        // avoids two heap allocations (key clone + value copy) for every entry scanned.
        while self.advance() {
            if self.cmp.cmp(&self.key, to) >= Ordering::Equal {
                return;
            }
        }
    }

    fn valid(&self) -> bool {
        self.val_offset.is_some()
    }

    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        let val_offset = self.val_offset?;
        Some((&self.key, &self.block[val_offset..self.offset]))
    }

    // Seeks to the last restart point, then linearly advances to the final entry of the block.
    fn seek_to_last(&mut self) {
        // A block without entries has a single restart point at the (empty) data region's end, so
        // it must not be parsed. No restarts means a corrupt block; the restart array can't be
        // indexed safely.
        if self.error.is_some() || self.restarts_off == 0 || self.number_restarts() == 0 {
            self.exhaust();
            return;
        }
        self.exhausted = false;

        let num_restarts = self.number_restarts();
        if !self.seek_to_restart_point(num_restarts - 1) {
            return;
        }

        // Stop at last entry, before the iterator becomes invalid.
        //
        // We're checking the position before calling advance; if a restart point points to the
        // last entry, calling advance() will directly reset the iterator.
        //
        // advance() returns false both at the normal end and when it hits a corrupt entry; return
        // in that case so a corrupt mid-block entry can't spin this loop forever.
        while self.offset < self.restarts_off {
            if !self.advance() {
                return;
            }
        }
        debug_assert!(self.valid());
    }

    fn status(&self) -> Result<()> {
        match self.error {
            Some(msg) => err(ErrorKind::Corruption, msg),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use crate::table::block_builder::BlockBuilder;
    use crate::util::error::ErrorKind;
    use crate::util::iterator::LdbIterator;
    use crate::util::test_util::{LdbIteratorIter, test_iterator_properties};

    fn get_data() -> Vec<(&'static [u8], &'static [u8])> {
        vec![
            (b"key1", b"value1"),
            (b"loooooooooooooooooooooooooooooooooongerkey1", b"shrtvl1"),
            ("medium length key 1".as_bytes(), "some value 2".as_bytes()),
            (b"prefix_key1", b"value"),
            (b"prefix_key2", b"value"),
            (b"prefix_key3", b"value"),
        ]
    }

    #[test]
    fn test_block_iterator_properties() {
        let o = options::for_test();
        let mut builder = BlockBuilder::new(o.clone());
        let mut data = get_data();
        data.truncate(4);
        for &(k, v) in &data {
            builder.add(k, v);
        }
        let block_contents = builder.finish().unwrap();

        let block = Block::new(o.cmp.clone(), block_contents).unwrap().iter();
        test_iterator_properties(block);
    }

    #[test]
    fn test_block_empty() {
        let mut o = options::for_test();
        o.block_restart_interval = 16;
        let builder = BlockBuilder::new(o);

        let blockc = builder.finish().unwrap();
        assert_eq!(blockc.len(), 8);
        assert_eq!(*blockc, vec![0, 0, 0, 0, 1, 0, 0, 0]);

        let block = Block::new(test_cmp(), blockc).unwrap();

        assert_eq!(
            LdbIteratorIter::wrap(&mut block.iter()).count(),
            0,
            "expected 0 iterations"
        );
    }

    fn test_cmp() -> Comparator {
        options::for_test().cmp
    }

    /// `data`'s restart array is corrupt, so it must be rejected as a block.
    fn assert_bad_contents(data: Vec<u8>) {
        let e = Block::new(test_cmp(), BlockContents::new(data))
            .err()
            .expect("a corrupt block must be rejected");
        assert_eq!(e.kind(), ErrorKind::Corruption);
        assert!(e.message().contains("bad block contents"), "{e}");
    }

    // A hand-crafted block with a restart *count* of zero (this crate's own `BlockBuilder` never
    // emits such a block -- it always writes at least one restart point -- but other
    // implementations have been observed to). Must not panic.
    #[test]
    fn test_cpp_port_block_zero_restart_points() {
        assert_bad_contents(vec![0, 0, 0, 0]); // a single u32 restart count of 0
    }

    #[test]
    fn test_block_corrupt_too_short() {
        // A block buffer shorter than the 4-byte restart count must not panic.
        for bad in [vec![], vec![0u8], vec![0u8, 1], vec![0u8, 1, 2]] {
            assert_bad_contents(bad);
        }
    }

    #[test]
    fn test_block_corrupt_absurd_restart_count() {
        // A block whose trailing restart count is far larger than the block can hold must not
        // underflow/panic.
        assert_bad_contents(vec![0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff]);
    }

    #[test]
    fn test_block_corrupt_first_restart_not_at_zero() {
        // Two well-formed entries ("a" at 0, "b" at 5), but every restart point lies past the data
        // region instead of the first one being at offset 0. The count of 10 is at least the second
        // entry's offset: prev() from "b" used to read the count as a restart offset and assert.
        let mut data: Vec<u8> = vec![0, 1, 1, b'a', b'v', 0, 1, 1, b'b', b'v'];
        for _ in 0..10 {
            data.extend_from_slice(&100u32.to_le_bytes());
        }
        data.extend_from_slice(&10u32.to_le_bytes());
        assert_bad_contents(data);
    }

    #[test]
    fn test_block_corrupt_zero_restarts_with_entries() {
        // Entries followed by a restart count of zero and no restart array.
        let mut data: Vec<u8> = vec![0, 1, 1, b'a', b'v', 0, 1, 1, b'b', b'v'];
        data.extend_from_slice(&0u32.to_le_bytes());
        assert_bad_contents(data);
    }

    fn assert_status(it: &BlockIter, msg: &str) {
        let e = it
            .status()
            .expect_err("a corrupt block must report an error");
        assert_eq!(e.kind(), ErrorKind::Corruption);
        assert!(e.message().contains(msg), "{e}");
    }

    fn assert_bad_entry(it: &BlockIter) {
        assert_status(it, "bad entry in block");
    }

    // A corrupt entry stops the iterator for good: neither reset() nor a seek may restart it and
    // hand out the entries before the corruption as if the block had ended.
    #[test]
    fn test_block_corrupt_entry_is_sticky() {
        // "a" is well-formed; the second entry's value runs past the data region.
        let mut data: Vec<u8> = vec![0, 1, 1, b'a', b'v', 0, 1, 200, b'b'];
        data.extend_from_slice(&0u32.to_le_bytes());
        data.extend_from_slice(&1u32.to_le_bytes());
        let block = Block::new(test_cmp(), BlockContents::new(data)).unwrap();
        let mut it = block.iter();

        assert!(it.advance());
        assert_eq!(it.current().unwrap().0, b"a");
        assert!(it.status().is_ok());
        assert!(!it.advance());
        assert_bad_entry(&it);

        it.reset();
        assert!(!it.advance());
        it.seek(b"a");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
        assert_bad_entry(&it);
    }

    #[test]
    fn test_block_seek_corrupt_restart_entry() {
        // Restart 1 points at an entry whose key length runs past the data region; a seek's binary
        // search over the restart points lands on it.
        let mut data: Vec<u8> = vec![0, 1, 1, b'a', b'v', 0, 100, 1, b'b', b'v'];
        data.extend_from_slice(&0u32.to_le_bytes());
        data.extend_from_slice(&5u32.to_le_bytes());
        data.extend_from_slice(&2u32.to_le_bytes());
        let block = Block::new(test_cmp(), BlockContents::new(data)).unwrap();
        let mut it = block.iter();

        it.seek(b"b");
        assert!(!it.valid());
        assert_bad_entry(&it);
    }

    #[test]
    fn test_block_intact_status_ok() {
        let o = options::for_test();
        let mut builder = BlockBuilder::new(o.clone());
        for (k, v) in get_data() {
            builder.add(k, v);
        }
        let block = Block::new(o.cmp.clone(), builder.finish().unwrap()).unwrap();
        let mut it = block.iter();
        while it.advance() {}
        it.seek(b"zzz");
        it.seek_to_last();
        while it.prev() {}
        assert!(it.status().is_ok());

        // An empty block is well-formed.
        let empty = Block::new(o.cmp.clone(), BlockBuilder::new(o).finish().unwrap()).unwrap();
        let mut it = empty.iter();
        assert!(!it.advance());
        it.seek_to_last();
        assert!(!it.valid());
        it.seek(b"a");
        assert!(!it.valid());
        assert!(it.status().is_ok());
    }

    /// Build a single-entry block by hand from raw header bytes. `entry_header` is the
    /// [shared, `non_shared`, valsize] varint header, optionally followed by key/value bytes in
    /// `body`. A single restart points at offset 0, so the block passes restart-count validation
    /// (it is structurally valid) even though the entry itself may be corrupt.
    fn make_block_with_raw_entry(entry_header: &[u8], body: &[u8]) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(entry_header);
        buf.extend_from_slice(body);
        // Restart array: one restart pointing at the (only) entry at offset 0.
        buf.extend_from_slice(&0u32.to_le_bytes());
        // Number of restarts.
        buf.extend_from_slice(&1u32.to_le_bytes());
        buf
    }

    #[test]
    fn test_block_corrupt_entry_non_shared_past_buffer() {
        // The entry passes restart validation but claims a non_shared key length that runs far past
        // the data region. Iterating must not panic and must terminate.
        // Header: shared=0, non_shared=200, valsize=0; no actual key/value bytes follow.
        let blockc = make_block_with_raw_entry(&[0, 200, 0], &[]);
        let block = Block::new(test_cmp(), BlockContents::new(blockc)).unwrap();

        let mut it = block.iter();
        assert_eq!(it.next(), None);
        assert!(!it.valid());

        // seek and seek_to_last must also be safe.
        it.seek(b"anything");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
        assert!(!it.prev());
        assert_bad_entry(&it);
    }

    #[test]
    fn test_block_corrupt_entry_valsize_past_buffer() {
        // shared=0, non_shared=1, valsize=200, with one key byte but no value bytes. The value
        // length overruns the data region.
        let blockc = make_block_with_raw_entry(&[0, 1, 200], b"k");
        let block = Block::new(test_cmp(), BlockContents::new(blockc)).unwrap();

        let mut it = block.iter();
        assert_eq!(it.next(), None);
        assert!(!it.valid());

        it.seek(b"k");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
        assert_bad_entry(&it);
    }

    #[test]
    fn test_block_corrupt_entry_shared_exceeds_key() {
        // The very first entry must have shared=0 (no previous key). shared=5 here exceeds the
        // (empty) current key, which is corrupt.
        let blockc = make_block_with_raw_entry(&[5, 1, 0], b"k");
        let block = Block::new(test_cmp(), BlockContents::new(blockc)).unwrap();

        let mut it = block.iter();
        assert_eq!(it.next(), None);
        assert!(!it.valid());

        it.seek(b"k");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
        assert_bad_entry(&it);
    }

    #[test]
    fn test_block_corrupt_entry_truncated_varint() {
        // A varint with the continuation bit set but no following byte before the restart array is
        // truncated. 0x80 means "more bytes follow", but the data region ends right after it.
        let blockc = make_block_with_raw_entry(&[0x80], &[]);
        let block = Block::new(test_cmp(), BlockContents::new(blockc)).unwrap();

        let mut it = block.iter();
        assert_eq!(it.next(), None);
        assert!(!it.valid());

        it.seek(b"anything");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
        assert!(!it.prev());
        assert_bad_entry(&it);
    }

    #[test]
    fn test_block_build_iterate() {
        let data = get_data();
        let mut builder = BlockBuilder::new(options::for_test());

        for &(k, v) in &data {
            builder.add(k, v);
        }

        let block_contents = builder.finish().unwrap();
        let mut block = Block::new(test_cmp(), block_contents).unwrap().iter();
        let mut i = 0;

        assert!(!block.valid());

        for (k, v) in LdbIteratorIter::wrap(&mut block) {
            assert_eq!(&k[..], data[i].0);
            assert_eq!(v, data[i].1);
            i += 1;
        }
        assert_eq!(i, data.len());
    }

    #[test]
    fn test_block_empty_key_is_valid_entry() {
        let o = options::for_test();
        let mut builder = BlockBuilder::new(o.clone());
        builder.add(b"", b"v0");
        builder.add(b"a", b"v1");
        let block = Block::new(o.cmp, builder.finish().unwrap()).unwrap();
        let mut it = block.iter();

        assert_eq!(it.next(), Some((b"".to_vec(), b"v0".to_vec())));
        assert_eq!(it.next(), Some((b"a".to_vec(), b"v1".to_vec())));
        assert_eq!(it.next(), None);

        it.seek(b"");
        assert_eq!(it.current(), Some((b"".to_vec(), b"v0".to_vec())));
        it.seek_to_last();
        assert!(it.prev());
        assert_eq!(it.current(), Some((b"".to_vec(), b"v0".to_vec())));
    }

    #[test]
    fn test_block_iterate_reverse() {
        let mut o = options::for_test();
        o.block_restart_interval = 3;
        let data = get_data();
        let mut builder = BlockBuilder::new(o.clone());

        for &(k, v) in &data {
            builder.add(k, v);
        }

        let block_contents = builder.finish().unwrap();
        let mut block = Block::new(o.cmp.clone(), block_contents).unwrap().iter();

        assert!(!block.valid());
        assert_eq!(block.next(), Some((b"key1".to_vec(), b"value1".to_vec())));
        assert!(block.valid());
        block.next();
        assert!(block.valid());
        block.prev();
        assert!(block.valid());
        assert_eq!(
            block.current(),
            Some((b"key1".to_vec(), b"value1".to_vec()))
        );
        block.prev();
        assert!(!block.valid());

        block.seek_to_last();
        assert!(block.prev());
        assert_eq!(
            block.current(),
            Some((b"prefix_key2".to_vec(), b"value".to_vec()))
        );
    }

    #[test]
    fn test_block_prev_after_reset_or_exhaustion() {
        let o = options::for_test();
        let mut builder = BlockBuilder::new(o.clone());
        builder.add(b"a", b"1");
        builder.add(b"b", b"2");
        builder.add(b"c", b"3");
        let block = Block::new(o.cmp, builder.finish().unwrap()).unwrap();
        let mut it = block.iter();

        while it.advance() {}
        assert!(!it.prev());
        assert!(!it.valid());

        it.seek(b"c");
        it.reset();
        assert!(!it.prev());
        assert!(!it.valid());
    }

    #[test]
    fn test_block_seek() {
        let mut o = options::for_test();
        o.block_restart_interval = 3;

        let data = get_data();
        let mut builder = BlockBuilder::new(o.clone());

        for &(k, v) in &data {
            builder.add(k, v);
        }

        let block_contents = builder.finish().unwrap();

        let mut block = Block::new(o.cmp.clone(), block_contents).unwrap().iter();

        block.seek(b"prefix_key2");
        assert!(block.valid());
        assert_eq!(
            block.current(),
            Some((b"prefix_key2".to_vec(), b"value".to_vec()))
        );

        block.seek(b"prefix_key0");
        assert!(block.valid());
        assert_eq!(
            block.current(),
            Some((b"prefix_key1".to_vec(), b"value".to_vec()))
        );

        block.seek(b"key1");
        assert!(block.valid());
        assert_eq!(
            block.current(),
            Some((b"key1".to_vec(), b"value1".to_vec()))
        );

        block.seek(b"prefix_key3");
        assert!(block.valid());
        assert_eq!(
            block.current(),
            Some((b"prefix_key3".to_vec(), b"value".to_vec()))
        );

        block.seek(b"prefix_key8");
        assert!(!block.valid());
        assert_eq!(block.current(), None);
    }

    #[test]
    fn test_block_seek_to_last() {
        let mut o = options::for_test();

        // Test with different number of restarts
        for block_restart_interval in [2, 6, 10] {
            o.block_restart_interval = block_restart_interval;

            let data = get_data();
            let mut builder = BlockBuilder::new(o.clone());

            for &(k, v) in &data {
                builder.add(k, v);
            }

            let block_contents = builder.finish().unwrap();

            let mut block = Block::new(o.cmp.clone(), block_contents).unwrap().iter();

            block.seek_to_last();
            assert!(block.valid());
            assert_eq!(
                block.current(),
                Some((b"prefix_key3".to_vec(), b"value".to_vec()))
            );
        }
    }

    // Builds a Block from random key/value data and checks forward scan, backward scan, and 200
    // randomized Next/SeekToFirst/Seek/Prev/SeekToLast-equivalent operations against a
    // `BTreeMap` model, across several restart intervals and dataset sizes.
    #[test]
    fn test_cpp_port_block_randomized_model() {
        use crate::rand::rngs::StdRng;
        use crate::rand::{Rng, SeedableRng};
        use crate::util::test_util::test_iterator_matches_model;
        use std::collections::BTreeMap;

        let mut rnd = StdRng::seed_from_u64(0x5eed_1234);

        for &restart_interval in &[1usize, 2, 16] {
            for &num_entries in &[0usize, 1, 3, 10, 50, 200] {
                let mut opt = options::for_test();
                opt.block_restart_interval = restart_interval;

                let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
                for _ in 0..num_entries {
                    let klen = 1 + (rnd.next_u32() % 8) as usize;
                    let vlen = (rnd.next_u32() % 12) as usize;
                    let key: Vec<u8> = (0..klen)
                        .map(|_| b'a' + (rnd.next_u32() % 4) as u8)
                        .collect();
                    let val: Vec<u8> = (0..vlen).map(|_| rnd.next_u32().to_le_bytes()[0]).collect();
                    model.insert(key, val);
                }

                let mut builder = BlockBuilder::new(opt.clone());
                for (k, v) in &model {
                    builder.add(k, v);
                }
                let block_contents = builder.finish().unwrap();
                let block = Block::new(opt.cmp, block_contents).unwrap();

                test_iterator_matches_model(&model, || block.iter(), &mut rnd);
            }
        }
    }
}

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::options;
    use crate::table::block_builder::BlockBuilder;
    use crate::util::iterator::LdbIterator;
    use proptest::prelude::*;

    /// Upper bound on iterations to detect infinite loops.
    const MAX_ITER: usize = 100_000;

    /// Builds a valid block, then replaces every restart point after the first according to
    /// `restart_muts` and XORs up to three bytes of the data region according to `flips`.
    fn build_corrupted_block(
        kvs: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
        restart_interval: usize,
        restart_muts: &[(u8, u32)],
        flips: &[(prop::sample::Index, u8)],
    ) -> Block {
        let mut opt = options::for_test();
        opt.block_restart_interval = restart_interval;
        let mut builder = BlockBuilder::new(opt.clone());
        for (k, v) in kvs {
            builder.add(k, v);
        }
        let mut data = builder.finish().unwrap().to_vec();

        let len = data.len();
        let num_restarts = u32::decode_fixed(&data[len - 4..]).unwrap() as usize;
        let restarts_off = len - 4 - 4 * num_restarts;
        let (len32, restarts_off32) = (
            u32::try_from(len).unwrap(),
            u32::try_from(restarts_off).unwrap(),
        );
        for (i, &(kind, r)) in (1..num_restarts).zip(restart_muts) {
            let restart = match kind {
                0 => 0,
                1 => r % (restarts_off32 + 1),
                2 => restarts_off32,
                3 => u32::MAX,
                4 => len32 + r % 16,
                5 => r,
                _ => continue,
            };
            let at = restarts_off + 4 * i;
            data[at..at + 4].copy_from_slice(&restart.to_le_bytes());
        }
        if restarts_off > 0 {
            for (ix, mask) in flips {
                data[ix.index(restarts_off)] ^= mask;
            }
        }
        Block::new(opt.cmp, BlockContents::new(data)).unwrap()
    }

    fn assert_iter_consistent(it: &BlockIter) {
        if let Some(val_offset) = it.val_offset {
            assert!(val_offset <= it.offset && it.offset <= it.restarts_off);
            assert!(it.current().is_some());
        }
        assert!(it.num_restarts == 0 || it.current_restart_ix < it.num_restarts);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes interpreted as a block must never panic, underflow, OOB, or
        /// infinite-loop when iterated, seeked, or walked backwards.
        #[test]
        fn block_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..1024),
            seek_key in proptest::collection::vec(any::<u8>(), 0..64),
        ) {
            // A corrupt restart array is rejected up front; there is nothing to iterate.
            let Ok(block) = Block::new(options::for_test().cmp, BlockContents::new(data)) else {
                return Ok(());
            };
            let mut it = block.iter();

            // Forward iteration with bounded count.
            let mut count = 0;
            while it.next().is_some() {
                count += 1;
                assert!(count <= MAX_ITER, "forward iteration did not terminate");
            }

            // seek to arbitrary key.
            it.seek(&seek_key);
            count = 0;
            while it.next().is_some() {
                count += 1;
                assert!(count <= MAX_ITER, "post-seek iteration did not terminate");
            }

            // seek_to_last + prev traversal.
            it.seek_to_last();
            count = 0;
            while it.prev() {
                count += 1;
                assert!(count <= MAX_ITER, "prev traversal did not terminate");
            }
        }

        /// A structurally valid block with corrupted restart points and data bytes must keep the
        /// iterator's position consistent under any sequence of operations, and never panic.
        #[test]
        fn block_corrupt_restarts_and_data_consistent(
            kvs in proptest::collection::btree_map(
                proptest::collection::vec(b'a'..=b'd', 1..6),
                proptest::collection::vec(any::<u8>(), 0..6),
                0..24,
            ),
            restart_interval in 1usize..=3,
            restart_muts in proptest::collection::vec((0u8..7, any::<u32>()), 0..24),
            flips in proptest::collection::vec((any::<prop::sample::Index>(), 1u8..=255), 0..=3),
            ops in proptest::collection::vec(
                (0u8..5, proptest::collection::vec(b'a'..=b'd', 0..6)),
                0..60,
            ),
        ) {
            let block = build_corrupted_block(&kvs, restart_interval, &restart_muts, &flips);
            let mut it = block.iter();
            for (op, key) in ops {
                match op {
                    0 => {
                        it.advance();
                    }
                    1 => {
                        if it.prev() {
                            assert!(it.valid());
                        }
                    }
                    2 => it.seek(&key),
                    3 => it.seek_to_last(),
                    _ => it.reset(),
                }
                assert_iter_consistent(&it);
            }
        }

        /// Roundtrip: build a valid block from arbitrary sorted, deduplicated KV pairs,
        /// then read back and verify equality.
        #[test]
        fn block_roundtrip(
            kvs in proptest::collection::vec(
                (proptest::collection::vec(any::<u8>(), 1..64),
                 proptest::collection::vec(any::<u8>(), 0..64)),
                0..50
            ),
        ) {
            // Sort and deduplicate keys (BlockBuilder requires strictly increasing keys).
            let mut sorted: Vec<(Vec<u8>, Vec<u8>)> = kvs;
            sorted.sort_by(|a, b| a.0.cmp(&b.0));
            sorted.dedup_by(|a, b| a.0 == b.0);

            let opt = options::for_test();
            let mut builder = BlockBuilder::new(opt.clone());
            for (k, v) in &sorted {
                builder.add(k, v);
            }
            let contents = builder.finish().unwrap();
            let block = Block::new(opt.cmp, contents).unwrap();
            let mut it = block.iter();

            let mut recovered = Vec::new();
            while let Some((k, v)) = it.next() {
                recovered.push((k, v));
            }
            assert!(it.status().is_ok());
            assert_eq!(recovered.len(), sorted.len());
            for (i, (k, v)) in recovered.into_iter().enumerate() {
                assert_eq!(k, sorted[i].0);
                assert_eq!(v, sorted[i].1);
            }
        }
    }
}
