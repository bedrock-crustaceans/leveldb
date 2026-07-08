use std::cmp::Ordering;

use crate::options::Options;
use crate::util::cmp::Cmp;
use crate::util::types::LdbIterator;

use integer_encoding::FixedInt;

use std::sync::Arc;

pub type BlockContents = Arc<Vec<u8>>;

/// Decode a LEB128 varint into a usize from the front of `buf`, returning (value, bytes_consumed).
/// Returns None if the varint is truncated (continuation bit set with no following byte) within
/// `buf`. This is an inlined fast path replacing the generic `integer_encoding` decoder, which the
/// profile showed at ~10% of read-path instructions; the common single-byte case is branch-light.
#[inline(always)]
fn decode_varint_usize(buf: &[u8]) -> Option<(usize, usize)> {
    let mut result: u64 = 0;
    let mut shift = 0;
    let mut i = 0;
    while i < buf.len() {
        let b = buf[i];
        result |= ((b & 0x7f) as u64) << shift;
        i += 1;
        if b & 0x80 == 0 {
            return Some((result as usize, i));
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    None
}

/// A Block is an immutable ordered set of key/value entries.
///
/// The structure internally looks like follows:
///
/// A block is a list of ENTRIES followed by a list of RESTARTS, terminated by a fixed u32
/// N_RESTARTS.
///
/// An ENTRY consists of three varints, SHARED, NON_SHARED, VALSIZE, a KEY and a VALUE.
///
/// SHARED denotes how many bytes the entry's key shares with the previous one.
///
/// NON_SHARED is the size of the key minus SHARED.
///
/// VALSIZE is the size of the value.
///
/// KEY and VALUE are byte strings; the length of KEY is NON_SHARED.
///
/// A RESTART is a fixed u32 pointing to the beginning of an ENTRY.
///
/// N_RESTARTS contains the number of restarts.
#[derive(Clone)]
pub struct Block {
    block: BlockContents,
    opt: Options,
}

impl Block {
    /// Return an iterator over this block.
    /// Note that the iterator isn't bound to the block's lifetime; the iterator uses the same
    /// refcounted block contents as this block, meaning that if the iterator isn't released,
    /// the memory occupied by the block isn't, either)
    /// Return an iterator over this block.
    ///
    /// If the block contents are corrupt (too short to contain the restart count, or a restart
    /// count that doesn't fit within the block), this returns an empty iterator that yields no
    /// entries -- mirroring the C++ implementation's "size_ = 0" error marker (see
    /// `table/block.cc`). This guarantees that reading a corrupt block can never panic.
    pub fn iter(&self) -> BlockIter {
        // A valid block has at least a 4-byte restart count at the end. If the restart count
        // doesn't fit, or claims more restarts than the block can hold, treat the block as
        // empty/invalid so the iterator yields nothing rather than underflowing.
        let (restart_offset, num_restarts) = self.valid_restarts().unwrap_or((0, 0));

        BlockIter {
            block: self.block.clone(),
            cmp: self.opt.cmp.clone(),

            offset: 0,
            restarts_off: restart_offset,
            num_restarts,
            current_entry_offset: 0,
            current_restart_ix: 0,

            key: Vec::new(),
            val_offset: 0,
        }
    }

    /// Returns the (offset of the restarts array, number of restarts) within the block, or None if
    /// the block is too short or its restart count is impossible (i.e. the block is corrupt).
    fn valid_restarts(&self) -> Option<(usize, usize)> {
        let len = self.block.len();
        if len < 4 {
            return None;
        }
        let restarts = u32::decode_fixed(&self.block[len - 4..]) as usize;
        // The restart array is `restarts` u32s, plus the trailing u32 restart count.
        let max_restarts = (len - 4) / 4;
        if restarts > max_restarts {
            return None;
        }
        Some((len - 4 - 4 * restarts, restarts))
    }

    pub fn contents(&self) -> BlockContents {
        self.block.clone()
    }

    /// Returns the size of the block's contents in bytes. Used as the cache charge for this block,
    /// matching C++ `block->size()` (see `table/table.cc`).
    pub fn len(&self) -> usize {
        self.block.len()
    }

    pub fn is_empty(&self) -> bool {
        self.block.is_empty()
    }

    pub fn new(opt: Options, contents: BlockContents) -> Block {
        Block {
            block: contents,
            opt,
        }
    }
}

/// BlockIter is an iterator over the entries in a block. It doesn't depend on the Block's
/// lifetime, as it uses a refcounted block underneath.
pub struct BlockIter {
    /// The underlying block contents.
    /// TODO: Maybe (probably...) this needs an Arc.
    block: BlockContents,
    /// Key comparator (the only piece of `Options` the iterator needs). Holding just the `Arc<dyn
    /// Cmp>` instead of a full cloned `Options` avoids copying the whole options struct (and its
    /// several Arc refcount bumps + drop) on every `Block::iter()` -- and there are two such
    /// iterators built per point lookup (index block + data block).
    cmp: Arc<dyn Cmp + Send + Sync>,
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
    /// Offset of the current value within the block.
    val_offset: usize,
}

impl BlockIter {
    /// Return the number of restarts in this block. This is validated against the block length
    /// when the iterator is constructed and is 0 for a corrupt/invalid block, so callers that index
    /// the restart array via `get_restart_point()` never read out of bounds.
    fn number_restarts(&self) -> usize {
        self.num_restarts
    }

    /// Seek to restart point `ix`. After the seek, current() will return the entry at that restart
    /// point.
    fn seek_to_restart_point(&mut self, ix: usize) -> Option<()> {
        let off = self.get_restart_point(ix);

        self.offset = off;
        self.current_entry_offset = off;
        self.current_restart_ix = ix;
        // advances self.offset to point to the next entry
        let (shared, non_shared, _, head_len) = self.parse_entry_and_advance()?;

        // A well-formed restart point begins a fresh key (shared == 0). A corrupt block could
        // violate this; treat it as the end of valid data rather than asserting.
        if shared != 0 {
            self.reset();
            return None;
        }
        self.assemble_key(off + head_len, shared, non_shared);
        if !self.valid() {
            // A corrupt restart entry can assemble an empty key / zero value range; bail out
            // safely instead of asserting.
            self.reset();
            return None;
        }
        Some(())
    }

    /// Return the offset that restart `ix` points to.
    fn get_restart_point(&self, ix: usize) -> usize {
        let restart = self.restarts_off + 4 * ix;
        u32::decode_fixed(&self.block[restart..restart + 4]) as usize
    }

    /// The layout of an entry is
    /// [SHARED varint, NON_SHARED varint, VALSIZE varint, KEY (NON_SHARED bytes),
    ///  VALUE (VALSIZE bytes)].
    ///
    /// Returns SHARED, NON_SHARED, VALSIZE and [length of length spec] from the current position,
    /// where 'length spec' is the length of the three values in the entry header, as described
    /// above.
    /// Advances self.offset to the beginning of the next entry.
    ///
    /// Entries only live in the data region `[0, restarts_off)`. All varint decodes and the
    /// resulting key/value byte ranges are bounded against `restarts_off` so a block that passes
    /// restart validation but carries corrupt entry data (e.g. an absurd or truncated length) can
    /// never slice out of bounds. On corruption this returns None; callers (advance/seek/prev/
    /// seek_to_last) treat None as end-of-iteration, mirroring the existing degraded-block path.
    fn parse_entry_and_advance(&mut self) -> Option<(usize, usize, usize, usize)> {
        // The entry header and its key/value must all reside before the restart array. Decoding
        // varints only within this region keeps a corrupt length from reading into (or past) the
        // restart array.
        let limit = self.restarts_off;
        if self.offset >= limit {
            return None;
        }

        let mut i = 0;
        let (shared, sharedlen) = decode_varint_usize(&self.block[self.offset..limit])?;
        i += sharedlen;

        let (non_shared, non_sharedlen) = decode_varint_usize(&self.block[self.offset + i..limit])?;
        i += non_sharedlen;

        let (valsize, valsizelen) = decode_varint_usize(&self.block[self.offset + i..limit])?;
        i += valsizelen;

        // `shared` references bytes from the previously assembled key; it cannot exceed it.
        if shared > self.key.len() {
            return None;
        }

        // The key (non_shared bytes) and value (valsize bytes) follow the header and must both fit
        // within the data region. Use checked arithmetic so a huge length can't wrap around.
        let val_offset = (self.offset + i).checked_add(non_shared)?;
        let next_offset = val_offset.checked_add(valsize)?;
        if next_offset > limit {
            return None;
        }

        self.val_offset = val_offset;
        self.offset = next_offset;

        Some((shared, non_shared, valsize, i))
    }

    /// Assemble the current key from shared and non-shared parts (an entry usually contains only
    /// the part of the key that is different from the previous key).
    ///
    /// `off` is the offset of the key string within the whole block
    /// (self.current_entry_offset + entry header length); `shared` and
    /// `non_shared` are the lengths of the shared respectively non-shared parts of the key.
    /// Only self.key is mutated.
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
        if self.offset >= self.restarts_off {
            self.reset();
            return false;
        } else {
            self.current_entry_offset = self.offset;
        }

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
            // truncated, or `shared` exceeds the current key). The BlockIter carries no Status, so
            // the pragmatic safe behavior -- matching the existing degraded-block path -- is to
            // terminate iteration: reset to an invalid state rather than panic or read OOB.
            self.reset();
            false
        }
    }

    fn reset(&mut self) {
        self.offset = 0;
        self.val_offset = 0;
        self.current_restart_ix = 0;
        self.key.clear();
    }

    fn prev(&mut self) -> bool {
        // as in the original implementation -- seek to last restart point, then look for key
        let orig_offset = self.current_entry_offset;

        // At the beginning, can't go further back
        if orig_offset == 0 {
            self.reset();
            return false;
        }

        while self.get_restart_point(self.current_restart_ix) >= orig_offset {
            // todo: double check this
            if self.current_restart_ix == 0 {
                self.offset = self.restarts_off;
                self.current_restart_ix = self.number_restarts();
                break;
            }
            self.current_restart_ix -= 1;
        }

        self.offset = self.get_restart_point(self.current_restart_ix);
        assert!(self.offset < orig_offset);

        let mut result;

        // Stop if the next entry would be the original one (self.offset always points to the start
        // of the next entry).
        //
        // advance() returns false and resets offset to 0 on a corrupt entry; break in that case so
        // a corrupt entry between this restart point and orig_offset can't spin the loop forever.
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

        // No restarts means an empty or corrupt/invalid block; there's nothing to seek to and the
        // restart array can't be indexed safely.
        if self.number_restarts() == 0 {
            return;
        }

        let mut left = 0;
        let mut right = self.number_restarts() - 1;

        // Do a binary search over the restart points.
        while left < right {
            let middle = (left + right).div_ceil(2);
            self.seek_to_restart_point(middle);

            let c = self.cmp.cmp(&self.key, to);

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
        !self.key.is_empty() && self.val_offset > 0 && self.val_offset <= self.restarts_off
    }

    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        if self.valid() {
            Some((
                self.key.clone(),
                self.block[self.val_offset..self.offset].to_vec(),
            ))
        } else {
            None
        }
    }

    // Mirrors C++ Block::Iter::SeekToLast (table/block.cc): seek to the last restart point, then
    // linearly advance to the final entry of the block.
    fn seek_to_last(&mut self) {
        if self.number_restarts() == 0 {
            // No restarts means an empty or corrupt/invalid block; there is nothing to seek to and
            // the restart array can't be indexed safely.
            self.reset();
            return;
        }

        let num_restarts = self.number_restarts();
        if self.seek_to_restart_point(num_restarts - 1).is_none() {
            self.reset();
            return;
        }

        // Stop at last entry, before the iterator becomes invalid.
        //
        // We're checking the position before calling advance; if a restart point points to the
        // last entry, calling advance() will directly reset the iterator.
        //
        // advance() returns false (and resets, setting offset to 0) both at the normal end and when
        // it hits a corrupt entry; return in that case so a corrupt mid-block entry can't spin this
        // loop forever (and leaves the iterator invalid, as for an empty source).
        while self.offset < self.restarts_off {
            if !self.advance() {
                return;
            }
        }
        debug_assert!(self.valid());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::block_builder::BlockBuilder;
    use crate::options;
    use crate::util::test_util::{test_iterator_properties, LdbIteratorIter};
    use crate::util::types::{current_key_val, LdbIterator};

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
        for &(k, v) in data.iter() {
            builder.add(k, v);
        }
        let block_contents = builder.finish();

        let block = Block::new(o.clone(), block_contents).iter();
        test_iterator_properties(block);
    }

    #[test]
    fn test_block_empty() {
        let mut o = options::for_test();
        o.block_restart_interval = 16;
        let builder = BlockBuilder::new(o);

        let blockc = builder.finish();
        assert_eq!(blockc.len(), 8);
        assert_eq!(*blockc, vec![0, 0, 0, 0, 1, 0, 0, 0]);

        let block = Block::new(options::for_test(), blockc);

        LdbIteratorIter::wrap(&mut block.iter()).for_each(|_| {
            panic!("expected 0 iterations");
        });
    }

    // C++: Harness.ZeroRestartPointsInBlock
    // A hand-crafted block with a restart *count* of zero (this crate's own `BlockBuilder` never
    // emits such a block -- it always writes at least one restart point -- but other
    // implementations, per the C++ comment, have been observed to). Must not panic; degrades to
    // an always-invalid, empty iterator.
    #[test]
    fn test_cpp_port_block_zero_restart_points() {
        let data: Vec<u8> = vec![0, 0, 0, 0]; // a single u32 restart count of 0
        let block = Block::new(options::for_test(), Arc::new(data));
        let mut it = block.iter();

        it.seek_to_first();
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
        it.seek(b"foo");
        assert!(!it.valid());
    }

    #[test]
    fn test_block_corrupt_too_short() {
        // A block buffer shorter than the 4-byte restart count must not panic; it yields an empty
        // iterator.
        for bad in [vec![], vec![0u8], vec![0u8, 1], vec![0u8, 1, 2]] {
            let block = Block::new(options::for_test(), Arc::new(bad));
            let mut it = block.iter();
            assert!(!it.valid());
            assert_eq!(it.next(), None);
            assert_eq!(it.next(), None);
            it.seek(b"anything");
            assert!(!it.valid());
            it.seek_to_last();
            assert!(!it.valid());
            assert!(!it.prev());
        }
    }

    #[test]
    fn test_block_corrupt_absurd_restart_count() {
        // A block whose trailing restart count is far larger than the block can hold must not
        // underflow/panic; it yields an empty iterator.
        let bad: Vec<u8> = vec![0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff];
        let block = Block::new(options::for_test(), Arc::new(bad));
        let mut it = block.iter();
        assert!(!it.valid());
        assert_eq!(it.next(), None);
        it.seek(b"key");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
    }

    /// Build a single-entry block by hand from raw header bytes. `entry_header` is the
    /// [shared, non_shared, valsize] varint header, optionally followed by key/value bytes in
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
        let block = Block::new(options::for_test(), Arc::new(blockc));

        let mut it = block.iter();
        assert_eq!(it.next(), None);
        assert!(!it.valid());

        // seek and seek_to_last must also be safe.
        it.seek(b"anything");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
        assert!(!it.prev());
    }

    #[test]
    fn test_block_corrupt_entry_valsize_past_buffer() {
        // shared=0, non_shared=1, valsize=200, with one key byte but no value bytes. The value
        // length overruns the data region.
        let blockc = make_block_with_raw_entry(&[0, 1, 200], b"k");
        let block = Block::new(options::for_test(), Arc::new(blockc));

        let mut it = block.iter();
        assert_eq!(it.next(), None);
        assert!(!it.valid());

        it.seek(b"k");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
    }

    #[test]
    fn test_block_corrupt_entry_shared_exceeds_key() {
        // The very first entry must have shared=0 (no previous key). shared=5 here exceeds the
        // (empty) current key, which is corrupt.
        let blockc = make_block_with_raw_entry(&[5, 1, 0], b"k");
        let block = Block::new(options::for_test(), Arc::new(blockc));

        let mut it = block.iter();
        assert_eq!(it.next(), None);
        assert!(!it.valid());

        it.seek(b"k");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
    }

    #[test]
    fn test_block_corrupt_entry_truncated_varint() {
        // A varint with the continuation bit set but no following byte before the restart array is
        // truncated. 0x80 means "more bytes follow", but the data region ends right after it.
        let blockc = make_block_with_raw_entry(&[0x80], &[]);
        let block = Block::new(options::for_test(), Arc::new(blockc));

        let mut it = block.iter();
        assert_eq!(it.next(), None);
        assert!(!it.valid());

        it.seek(b"anything");
        assert!(!it.valid());
        it.seek_to_last();
        assert!(!it.valid());
        assert!(!it.prev());
    }

    #[test]
    fn test_block_build_iterate() {
        let data = get_data();
        let mut builder = BlockBuilder::new(options::for_test());

        for &(k, v) in data.iter() {
            builder.add(k, v);
        }

        let block_contents = builder.finish();
        let mut block = Block::new(options::for_test(), block_contents).iter();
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
    fn test_block_iterate_reverse() {
        let mut o = options::for_test();
        o.block_restart_interval = 3;
        let data = get_data();
        let mut builder = BlockBuilder::new(o.clone());

        for &(k, v) in data.iter() {
            builder.add(k, v);
        }

        let block_contents = builder.finish();
        let mut block = Block::new(o.clone(), block_contents).iter();

        assert!(!block.valid());
        assert_eq!(block.next(), Some((b"key1".to_vec(), b"value1".to_vec())));
        assert!(block.valid());
        block.next();
        assert!(block.valid());
        block.prev();
        assert!(block.valid());
        assert_eq!(
            current_key_val(&block),
            Some((b"key1".to_vec(), b"value1".to_vec()))
        );
        block.prev();
        assert!(!block.valid());

        // Verify that prev() from the last entry goes to the prev-to-last entry
        // (essentially, that next() returning None doesn't advance anything)
        while block.next().is_some() {}

        block.prev();
        assert!(block.valid());
        assert_eq!(
            current_key_val(&block),
            Some((b"prefix_key2".to_vec(), b"value".to_vec()))
        );
    }

    #[test]
    fn test_block_seek() {
        let mut o = options::for_test();
        o.block_restart_interval = 3;

        let data = get_data();
        let mut builder = BlockBuilder::new(o.clone());

        for &(k, v) in data.iter() {
            builder.add(k, v);
        }

        let block_contents = builder.finish();

        let mut block = Block::new(o.clone(), block_contents).iter();

        block.seek(b"prefix_key2");
        assert!(block.valid());
        assert_eq!(
            current_key_val(&block),
            Some((b"prefix_key2".to_vec(), b"value".to_vec()))
        );

        block.seek(b"prefix_key0");
        assert!(block.valid());
        assert_eq!(
            current_key_val(&block),
            Some((b"prefix_key1".to_vec(), b"value".to_vec()))
        );

        block.seek(b"key1");
        assert!(block.valid());
        assert_eq!(
            current_key_val(&block),
            Some((b"key1".to_vec(), b"value1".to_vec()))
        );

        block.seek(b"prefix_key3");
        assert!(block.valid());
        assert_eq!(
            current_key_val(&block),
            Some((b"prefix_key3".to_vec(), b"value".to_vec()))
        );

        block.seek(b"prefix_key8");
        assert!(!block.valid());
        assert_eq!(current_key_val(&block), None);
    }

    #[test]
    fn test_block_seek_to_last() {
        let mut o = options::for_test();

        // Test with different number of restarts
        for block_restart_interval in [2, 6, 10] {
            o.block_restart_interval = block_restart_interval;

            let data = get_data();
            let mut builder = BlockBuilder::new(o.clone());

            for &(k, v) in data.iter() {
                builder.add(k, v);
            }

            let block_contents = builder.finish();

            let mut block = Block::new(o.clone(), block_contents).iter();

            block.seek_to_last();
            assert!(block.valid());
            assert_eq!(
                current_key_val(&block),
                Some((b"prefix_key3".to_vec(), b"value".to_vec()))
            );
        }
    }

    // C++: table_test.cc `Harness` with `BlockConstructor` (TABLE_TEST=BLOCK_TEST in the
    // `kTestArgList`): builds a Block from random key/value data and checks forward scan,
    // backward scan, and 200 randomized Next/SeekToFirst/Seek/Prev/SeekToLast-equivalent
    // operations against a `BTreeMap` model, across several restart intervals and dataset
    // sizes (mirroring `TestArgs` and the `Randomized` test's growing `num_entries`).
    #[test]
    fn test_cpp_port_block_randomized_model() {
        use crate::rand::rngs::StdRng;
        use crate::rand::{RngCore, SeedableRng};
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
                    let val: Vec<u8> = (0..vlen).map(|_| (rnd.next_u32() % 256) as u8).collect();
                    model.insert(key, val);
                }

                let mut builder = BlockBuilder::new(opt.clone());
                for (k, v) in model.iter() {
                    builder.add(k, v);
                }
                let block_contents = builder.finish();
                let block = Block::new(opt, block_contents);

                test_iterator_matches_model(&model, || block.iter(), &mut rnd);
            }
        }
    }
}

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::table::block_builder::BlockBuilder;
    use crate::options;
    use crate::util::types::LdbIterator;
    use proptest::prelude::*;

    /// Upper bound on iterations to detect infinite loops.
    const MAX_ITER: usize = 100_000;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes interpreted as a block must never panic, underflow, OOB, or
        /// infinite-loop when iterated, seeked, or walked backwards.
        #[test]
        fn block_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..1024),
            seek_key in proptest::collection::vec(any::<u8>(), 0..64),
        ) {
            let block = Block::new(options::for_test(), Arc::new(data));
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
            for (k, v) in sorted.iter() {
                builder.add(k, v);
            }
            let contents = builder.finish();
            let block = Block::new(opt, contents);
            let mut it = block.iter();

            let mut recovered = Vec::new();
            while let Some((k, v)) = it.next() {
                recovered.push((k, v));
            }
            assert_eq!(recovered.len(), sorted.len());
            for (i, (k, v)) in recovered.into_iter().enumerate() {
                assert_eq!(k, sorted[i].0);
                assert_eq!(v, sorted[i].1);
            }
        }
    }
}
