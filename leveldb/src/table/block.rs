use std::cmp::Ordering;

use crate::util::cmp::Comparator;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::iterator::LdbIterator;

use integer_encoding::FixedInt;

use bytes::Bytes;

/// The bytes of a decoded block, shared by cheap clones. A block may borrow a range of a larger
/// buffer, such as a compaction's read window, in which case it keeps the whole buffer alive.
#[derive(Clone, Debug)]
pub struct BlockContents {
    bytes: Bytes,
}

impl BlockContents {
    /// Contents that own `bytes`.
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> BlockContents {
        BlockContents {
            bytes: Bytes::from(bytes),
        }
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
        (end <= buffer.len()).then(|| BlockContents {
            bytes: buffer.slice(start..end),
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
        &self.bytes
    }
}

impl AsRef<[u8]> for BlockContents {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

#[allow(clippy::inline_always)]
#[inline(always)]
fn decode_varint_usize(buf: &[u8]) -> Option<(usize, usize)> {
    let mut result: u64 = 0;
    let mut shift = 0;
    for (i, &b) in buf.iter().enumerate() {
        result |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return usize::try_from(result).ok().map(|v| (v, i + 1));
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    None
}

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
    let region = block.get(offset..limit)?;
    let (shared, shared_len) = decode_varint_usize(region)?;
    let (non_shared, non_shared_len) = decode_varint_usize(region.get(shared_len..)?)?;
    let head = shared_len + non_shared_len;
    let (valsize, valsize_len) = decode_varint_usize(region.get(head..)?)?;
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
    restarts_off: usize,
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

fn valid_restarts(block: &[u8]) -> Option<(usize, usize)> {
    let len = block.len();
    if len < 4 {
        return None;
    }
    let restarts = u32::decode_fixed(block.get(len - 4..)?)? as usize;
    let max_restarts = (len - 4) / 4;
    if restarts == 0 || restarts > max_restarts {
        return None;
    }
    let restarts_off = len - 4 - 4 * restarts;
    if u32::decode_fixed(block.get(restarts_off..restarts_off + 4)?)? != 0 {
        return None;
    }
    Some((restarts_off, restarts))
}

/// `BlockIter` is an iterator over the entries in a block. It doesn't depend on the Block's
/// lifetime, as it uses a refcounted block underneath.
pub struct BlockIter {
    block: BlockContents,
    cmp: Comparator,
    restarts_off: usize,
    num_restarts: usize,

    offset: usize,
    current_entry_offset: usize,
    current_restart_ix: usize,

    key: Vec<u8>,
    val_offset: Option<usize>,
    exhausted: bool,
    error: Option<&'static str>,
}

impl BlockIter {
    fn exhaust(&mut self) {
        self.reset();
        self.exhausted = true;
    }

    fn corruption_error(&mut self) {
        self.error.get_or_insert("bad entry in block");
        self.reset();
    }

    fn number_restarts(&self) -> usize {
        self.num_restarts
    }

    fn seek_to_restart_point(&mut self, ix: usize) -> bool {
        let Some(off) = self.get_restart_point(ix) else {
            self.corruption_error();
            return false;
        };

        self.offset = off;
        self.current_entry_offset = off;
        self.current_restart_ix = ix;
        let Some((0, non_shared, _, head_len)) = self.parse_entry_and_advance() else {
            self.corruption_error();
            return false;
        };
        if !self.assemble_key(off + head_len, 0, non_shared) {
            self.corruption_error();
            return false;
        }
        true
    }

    fn get_restart_point(&self, ix: usize) -> Option<usize> {
        let restart = self.restarts_off + 4 * ix;
        let bytes = self.block.get(restart..restart + 4)?;
        u32::decode_fixed(bytes).map(|offset| offset as usize)
    }

    fn parse_entry_and_advance(&mut self) -> Option<(usize, usize, usize, usize)> {
        let (shared, non_shared, valsize, head_len) =
            parse_entry_at(&self.block, self.offset, self.restarts_off, self.key.len())?;
        let val_offset = self.offset + head_len + non_shared;
        self.val_offset = Some(val_offset);
        self.offset = val_offset + valsize;
        Some((shared, non_shared, valsize, head_len))
    }

    fn restart_key(&self, ix: usize) -> Option<&[u8]> {
        let off = self.get_restart_point(ix)?;
        let (0, non_shared, _, head_len) = parse_entry_at(&self.block, off, self.restarts_off, 0)?
        else {
            return None;
        };
        let start = off + head_len;
        self.block.get(start..start + non_shared)
    }

    fn assemble_key(&mut self, off: usize, shared: usize, non_shared: usize) -> bool {
        self.key.truncate(shared);
        if non_shared > 0 {
            let block_slice_ref: &[u8] = self.block.as_ref();
            let Some(part) = block_slice_ref.get(off..off + non_shared) else {
                return false;
            };
            self.key.extend_from_slice(part);
        }
        true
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
            && self.assemble_key(current_off + entry_head_len, shared, non_shared)
        {
            let num_restarts = self.number_restarts();
            while self.current_restart_ix + 1 < num_restarts
                && self
                    .get_restart_point(self.current_restart_ix + 1)
                    .is_some_and(|restart| restart < self.current_entry_offset)
            {
                self.current_restart_ix += 1;
            }
            true
        } else {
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
        let orig_offset = self.current_entry_offset;

        if orig_offset == 0 {
            self.exhaust();
            return false;
        }

        while self
            .get_restart_point(self.current_restart_ix)
            .is_some_and(|restart| restart >= orig_offset)
        {
            self.current_restart_ix -= 1;
        }

        let Some(restart) = self.get_restart_point(self.current_restart_ix) else {
            self.corruption_error();
            return false;
        };
        self.offset = restart;

        let mut result;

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

        if self.error.is_some() || self.number_restarts() == 0 {
            self.exhausted = true;
            return;
        }

        let mut left = 0;
        let mut right = self.number_restarts() - 1;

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

        debug_assert_eq!(left, right);
        self.current_restart_ix = left;
        let Some(restart) = self.get_restart_point(left) else {
            self.corruption_error();
            return;
        };
        self.offset = restart;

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
        Some((&self.key, self.block.get(val_offset..self.offset)?))
    }

    fn seek_to_last(&mut self) {
        if self.error.is_some() || self.restarts_off == 0 || self.number_restarts() == 0 {
            self.exhaust();
            return;
        }
        self.exhausted = false;

        let num_restarts = self.number_restarts();
        if !self.seek_to_restart_point(num_restarts - 1) {
            return;
        }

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
mod tests;

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::options;
    use crate::table::block_builder::BlockBuilder;
    use crate::util::iterator::LdbIterator;
    use proptest::prelude::*;

    const MAX_ITER: usize = 100_000;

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

        #[test]
        fn block_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..1024),
            seek_key in proptest::collection::vec(any::<u8>(), 0..64),
        ) {
            let Ok(block) = Block::new(options::for_test().cmp, BlockContents::new(data)) else {
                return Ok(());
            };
            let mut it = block.iter();

            let mut count = 0;
            while it.next().is_some() {
                count += 1;
                assert!(count <= MAX_ITER, "forward iteration did not terminate");
            }

            it.seek(&seek_key);
            count = 0;
            while it.next().is_some() {
                count += 1;
                assert!(count <= MAX_ITER, "post-seek iteration did not terminate");
            }

            it.seek_to_last();
            count = 0;
            while it.prev() {
                count += 1;
                assert!(count <= MAX_ITER, "prev traversal did not terminate");
            }
        }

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

        #[test]
        fn block_roundtrip(
            kvs in proptest::collection::vec(
                (proptest::collection::vec(any::<u8>(), 1..64),
                 proptest::collection::vec(any::<u8>(), 0..64)),
                0..50
            ),
        ) {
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
