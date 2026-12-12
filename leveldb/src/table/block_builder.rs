use std::cmp::Ordering;

use crate::util::cmp::KeyOrder;
use crate::util::coding::put_varint;
use crate::util::error::{ErrorKind, Result, err};

const RESTART_WIDTH: usize = 4;

/// Builds a block of consecutive key/value entries.
pub struct BlockBuilder {
    cmp: KeyOrder,
    interval: usize,
    body: Vec<u8>,
    restart_offsets: Vec<usize>,
    prev_key: Vec<u8>,
    since_restart: usize,
    added: usize,
}

impl BlockBuilder {
    /// An empty builder of a block ordered by `cmp` that cuts a restart point every
    /// `restart_interval` entries, with room for a block of about `block_size` bytes.
    pub fn new(cmp: KeyOrder, restart_interval: usize, block_size: usize) -> BlockBuilder {
        BlockBuilder {
            cmp,
            interval: restart_interval,
            body: Vec::with_capacity(block_size.saturating_add(block_size / 8)),
            restart_offsets: vec![0],
            prev_key: Vec::new(),
            since_restart: 0,
            added: 0,
        }
    }

    /// The number of entries added.
    pub fn entries(&self) -> usize {
        self.added
    }

    /// The last key added, empty if none.
    pub fn last_key(&self) -> &[u8] {
        &self.prev_key
    }

    /// The size the block would have if finished now.
    pub fn size_estimate(&self) -> usize {
        self.body.len() + RESTART_WIDTH * (self.restart_offsets.len() + 1)
    }

    /// Forgets every entry, keeping the allocations for the next block.
    pub fn reset(&mut self) {
        self.body.clear();
        self.restart_offsets.clear();
        self.restart_offsets.push(0);
        self.prev_key.clear();
        self.since_restart = 0;
        self.added = 0;
    }

    /// Appends an entry whose key sorts after every key added before.
    pub fn add(&mut self, key: &[u8], value: &[u8]) {
        debug_assert!(
            self.added == 0 || self.cmp.compare(&self.prev_key, key) == Ordering::Less,
            "keys must be added in strictly increasing order"
        );

        let shared = if self.since_restart < self.interval {
            common_prefix_len(&self.prev_key, key)
        } else {
            self.restart_offsets.push(self.body.len());
            self.since_restart = 0;
            0
        };
        let (_, suffix) = key.split_at_checked(shared).unwrap_or_default();

        put_varint(&mut self.body, shared);
        put_varint(&mut self.body, suffix.len());
        put_varint(&mut self.body, value.len());
        self.body.extend_from_slice(suffix);
        self.body.extend_from_slice(value);

        self.prev_key.truncate(shared);
        self.prev_key.extend_from_slice(suffix);
        self.since_restart += 1;
        self.added += 1;
    }

    /// Appends the restart array to the entries and returns the finished block without giving up
    /// the builder's buffers. The builder must be [`reset`](Self::reset) before it is used again.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if a restart point lies 4 GiB or more into the block.
    pub fn finish_in_place(&mut self) -> Result<&[u8]> {
        self.body
            .reserve(RESTART_WIDTH * (self.restart_offsets.len() + 1));
        for &restart in &self.restart_offsets {
            self.body.extend_from_slice(&encode_word(restart)?);
        }
        self.body
            .extend_from_slice(&encode_word(self.restart_offsets.len())?);
        Ok(&self.body)
    }

    /// Like [`finish_in_place`](Self::finish_in_place), but consumes the builder.
    #[cfg(any(test, fuzzing))]
    pub fn finish(mut self) -> Result<crate::table::block::BlockContents> {
        self.finish_in_place()?;
        Ok(crate::table::block::BlockContents::new(self.body))
    }
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter()
        .zip(b)
        .position(|(x, y)| x != y)
        .unwrap_or_else(|| a.len().min(b.len()))
}

fn encode_word(value: usize) -> Result<[u8; RESTART_WIDTH]> {
    match u32::try_from(value) {
        Ok(word) => Ok(word.to_le_bytes()),
        Err(_) => err(
            ErrorKind::InvalidArgument,
            "block too large: its restart points must lie within its first 4 GiB",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use crate::table::block::{Block, BlockContents};
    use crate::util::entry_cursor::{BlockingCursor, EntryCursor};

    fn sample() -> Vec<(&'static [u8], &'static [u8])> {
        vec![
            (b"alpha", b"one"),
            (b"alpha-beta-gamma-delta-epsilon-zeta-eta-theta", b"two"),
            (b"beta", b"a longer value than the others"),
            (b"stem_a", b"x"),
            (b"stem_b", b"x"),
            (b"stem_c", b"x"),
        ]
    }

    fn interval(n: usize) -> BlockBuilder {
        let mut opt = options::for_test();
        opt.block_restart_interval = n;
        opt.table_options().data_block_builder()
    }

    #[test]
    fn restarts_are_cut_every_interval_and_sizes_add_up() {
        let mut builder = interval(3);
        for (k, v) in sample() {
            builder.add(k, v);
            assert!(builder.since_restart <= 3);
            assert_eq!(builder.last_key(), k);
        }
        assert_eq!(builder.entries(), 6);
        assert_eq!(builder.restart_offsets.len(), 2);
        assert_eq!(builder.size_estimate(), 126);
        assert_eq!(builder.finish().unwrap().len(), 126);
    }

    #[test]
    fn prefix_lengths() {
        assert_eq!(common_prefix_len(b"", b"abc"), 0);
        assert_eq!(common_prefix_len(b"abc", b"abd"), 2);
        assert_eq!(common_prefix_len(b"abc", b"abcde"), 3);
        assert_eq!(common_prefix_len(b"abcde", b"abc"), 3);
    }

    #[test]
    fn reset_then_reuse_matches_a_fresh_builder() {
        let opt = options::for_test().table_options();
        let mut reused = opt.data_block_builder();
        for (k, v) in sample() {
            reused.add(k, v);
        }
        reused.finish_in_place().unwrap();
        reused.reset();
        assert_eq!((reused.entries(), reused.size_estimate()), (0, 8));
        assert_eq!(reused.last_key(), b"");

        let mut fresh = opt.data_block_builder();
        for builder in [&mut reused, &mut fresh] {
            builder.add(b"x", b"1");
            builder.add(b"y", b"2");
        }
        let reused_bytes = reused.finish_in_place().unwrap().to_vec();
        assert_eq!(reused_bytes, &*fresh.finish().unwrap());

        let block = Block::new(opt.cmp, BlockContents::new(reused_bytes)).unwrap();
        let mut it = block.iter();
        it.seek_ge(b"y");
        assert_eq!(it.entry_to_vecs(), Some((b"y".to_vec(), b"2".to_vec())));
        it.seek_last();
        assert_eq!(it.entry_to_vecs(), Some((b"y".to_vec(), b"2".to_vec())));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "keys must be added in strictly increasing order")]
    fn repeated_key_is_rejected_in_debug_builds() {
        let mut builder = options::for_test().table_options().data_block_builder();
        builder.add(b"prefix_key1", b"a");
        builder.add(b"prefix_key1", b"b");
    }
}
