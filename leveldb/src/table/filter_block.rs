#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::table::block::BlockContents;
use crate::table::filter::SharedFilterPolicy;
use crate::util::error::{ErrorKind, Result, err};

const FILTER_BASE_LOG2: u8 = 11;
const OFFSET_WIDTH: usize = 4;
const TRAILER_LEN: usize = OFFSET_WIDTH + 1;

fn encode_offset(value: usize) -> Result<[u8; OFFSET_WIDTH]> {
    match u32::try_from(value) {
        Ok(word) => Ok(word.to_le_bytes()),
        Err(_) => err(
            ErrorKind::InvalidArgument,
            "filter block too large: its filters must take less than 4 GiB",
        ),
    }
}

/// Builds a filter block:
///
/// `[filter0, filter1, ..., offset of filter0, offset of filter1, ..., offset of offsets array,
/// log2 of FILTER_BASE]`
///
/// Offsets are 4 bytes each and the log2 is 1 byte. Consecutive filter offsets may be equal.
pub struct FilterBlockBuilder {
    policy: SharedFilterPolicy,
    filters: Vec<u8>,
    filter_starts: Vec<usize>,
    pending_keys: Vec<u8>,
    pending_ends: Vec<usize>,
}

impl FilterBlockBuilder {
    pub fn new(policy: SharedFilterPolicy) -> FilterBlockBuilder {
        FilterBlockBuilder {
            policy,
            filters: Vec::new(),
            filter_starts: Vec::new(),
            pending_keys: Vec::new(),
            pending_ends: Vec::new(),
        }
    }

    pub fn size_estimate(&self) -> usize {
        self.filters
            .len()
            .saturating_add(self.filter_starts.len().saturating_mul(OFFSET_WIDTH))
            .saturating_add(TRAILER_LEN)
    }

    pub fn filter_name(&self) -> &'static str {
        self.policy.name()
    }

    pub fn add_key(&mut self, key: &[u8]) {
        self.pending_keys.extend_from_slice(key);
        self.pending_ends.push(self.pending_keys.len());
    }

    pub fn start_block(&mut self, offset: usize) -> Result<()> {
        let wanted = offset >> FILTER_BASE_LOG2;
        if wanted < self.filter_starts.len() {
            return err(ErrorKind::Internal, "filter block offsets went backwards");
        }
        while self.filter_starts.len() < wanted {
            self.seal_filter()?;
        }
        Ok(())
    }

    fn seal_filter(&mut self) -> Result<()> {
        self.filter_starts.push(self.filters.len());
        if self.pending_ends.is_empty() {
            return Ok(());
        }
        let mut begin = 0;
        let mut keys = Vec::with_capacity(self.pending_ends.len());
        for &end in &self.pending_ends {
            let Some(key) = self.pending_keys.get(begin..end) else {
                return err(ErrorKind::Internal, "filter block key offsets out of range");
            };
            keys.push(key);
            begin = end;
        }
        self.policy.create_filter(&keys, &mut self.filters);
        self.pending_keys.clear();
        self.pending_ends.clear();
        Ok(())
    }

    /// Returns the finished filter block.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if the filters take 4 GiB or more.
    pub fn finish(mut self) -> Result<Vec<u8>> {
        if !self.pending_ends.is_empty() {
            self.seal_filter()?;
        }
        let array_start = encode_offset(self.filters.len())?;
        let mut block = self.filters;
        block.reserve(
            self.filter_starts
                .len()
                .saturating_mul(OFFSET_WIDTH)
                .saturating_add(TRAILER_LEN),
        );
        for start in self.filter_starts {
            block.extend_from_slice(&encode_offset(start)?);
        }
        block.extend_from_slice(&array_start);
        block.push(FILTER_BASE_LOG2);
        Ok(block)
    }
}

/// Reads a filter block. A block that cannot be parsed has no filters, so every key may match.
#[derive(Clone)]
pub struct FilterBlockReader {
    policy: SharedFilterPolicy,
    block: BlockContents,
    array_start: usize,
    count: usize,
    base_log2: u8,
}

impl FilterBlockReader {
    #[cfg(test)]
    pub fn new_owned(policy: SharedFilterPolicy, data: Vec<u8>) -> FilterBlockReader {
        FilterBlockReader::new(policy, BlockContents::new(data))
    }

    pub fn new(policy: SharedFilterPolicy, block: BlockContents) -> FilterBlockReader {
        let (base_log2, array_start, count) = Self::read_trailer(&block).unwrap_or_default();
        FilterBlockReader {
            policy,
            block,
            array_start,
            count,
            base_log2,
        }
    }

    fn read_trailer(block: &[u8]) -> Option<(u8, usize, usize)> {
        let (&base_log2, body) = block.split_last()?;
        let (rest, start_word) = body.split_last_chunk::<OFFSET_WIDTH>()?;
        let array_start = u32::from_le_bytes(*start_word) as usize;
        if u32::from(base_log2) >= u64::BITS {
            return None;
        }
        let array_len = rest.len().checked_sub(array_start)?;
        Some((base_log2, array_start, array_len / OFFSET_WIDTH))
    }

    /// The number of filters.
    #[cfg(test)]
    pub fn num(&self) -> usize {
        self.count
    }

    fn filter_start(&self, index: usize) -> Option<usize> {
        let at = index
            .checked_mul(OFFSET_WIDTH)?
            .checked_add(self.array_start)?;
        let (word, _) = self.block.get(at..)?.split_first_chunk::<OFFSET_WIDTH>()?;
        Some(u32::from_le_bytes(*word) as usize)
    }

    fn filter_for(&self, block_offset: u64) -> Option<&[u8]> {
        let index = usize::try_from(block_offset >> self.base_log2).ok()?;
        if index >= self.count {
            return None;
        }
        let begin = self.filter_start(index)?;
        let end = self.filter_start(index.checked_add(1)?)?;
        if end > self.array_start {
            return None;
        }
        self.block.get(begin..end)
    }

    /// Whether `key` may be in the data block at `blk_offset`. Corruption or inconsistency
    /// counts as a possible match.
    pub fn key_may_match(&self, blk_offset: u64, key: &[u8]) -> bool {
        self.filter_for(blk_offset)
            .is_none_or(|filter| self.policy.key_may_match(key, filter))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::table::filter::BloomPolicy;
    use proptest::prelude::*;
    use std::sync::Arc;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn filter_block_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..512),
            key in proptest::collection::vec(any::<u8>(), 0..64),
            blk_offset in 0u64..100_000,
        ) {
            let reader = FilterBlockReader::new_owned(
                Arc::new(BloomPolicy::new(10)),
                data,
            );
            let _ = reader.key_may_match(blk_offset, &key);
        }
    }
}
