use crate::table::block::BlockContents;
use crate::table::filter::SharedFilterPolicy;
use crate::util::error::{ErrorKind, Result, err};

use integer_encoding::FixedInt;

const FILTER_BASE_LOG2: u8 = 11;

#[inline]
fn get_filter_index(offset: u64, base_lg2: u8) -> u64 {
    offset >> base_lg2
}

/// A Filter Block is built like this:
///
/// [filter0, filter1, filter2, ..., offset of filter0, offset of filter1, ..., offset of offsets
/// array, log2 of `FILTER_BASE`]
///
/// where offsets are 4 bytes, offset of offsets is 4 bytes, and log2 of `FILTER_BASE` is 1 byte.
/// Two consecutive filter offsets may be the same.
pub struct FilterBlockBuilder {
    policy: SharedFilterPolicy,
    filters: Vec<u8>,
    filter_offsets: Vec<usize>,

    keys: Vec<u8>,
    key_starts: Vec<usize>,
}

impl FilterBlockBuilder {
    pub fn new(fp: SharedFilterPolicy) -> FilterBlockBuilder {
        FilterBlockBuilder {
            policy: fp,
            filters: Vec::with_capacity(1024),
            filter_offsets: Vec::with_capacity(1024),
            key_starts: Vec::with_capacity(1024),
            keys: Vec::with_capacity(1024),
        }
    }

    pub fn size_estimate(&self) -> usize {
        self.filters.len() + 4 * self.filter_offsets.len() + 4 + 1
    }

    pub fn filter_name(&self) -> &'static str {
        self.policy.name()
    }

    pub fn add_key(&mut self, key: &[u8]) {
        self.key_starts.push(self.keys.len());
        self.keys.extend_from_slice(key);
    }

    pub fn start_block(&mut self, offset: usize) -> Result<()> {
        let filter_ix = get_filter_index(offset as u64, FILTER_BASE_LOG2);
        if filter_ix < self.filter_offsets.len() as u64 {
            return err(ErrorKind::Internal, "filter block offsets went backwards");
        }

        while filter_ix > self.filter_offsets.len() as u64 {
            self.generate_filter()?;
        }
        Ok(())
    }

    fn generate_filter(&mut self) -> Result<()> {
        self.filter_offsets.push(self.filters.len());
        if self.key_starts.is_empty() {
            return Ok(());
        }

        let ends = self
            .key_starts
            .iter()
            .skip(1)
            .copied()
            .chain([self.keys.len()]);
        let keys: Option<Vec<&[u8]>> = self
            .key_starts
            .iter()
            .zip(ends)
            .map(|(&start, end)| self.keys.get(start..end))
            .collect();
        let Some(keys) = keys else {
            return err(ErrorKind::Internal, "filter block key offsets out of range");
        };
        self.policy.create_filter(&keys, &mut self.filters);

        self.keys.clear();
        self.key_starts.clear();
        Ok(())
    }

    /// Returns the finished filter block.
    ///
    /// Fails with `InvalidArgument` if the filters take 4 GiB or more, which the block format's
    /// u32 offsets cannot address.
    pub fn finish(mut self) -> Result<Vec<u8>> {
        if !self.key_starts.is_empty() {
            self.generate_filter()?;
        }

        let too_large = || {
            err(
                ErrorKind::InvalidArgument,
                "filter block too large: its filters must take less than 4 GiB",
            )
        };
        let mut result = self.filters;
        let Ok(offsets_offset) = u32::try_from(result.len()) else {
            return too_large();
        };
        result.reserve(4 * self.filter_offsets.len() + 5);

        for offset in self.filter_offsets {
            let Ok(offset) = u32::try_from(offset) else {
                return too_large();
            };
            result.extend_from_slice(&offset.to_le_bytes());
        }

        result.extend_from_slice(&offsets_offset.to_le_bytes());
        result.push(FILTER_BASE_LOG2);

        Ok(result)
    }
}

#[derive(Clone)]
pub struct FilterBlockReader {
    policy: SharedFilterPolicy,
    block: BlockContents,

    offsets_offset: usize,
    num: usize,
    filter_base_lg2: u8,
}

impl FilterBlockReader {
    #[cfg(test)]
    pub fn new_owned(pol: SharedFilterPolicy, data: Vec<u8>) -> FilterBlockReader {
        FilterBlockReader::new(pol, BlockContents::new(data))
    }

    pub fn new(pol: SharedFilterPolicy, data: BlockContents) -> FilterBlockReader {
        let n = data.len();

        if n < 5 {
            return FilterBlockReader {
                policy: pol,
                block: data,
                offsets_offset: 0,
                num: 0,
                filter_base_lg2: 0,
            };
        }

        let parsed = data.split_last().and_then(|(&fbase, rest)| {
            let word = rest.get(rest.len().checked_sub(4)?..)?;
            Some((fbase, u32::decode_fixed(word)? as usize))
        });
        let Some((fbase, last_word)) = parsed else {
            return FilterBlockReader {
                policy: pol,
                block: data,
                offsets_offset: 0,
                num: 0,
                filter_base_lg2: 0,
            };
        };

        if last_word > n - 5 || u32::from(fbase) >= u64::BITS {
            return FilterBlockReader {
                policy: pol,
                block: data,
                offsets_offset: 0,
                num: 0,
                filter_base_lg2: 0,
            };
        }

        let num = (n - 5 - last_word) / 4;

        FilterBlockReader {
            policy: pol,
            block: data,
            filter_base_lg2: fbase,
            offsets_offset: last_word,
            num,
        }
    }

    /// Returns number of filters
    #[cfg(test)]
    pub fn num(&self) -> usize {
        self.num
    }

    fn offset_of(&self, i: usize) -> Option<usize> {
        let offset_offset = self.offsets_offset + 4 * i;
        let bytes = self.block.get(offset_offset..offset_offset + 4)?;
        u32::decode_fixed(bytes).map(|offset| offset as usize)
    }

    /// `blk_offset` is the offset of the block containing key. Returns whether the key matches the
    /// filter for the block at `blk_offset`.
    ///
    /// Any corruption or inconsistency is treated conservatively as "may match" (true): the caller
    /// then reads the data block and compares the key. A bloom filter may only return false when it
    /// is certain the key is absent, so degrading to true on uncertainty is always correct.
    pub fn key_may_match(&self, blk_offset: u64, key: &[u8]) -> bool {
        if self.num == 0 {
            return true;
        }

        let index = usize::try_from(get_filter_index(blk_offset, self.filter_base_lg2));
        if let Some(index) = index.ok().filter(|&index| index < self.num) {
            let (Some(filter_begin), Some(filter_end)) =
                (self.offset_of(index), self.offset_of(index + 1))
            else {
                return true;
            };

            if filter_begin <= filter_end
                && filter_end <= self.offsets_offset
                && let Some(filter) = self.block.get(filter_begin..filter_end)
            {
                return self.policy.key_may_match(key, filter);
            }
        }

        true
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
