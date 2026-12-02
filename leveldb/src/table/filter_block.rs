use crate::table::block::BlockContents;
use crate::table::filter::SharedFilterPolicy;
use crate::util::error::{ErrorKind, Result, err};

use integer_encoding::FixedInt;

/// log2 of `FILTER_BASE`, the 2 KiB of table data that each filter covers.
const FILTER_BASE_LOG2: u8 = 11;

/// For a given byte offset, returns the index of the filter that includes the key at that offset.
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
    // filters, concatenated
    filters: Vec<u8>,
    filter_offsets: Vec<usize>,

    // The keys of the next filter, concatenated, and where each of them starts. Reset by
    // generate_filter().
    keys: Vec<u8>,
    key_starts: Vec<usize>,
}

impl FilterBlockBuilder {
    pub fn new(fp: SharedFilterPolicy) -> FilterBlockBuilder {
        FilterBlockBuilder {
            policy: fp,
            // some pre-allocation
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

    pub fn start_block(&mut self, offset: usize) {
        let filter_ix = get_filter_index(offset as u64, FILTER_BASE_LOG2);
        assert!(filter_ix >= self.filter_offsets.len() as u64);

        while filter_ix > self.filter_offsets.len() as u64 {
            self.generate_filter();
        }
    }

    fn generate_filter(&mut self) {
        self.filter_offsets.push(self.filters.len());
        if self.key_starts.is_empty() {
            return;
        }

        let ends = self.key_starts[1..]
            .iter()
            .copied()
            .chain([self.keys.len()]);
        let keys: Vec<&[u8]> = self
            .key_starts
            .iter()
            .zip(ends)
            .map(|(&start, end)| &self.keys[start..end])
            .collect();
        self.policy.create_filter(&keys, &mut self.filters);

        self.keys.clear();
        self.key_starts.clear();
    }

    /// Returns the finished filter block.
    ///
    /// Fails with `InvalidArgument` if the filters take 4 GiB or more, which the block format's
    /// u32 offsets cannot address.
    pub fn finish(mut self) -> Result<Vec<u8>> {
        if !self.key_starts.is_empty() {
            self.generate_filter();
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
        let mut ix = result.len();
        result.resize(ix + 4 * self.filter_offsets.len() + 5, 0);

        // Put filter offsets at the end
        for offset in self.filter_offsets {
            let Ok(offset) = u32::try_from(offset) else {
                return too_large();
            };
            result[ix..ix + 4].copy_from_slice(&offset.encode_fixed_light());
            ix += 4;
        }

        result[ix..ix + 4].copy_from_slice(&offsets_offset.encode_fixed_light());
        ix += 4;
        result[ix] = FILTER_BASE_LOG2;

        Ok(result)
    }
}

#[derive(Clone)]
pub struct FilterBlockReader {
    policy: SharedFilterPolicy,
    block: BlockContents,

    // Start of the offset array. When `num` is 0 there are no usable filters.
    offsets_offset: usize,
    // Number of entries in the offset array.
    num: usize,
    filter_base_lg2: u8,
}

impl FilterBlockReader {
    pub fn new_owned(pol: SharedFilterPolicy, data: Vec<u8>) -> FilterBlockReader {
        FilterBlockReader::new(pol, BlockContents::new(data))
    }

    pub fn new(pol: SharedFilterPolicy, data: BlockContents) -> FilterBlockReader {
        let n = data.len();

        // Any short or inconsistent block puts the reader into a "no filters" state (num == 0)
        // instead of panicking. With num == 0 every query returns "may match" (true), which is
        // always safe for a bloom filter.
        // 1 byte for base_lg2 and 4 for the start of the offset array.
        if n < 5 {
            return FilterBlockReader {
                policy: pol,
                block: data,
                offsets_offset: 0,
                num: 0,
                filter_base_lg2: 0,
            };
        }

        let fbase = data[n - 1];
        let last_word = u32::decode_fixed(&data[n - 5..n - 1]).unwrap() as usize;

        // The offset array must start within the data region (before its own footer), and block
        // offsets must be shiftable by the base.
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

    /// Returns the offset of the offset with index i.
    fn offset_of(&self, i: usize) -> usize {
        let offset_offset = self.offsets_offset + 4 * i;
        u32::decode_fixed(&self.block[offset_offset..offset_offset + 4]).unwrap() as usize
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
            let filter_begin = self.offset_of(index);
            let filter_end = self.offset_of(index + 1);

            // An empty filter slice (filter_begin == filter_end) is passed straight to the
            // policy rather than special-cased as "may match": a filter built from zero keys
            // should report "definitely no match", not force an unnecessary data-block read.
            if filter_begin <= filter_end && filter_end <= self.offsets_offset {
                return self
                    .policy
                    .key_may_match(key, &self.block[filter_begin..filter_end]);
            }
        }

        // Errors / out-of-range indices are treated as potential matches.
        true
    }
}

#[cfg(test)]
mod tests {
    use super::FILTER_BASE_LOG2;
    use super::get_filter_index;
    use super::*;
    use crate::table::filter::BloomPolicy;
    use std::sync::Arc;

    #[test]
    fn test_filter_index() {
        assert_eq!(get_filter_index(3777, FILTER_BASE_LOG2), 1);
        assert_eq!(get_filter_index(10000, FILTER_BASE_LOG2), 4);
        // Offsets of 8 TiB and more have filter indices past u32::MAX.
        assert_eq!(get_filter_index(1 << 45, FILTER_BASE_LOG2), 1 << 34);
    }

    fn get_keys() -> Vec<&'static [u8]> {
        vec![b"abcd", b"efgh", b"ijkl", b"mnopqrstuvwxyz"]
    }

    fn produce_filter_block() -> Vec<u8> {
        let keys = get_keys();
        let mut bld = FilterBlockBuilder::new(Arc::new(BloomPolicy::new(32)));

        bld.start_block(0);

        for k in &keys {
            bld.add_key(k);
        }

        // second block
        bld.start_block(5000);

        for k in &keys {
            bld.add_key(k);
        }

        bld.finish().unwrap()
    }

    #[test]
    fn test_filter_block_builder() {
        let result = produce_filter_block();
        // 2 blocks of 4 filters of 4 bytes plus 1B for `k`; plus three filter offsets (because of
        //   the block offsets of 0 and 5000); plus footer
        assert_eq!(result.len(), 2 * (get_keys().len() * 4 + 1) + (3 * 4) + 5);
        assert_eq!(
            result,
            vec![
                234, 195, 25, 155, 61, 141, 173, 140, 221, 28, 222, 92, 220, 112, 234, 227, 22,
                234, 195, 25, 155, 61, 141, 173, 140, 221, 28, 222, 92, 220, 112, 234, 227, 22, 0,
                0, 0, 0, 17, 0, 0, 0, 17, 0, 0, 0, 34, 0, 0, 0, 11,
            ]
        );
    }

    #[test]
    fn test_filter_block_build_read() {
        let result = produce_filter_block();
        let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), result);

        assert_eq!(
            reader.offset_of(usize::try_from(get_filter_index(5121, FILTER_BASE_LOG2)).unwrap()),
            17
        ); // third block in third filter

        let unknown_keys: [&[u8]; 3] = [b"xsb", b"9sad", b"assssaaaass"];

        for block_offset in [0, 1024, 5000, 6025] {
            for key in &get_keys() {
                assert!(
                    reader.key_may_match(block_offset, key),
                    "{block_offset} {key:?} "
                );
            }
            for key in &unknown_keys {
                assert!(!reader.key_may_match(block_offset, key));
            }
        }
    }

    #[test]
    fn test_filter_block_reader_empty_or_short() {
        // A block shorter than the 5-byte footer must not panic and must report no filters,
        // degrading every query to "may match" (true).
        for data in [vec![], vec![0u8], vec![0u8; 4]] {
            let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), data);
            assert_eq!(reader.num(), 0);
            for off in [0, 1024, 5000] {
                assert!(reader.key_may_match(off, b"anything"));
                assert!(reader.key_may_match(off, b""));
            }
        }
    }

    #[test]
    fn test_filter_block_reader_corrupt_last_word() {
        // last_word (offset-array base) larger than n - 5 is corrupt; reader degrades to
        // "no filters" -> may-match, without panicking.
        let mut data = produce_filter_block();
        let n = data.len();
        // Overwrite the 4-byte offset-array base with a huge value.
        data[n - 5..n - 1].copy_from_slice(&0xffff_ffff_u32.encode_fixed_light());

        let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), data);
        assert_eq!(reader.num(), 0);
        for off in [0, 1024, 5000, 6025] {
            for key in &get_keys() {
                assert!(reader.key_may_match(off, key));
            }
            assert!(reader.key_may_match(off, b"somerandomkey"));
        }
    }

    #[test]
    fn test_filter_block_reader_corrupt_base_lg() {
        // A base_lg too large to shift a block offset by is corrupt; reader degrades to
        // "no filters" -> may-match, without panicking.
        let mut data = produce_filter_block();
        *data.last_mut().unwrap() = 0xff;

        let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), data);
        assert_eq!(reader.num(), 0);
        assert!(reader.key_may_match(5000, b"somerandomkey"));
    }

    // Tests below use a `TestHashFilter` filter policy (one fixed32 hash value per key) to
    // exercise the builder/reader chunking logic independently of any real filter algorithm's
    // false-positive behavior. The hash only needs internal consistency between
    // create_filter/key_may_match, and no collisions among the handful of short test strings
    // used below, so a simple FNV-1a-style hash suffices.
    fn test_hash(data: &[u8], seed: u32) -> u32 {
        let mut h: u32 = seed ^ 0x811c_9dc5;
        for &b in data {
            h ^= u32::from(b);
            h = h.wrapping_mul(16_777_619);
        }
        h
    }

    struct TestHashFilter;
    impl crate::table::filter::FilterPolicy for TestHashFilter {
        fn name(&self) -> &'static str {
            "TestHashFilter"
        }
        fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
            for key in keys {
                dst.extend_from_slice(&test_hash(key, 1).to_le_bytes());
            }
        }
        fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
            let h = test_hash(key, 1);
            let mut i = 0;
            while i + 4 <= filter.len() {
                let v = u32::from_le_bytes(filter[i..i + 4].try_into().unwrap());
                if v == h {
                    return true;
                }
                i += 4;
            }
            false
        }
    }

    // An empty builder still produces a valid (empty) filter block.
    #[test]
    fn test_cpp_port_filter_block_empty_builder() {
        let builder = FilterBlockBuilder::new(Arc::new(TestHashFilter));
        let block = builder.finish().unwrap();
        assert_eq!(block, vec![0, 0, 0, 0, 0x0b]);

        let reader = FilterBlockReader::new_owned(Arc::new(TestHashFilter), block);
        assert!(reader.key_may_match(0, b"foo"));
        assert!(reader.key_may_match(100_000, b"foo"));
    }

    // A single filter chunk covering several blocks matches known keys and rejects unknown ones.
    #[test]
    fn test_cpp_port_filter_block_single_chunk() {
        let mut builder = FilterBlockBuilder::new(Arc::new(TestHashFilter));
        builder.start_block(100);
        builder.add_key(b"foo");
        builder.add_key(b"bar");
        builder.add_key(b"box");
        builder.start_block(200);
        builder.add_key(b"box");
        builder.start_block(300);
        builder.add_key(b"hello");
        let block = builder.finish().unwrap();

        let reader = FilterBlockReader::new_owned(Arc::new(TestHashFilter), block);
        assert!(reader.key_may_match(100, b"foo"));
        assert!(reader.key_may_match(100, b"bar"));
        assert!(reader.key_may_match(100, b"box"));
        assert!(reader.key_may_match(100, b"hello"));
        assert!(reader.key_may_match(100, b"foo"));
        assert!(!reader.key_may_match(100, b"missing"));
        assert!(!reader.key_may_match(100, b"other"));
    }

    // Multiple filter chunks, including one that ends up empty, are each queried independently.
    #[test]
    fn test_cpp_port_filter_block_multi_chunk() {
        let mut builder = FilterBlockBuilder::new(Arc::new(TestHashFilter));

        // First filter.
        builder.start_block(0);
        builder.add_key(b"foo");
        builder.start_block(2000);
        builder.add_key(b"bar");

        // Second filter.
        builder.start_block(3100);
        builder.add_key(b"box");

        // Third filter is empty.

        // Last filter.
        builder.start_block(9000);
        builder.add_key(b"box");
        builder.add_key(b"hello");

        let block = builder.finish().unwrap();
        let reader = FilterBlockReader::new_owned(Arc::new(TestHashFilter), block);

        // Check first filter.
        assert!(reader.key_may_match(0, b"foo"));
        assert!(reader.key_may_match(2000, b"bar"));
        assert!(!reader.key_may_match(0, b"box"));
        assert!(!reader.key_may_match(0, b"hello"));

        // Check second filter.
        assert!(reader.key_may_match(3100, b"box"));
        assert!(!reader.key_may_match(3100, b"foo"));
        assert!(!reader.key_may_match(3100, b"bar"));
        assert!(!reader.key_may_match(3100, b"hello"));

        // Check third filter (empty).
        assert!(!reader.key_may_match(4100, b"foo"));
        assert!(!reader.key_may_match(4100, b"bar"));
        assert!(!reader.key_may_match(4100, b"box"));
        assert!(!reader.key_may_match(4100, b"hello"));

        // Check last filter.
        assert!(reader.key_may_match(9000, b"box"));
        assert!(reader.key_may_match(9000, b"hello"));
        assert!(!reader.key_may_match(9000, b"foo"));
        assert!(!reader.key_may_match(9000, b"bar"));
    }

    #[test]
    fn test_filter_block_reader_index_out_of_range() {
        // A block offset whose filter index is >= num must not OOB-read; it degrades to may-match.
        let result = produce_filter_block();
        let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), result);
        let n = reader.num();
        assert!(n > 0);

        // Pick an offset whose index lands well beyond `num`.
        let n = u64::try_from(n).unwrap();
        let huge_offset = (n + 100) << FILTER_BASE_LOG2;
        assert!(get_filter_index(huge_offset, FILTER_BASE_LOG2) >= n);
        // An index that truncates to one below `num` as a u32 must not select that filter.
        let wrapping_offset = ((1 << 32) + 1) << FILTER_BASE_LOG2;
        assert!(reader.key_may_match(wrapping_offset, b"somerandomkey"));
        // Both known and unknown keys must come back as "may match" (no false negatives, no panic).
        assert!(reader.key_may_match(huge_offset, b"abcd"));
        assert!(reader.key_may_match(huge_offset, b"somerandomkey"));
    }
}

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::table::filter::BloomPolicy;
    use proptest::prelude::*;
    use std::sync::Arc;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes interpreted as a filter block must never panic.
        /// key_may_match returns a bool; the only hard requirement is no panic.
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
            // Must not panic; result is just a bool.
            let _ = reader.key_may_match(blk_offset, &key);
        }
    }
}
