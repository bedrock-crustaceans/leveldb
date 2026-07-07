use crate::table::block::BlockContents;
use crate::table::filter::BoxedFilterPolicy;

use std::sync::Arc;

use integer_encoding::FixedInt;

const FILTER_BASE_LOG2: u32 = 11;
const FILTER_BASE: u32 = 1 << FILTER_BASE_LOG2; // 2 KiB

/// For a given byte offset, returns the index of the filter that includes the key at that offset.
#[inline]
fn get_filter_index(offset: usize, base_lg2: u32) -> u32 {
    // divide by 2048
    (offset >> base_lg2 as usize) as u32
}

/// A Filter Block is built like this:
///
/// [filter0, filter1, filter2, ..., offset of filter0, offset of filter1, ..., offset of offsets
/// array, log2 of FILTER_BASE]
///
/// where offsets are 4 bytes, offset of offsets is 4 bytes, and log2 of FILTER_BASE is 1 byte.
/// Two consecutive filter offsets may be the same.
pub struct FilterBlockBuilder {
    policy: BoxedFilterPolicy,
    // filters, concatenated
    filters: Vec<u8>,
    filter_offsets: Vec<usize>,

    // Reset on every start_block()
    key_offsets: Vec<usize>,
    keys: Vec<u8>,
}

impl FilterBlockBuilder {
    pub fn new(fp: BoxedFilterPolicy) -> FilterBlockBuilder {
        FilterBlockBuilder {
            policy: fp,
            // some pre-allocation
            filters: Vec::with_capacity(1024),
            filter_offsets: Vec::with_capacity(1024),
            key_offsets: Vec::with_capacity(1024),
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
        self.key_offsets.push(self.keys.len());
        self.keys.extend_from_slice(key);
    }

    pub fn start_block(&mut self, offset: usize) {
        let filter_ix = get_filter_index(offset, FILTER_BASE_LOG2);
        assert!(filter_ix >= self.filter_offsets.len() as u32);

        while filter_ix > self.filter_offsets.len() as u32 {
            self.generate_filter();
        }
    }

    fn generate_filter(&mut self) {
        self.filter_offsets.push(self.filters.len());
        if self.keys.is_empty() {
            return;
        }

        let filter = self.policy.create_filter(&self.keys, &self.key_offsets);
        self.filters.extend_from_slice(&filter);

        self.keys.clear();
        self.key_offsets.clear();
    }

    pub fn finish(mut self) -> Vec<u8> {
        if !self.keys.is_empty() {
            self.generate_filter();
        }

        let mut result = self.filters;
        let offsets_offset = result.len();
        let mut ix = result.len();
        result.resize(ix + 4 * self.filter_offsets.len() + 5, 0);

        // Put filter offsets at the end
        for offset in self.filter_offsets.into_iter() {
            (offset as u32).encode_fixed(&mut result[ix..ix + 4]);
            ix += 4;
        }

        (offsets_offset as u32).encode_fixed(&mut result[ix..ix + 4]);
        ix += 4;
        result[ix] = FILTER_BASE_LOG2 as u8;

        result
    }
}

#[derive(Clone)]
pub struct FilterBlockReader {
    policy: BoxedFilterPolicy,
    block: BlockContents,

    // Start of the offset array (`last_word` in C++). When `num` is 0 there are no usable filters.
    offsets_offset: usize,
    // Number of entries in the offset array.
    num: u32,
    filter_base_lg2: u32,
}

impl FilterBlockReader {
    pub fn new_owned(pol: BoxedFilterPolicy, data: Vec<u8>) -> FilterBlockReader {
        FilterBlockReader::new(pol, Arc::new(data))
    }

    pub fn new(pol: BoxedFilterPolicy, data: BlockContents) -> FilterBlockReader {
        let n = data.len();

        // Mirror the C++ FilterBlockReader constructor: any short or inconsistent block puts the
        // reader into a "no filters" state (num == 0) instead of panicking. With num == 0 every
        // query returns "may match" (true), which is always safe for a bloom filter.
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

        let fbase = data[n - 1] as u32;
        let last_word = u32::decode_fixed(&data[n - 5..n - 1]) as usize;

        // The offset array must start within the data region (before its own footer).
        if last_word > n - 5 {
            return FilterBlockReader {
                policy: pol,
                block: data,
                offsets_offset: 0,
                num: 0,
                filter_base_lg2: fbase,
            };
        }

        let num = ((n - 5 - last_word) / 4) as u32;

        FilterBlockReader {
            policy: pol,
            block: data,
            filter_base_lg2: fbase,
            offsets_offset: last_word,
            num,
        }
    }

    /// Returns number of filters
    pub fn num(&self) -> u32 {
        self.num
    }

    /// Returns the offset of the offset with index i.
    fn offset_of(&self, i: u32) -> usize {
        let offset_offset = self.offsets_offset + 4 * i as usize;
        u32::decode_fixed(&self.block[offset_offset..offset_offset + 4]) as usize
    }

    /// blk_offset is the offset of the block containing key. Returns whether the key matches the
    /// filter for the block at blk_offset.
    ///
    /// Any corruption or inconsistency is treated conservatively as "may match" (true): the caller
    /// then reads the data block and compares the key. A bloom filter may only return false when it
    /// is certain the key is absent, so degrading to true on uncertainty is always correct.
    pub fn key_may_match(&self, blk_offset: usize, key: &[u8]) -> bool {
        if self.num == 0 {
            return true;
        }

        let index = get_filter_index(blk_offset, self.filter_base_lg2);
        if index < self.num {
            let filter_begin = self.offset_of(index);
            let filter_end = self.offset_of(index + 1);

            // BUG FIX (found by porting C++ FilterBlockTest.MultiChunk's empty-third-filter
            // case, and cross-checking against the real C++ table/filter_block.cc
            // FilterBlockReader::KeyMayMatch): this used to special-case `filter_begin ==
            // filter_end` (an empty filter slice) as unconditionally "may match" (true) BEFORE
            // ever consulting the policy. C++ instead passes the (possibly empty) slice straight
            // to `policy_->KeyMayMatch`, letting the policy decide -- which for both
            // BloomFilterPolicy (see the `len < 2` fix above) and the test's TestHashFilter means
            // "definitely no match" for a filter with zero keys in it. Removing the early return
            // makes an empty per-block filter correctly report "no match" instead of forcing an
            // unnecessary data-block read.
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
    use super::get_filter_index;
    use super::FILTER_BASE_LOG2;
    use super::*;
    use crate::table::filter::BloomPolicy;

    #[test]
    fn test_filter_index() {
        assert_eq!(get_filter_index(3777, FILTER_BASE_LOG2), 1);
        assert_eq!(get_filter_index(10000, FILTER_BASE_LOG2), 4);
    }

    fn get_keys() -> Vec<&'static [u8]> {
        vec![b"abcd", b"efgh", b"ijkl", b"mnopqrstuvwxyz"]
    }

    fn produce_filter_block() -> Vec<u8> {
        let keys = get_keys();
        let mut bld = FilterBlockBuilder::new(Arc::new(BloomPolicy::new(32)));

        bld.start_block(0);

        for k in keys.iter() {
            bld.add_key(k);
        }

        // second block
        bld.start_block(5000);

        for k in keys.iter() {
            bld.add_key(k);
        }

        bld.finish()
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
            reader.offset_of(get_filter_index(5121, FILTER_BASE_LOG2)),
            17
        ); // third block in third filter

        let unknown_keys: [&[u8]; 3] = [b"xsb", b"9sad", b"assssaaaass"];

        for block_offset in vec![0, 1024, 5000, 6025].into_iter() {
            for key in get_keys().iter() {
                assert!(
                    reader.key_may_match(block_offset, key),
                    "{} {:?} ",
                    block_offset,
                    key
                );
            }
            for key in unknown_keys.iter() {
                assert!(!reader.key_may_match(block_offset, key));
            }
        }
    }

    #[test]
    fn test_filter_block_reader_empty_or_short() {
        // A block shorter than the 5-byte footer must not panic and must report no filters,
        // degrading every query to "may match" (true).
        for data in vec![vec![], vec![0u8], vec![0u8; 4]].into_iter() {
            let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), data);
            assert_eq!(reader.num(), 0);
            for off in vec![0, 1024, 5000].into_iter() {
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
        (0xffff_ffffu32).encode_fixed(&mut data[n - 5..n - 1]);

        let reader = FilterBlockReader::new_owned(Arc::new(BloomPolicy::new(32)), data);
        assert_eq!(reader.num(), 0);
        for off in vec![0, 1024, 5000, 6025].into_iter() {
            for key in get_keys().iter() {
                assert!(reader.key_may_match(off, key));
            }
            assert!(reader.key_may_match(off, b"somerandomkey"));
        }
    }

    // ---- C++ filter_block_test.cc ports below ----
    //
    // C++ uses a `TestHashFilter` filter policy (one fixed32 hash value per key, via the
    // internal `util/hash.h` Hash()) to test the builder/reader chunking logic independently of
    // any real filter algorithm's false-positive behavior. This doesn't need to reproduce that
    // exact hash function bit-for-bit (the test only needs internal consistency between
    // create_filter/key_may_match, and no collisions among the handful of short test strings
    // used below); a simple FNV-1a-style hash suffices.
    fn test_hash(data: &[u8], seed: u32) -> u32 {
        let mut h: u32 = seed ^ 0x811c_9dc5;
        for &b in data {
            h ^= b as u32;
            h = h.wrapping_mul(16_777_619);
        }
        h
    }

    struct TestHashFilter;
    impl crate::table::filter::FilterPolicy for TestHashFilter {
        fn name(&self) -> &'static str {
            "TestHashFilter"
        }
        fn create_filter(&self, keys: &[u8], key_offsets: &[usize]) -> Vec<u8> {
            let mut dst = Vec::new();
            for i in 0..key_offsets.len() {
                let start = key_offsets[i];
                let end = if i + 1 < key_offsets.len() {
                    key_offsets[i + 1]
                } else {
                    keys.len()
                };
                let h = test_hash(&keys[start..end], 1);
                dst.extend_from_slice(&h.to_le_bytes());
            }
            dst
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

    // C++: FilterBlockTest.EmptyBuilder
    #[test]
    fn test_cpp_port_filter_block_empty_builder() {
        let builder = FilterBlockBuilder::new(Arc::new(TestHashFilter));
        let block = builder.finish();
        assert_eq!(block, vec![0, 0, 0, 0, 0x0b]);

        let reader = FilterBlockReader::new_owned(Arc::new(TestHashFilter), block);
        assert!(reader.key_may_match(0, b"foo"));
        assert!(reader.key_may_match(100000, b"foo"));
    }

    // C++: FilterBlockTest.SingleChunk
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
        let block = builder.finish();

        let reader = FilterBlockReader::new_owned(Arc::new(TestHashFilter), block);
        assert!(reader.key_may_match(100, b"foo"));
        assert!(reader.key_may_match(100, b"bar"));
        assert!(reader.key_may_match(100, b"box"));
        assert!(reader.key_may_match(100, b"hello"));
        assert!(reader.key_may_match(100, b"foo"));
        assert!(!reader.key_may_match(100, b"missing"));
        assert!(!reader.key_may_match(100, b"other"));
    }

    // C++: FilterBlockTest.MultiChunk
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

        let block = builder.finish();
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
        let huge_offset = ((n as usize) + 100) << FILTER_BASE_LOG2;
        assert!(get_filter_index(huge_offset, FILTER_BASE_LOG2) >= n);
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

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes interpreted as a filter block must never panic.
        /// key_may_match returns a bool; the only hard requirement is no panic.
        #[test]
        fn filter_block_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..512),
            key in proptest::collection::vec(any::<u8>(), 0..64),
            blk_offset in 0usize..100_000,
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
