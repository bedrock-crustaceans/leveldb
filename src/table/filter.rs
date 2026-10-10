use std::sync::Arc;

use integer_encoding::FixedInt;

/// Encapsulates a filter algorithm allowing to search for keys more efficiently.
///
/// Policies are shared by every thread using a database (see [`SharedFilterPolicy`]), hence
/// `Send + Sync`.
pub trait FilterPolicy: Send + Sync {
    /// Returns a string identifying this policy. A table records the name of the policy its filter
    /// block was built with, and is only filtered by a policy of the same name; change the name
    /// whenever the filter encoding changes incompatibly.
    fn name(&self) -> &'static str;
    /// Appends a filter that summarizes `keys` to `dst`. `dst` may already hold other filters,
    /// which must be left untouched. `keys` may contain duplicates.
    fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>);
    /// Returns whether `key` may be in the set of keys `filter` (as appended by `create_filter`)
    /// was built from. It must return true for every key of that set; it should return false for
    /// most other keys.
    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool;
}

/// A shared filter policy, as stored in [`Options::filter_policy`](crate::Options::filter_policy).
pub type SharedFilterPolicy = Arc<dyn FilterPolicy>;

const BLOOM_SEED: u32 = 0xbc9f1d34;

/// A filter policy using a bloom filter internally.
#[derive(Clone)]
pub struct BloomPolicy {
    bits_per_key: u32,
    k: u32,
}

/// Beware the magic numbers...
impl BloomPolicy {
    /// Returns a new boxed BloomPolicy.
    pub fn new(bits_per_key: u32) -> BloomPolicy {
        BloomPolicy::new_unwrapped(bits_per_key)
    }

    /// Returns a new BloomPolicy with the given parameter.
    fn new_unwrapped(bits_per_key: u32) -> BloomPolicy {
        let mut k = (bits_per_key as f32 * 0.69) as u32;

        k = k.clamp(1, 30);

        BloomPolicy { bits_per_key, k }
    }

    fn bloom_hash(&self, data: &[u8]) -> u32 {
        let m: u32 = 0xc6a4a793;
        let r: u32 = 24;

        let mut ix = 0;
        let limit = data.len();

        let mut h: u32 = BLOOM_SEED ^ (limit as u64 * m as u64) as u32;

        while ix + 4 <= limit {
            let w = u32::decode_fixed(&data[ix..ix + 4]);
            ix += 4;

            h = (h as u64 + w as u64) as u32;
            h = (h as u64 * m as u64) as u32;
            h ^= h >> 16;
        }

        // Process left-over bytes
        assert!(limit - ix < 4);

        if limit - ix > 0 {
            for (i, b) in data[ix..].iter().enumerate() {
                h = h.overflowing_add((*b as u32) << (8 * i)).0;
            }

            h = (h as u64 * m as u64) as u32;
            h ^= h >> r;
        }
        h
    }
}

impl FilterPolicy for BloomPolicy {
    fn name(&self) -> &'static str {
        "leveldb.BuiltinBloomFilter2"
    }
    fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
        // Small key counts get a 64-bit filter: a smaller one would have a high false positive
        // rate.
        let bytes = (keys.len() * self.bits_per_key as usize)
            .max(64)
            .div_ceil(8);
        let bits = (bytes * 8) as u32;

        let start = dst.len();
        dst.resize(start + bytes, 0);
        // Encode k at the end of the filter.
        dst.push(self.k as u8);
        let filter = &mut dst[start..start + bytes];

        for key in keys {
            let mut h = self.bloom_hash(key);
            let delta = h.rotate_left(15);
            for _ in 0..self.k {
                let bitpos = (h % bits) as usize;
                filter[bitpos / 8] |= 1 << (bitpos % 8);
                h = (h as u64 + delta as u64) as u32;
            }
        }
    }
    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
        // NOTE: any filter shorter than 2 bytes is treated as "definitely no match": a filter with
        // 0 keys added -- or a corrupt/truncated filter -- can't possibly contain `key`. A
        // length-1 filter (no bits, just the trailing `k` byte) must also be rejected here rather
        // than falling through, since `bits` below would be 0 and divide by zero.
        if filter.len() < 2 {
            return false;
        }

        let bits = (filter.len() - 1) as u32 * 8;
        let k = filter[filter.len() - 1];
        let filter_adj = &filter[0..filter.len() - 1];

        if k > 30 {
            return true;
        }

        let mut h = self.bloom_hash(key);
        let delta = h.rotate_left(15);
        for _ in 0..k {
            let bitpos = (h % bits) as usize;
            if (filter_adj[bitpos / 8] & (1 << (bitpos % 8))) == 0 {
                return false;
            }
            h = (h as u64 + delta as u64) as u32;
        }
        true
    }
}

/// A filter policy wrapping another policy; extracting the user key from internal keys for all
/// operations.
/// A User Key is u8*.
/// An Internal Key is u8* u8{8} (where the second part encodes a tag and a sequence number).
#[derive(Clone)]
pub struct InternalFilterPolicy {
    user: SharedFilterPolicy,
}

impl InternalFilterPolicy {
    pub fn new(user: SharedFilterPolicy) -> InternalFilterPolicy {
        InternalFilterPolicy { user }
    }
}

impl FilterPolicy for InternalFilterPolicy {
    fn name(&self) -> &'static str {
        self.user.name()
    }

    fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
        let user_keys: Vec<&[u8]> = keys.iter().map(|key| &key[..key.len() - 8]).collect();
        self.user.create_filter(&user_keys, dst)
    }

    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
        self.user.key_may_match(&key[0..key.len() - 8], filter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::key_types::LookupKey;
    use crate::util::types::SequenceNumber;

    const _BITS_PER_KEY: u32 = 12;

    fn input_data() -> [&'static [u8]; 4] {
        [
            b"abc123def456",
            b"xxx111xxx222",
            b"ab00cd00ab",
            b"908070605040302010",
        ]
    }

    /// Creates a filter using the keys from input_data().
    fn create_filter() -> Vec<u8> {
        let fpol = BloomPolicy::new(_BITS_PER_KEY);
        let mut filter = vec![];
        fpol.create_filter(&input_data(), &mut filter);

        assert_eq!(filter, vec![194, 148, 129, 140, 192, 196, 132, 164, 8]);
        filter
    }

    /// Creates a filter using the keys from input_data() but converted to InternalKey format.
    fn create_internalkey_filter() -> Vec<u8> {
        let fpol = InternalFilterPolicy::new(Arc::new(BloomPolicy::new(_BITS_PER_KEY)));
        let ikeys: Vec<LookupKey> = input_data()
            .iter()
            .map(|key| LookupKey::new(key, SequenceNumber::of(123)))
            .collect();
        let ikeys: Vec<&[u8]> = ikeys.iter().map(|k| k.internal_key().as_bytes()).collect();

        let mut filter = vec![];
        fpol.create_filter(&ikeys, &mut filter);
        filter
    }

    #[test]
    fn test_filter_bloom() {
        let f = create_filter();
        let fp = BloomPolicy::new(_BITS_PER_KEY);

        for key in input_data() {
            assert!(fp.key_may_match(key, &f));
        }
    }

    /// A filter is appended to `dst`, leaving what it already holds untouched.
    #[test]
    fn test_filter_bloom_appends() {
        let mut dst = b"prefix".to_vec();
        BloomPolicy::new(_BITS_PER_KEY).create_filter(&input_data(), &mut dst);
        assert_eq!(&dst[..6], b"prefix");
        assert_eq!(dst[6..], create_filter());
    }

    /// This test verifies that InternalFilterPolicy works correctly.
    #[test]
    fn test_filter_internal_keys_identical() {
        assert_eq!(create_filter(), create_internalkey_filter());
    }

    // Bloom filter test harness (bits_per_key = 10) -- keys/filter/matches helpers.
    struct BloomHarness {
        policy: BloomPolicy,
        keys: Vec<Vec<u8>>,
        filter: Vec<u8>,
    }

    impl BloomHarness {
        fn new() -> BloomHarness {
            BloomHarness {
                policy: BloomPolicy::new(10),
                keys: vec![],
                filter: vec![],
            }
        }

        fn reset(&mut self) {
            self.keys.clear();
            self.filter.clear();
        }

        fn add(&mut self, k: &[u8]) {
            self.keys.push(k.to_vec());
        }

        fn build(&mut self) {
            let keys: Vec<&[u8]> = self.keys.iter().map(Vec::as_slice).collect();
            self.filter.clear();
            self.policy.create_filter(&keys, &mut self.filter);
            self.keys.clear();
        }

        fn matches(&mut self, k: &[u8]) -> bool {
            if !self.keys.is_empty() {
                self.build();
            }
            self.policy.key_may_match(k, &self.filter)
        }

        fn false_positive_rate(&mut self) -> f64 {
            let mut result = 0;
            for i in 0..10000 {
                let key = (i + 1_000_000_000u32).to_le_bytes();
                if self.matches(&key) {
                    result += 1;
                }
            }
            result as f64 / 10000.0
        }
    }

    // An empty (or 1-byte) filter must never report a match; see the NOTE on
    // `BloomPolicy::key_may_match` above.
    #[test]
    fn test_cpp_port_bloom_empty_filter() {
        let mut h = BloomHarness::new();
        assert!(!h.matches(b"hello"));
        assert!(!h.matches(b"world"));
    }

    #[test]
    fn test_cpp_port_bloom_small() {
        let mut h = BloomHarness::new();
        h.add(b"hello");
        h.add(b"world");
        assert!(h.matches(b"hello"));
        assert!(h.matches(b"world"));
        assert!(!h.matches(b"x"));
        assert!(!h.matches(b"foo"));
    }

    fn next_length(length: i32) -> i32 {
        if length < 10 {
            length + 1
        } else if length < 100 {
            length + 10
        } else if length < 1000 {
            length + 100
        } else {
            length + 1000
        }
    }

    #[test]
    fn test_cpp_port_bloom_varying_lengths() {
        let mut h = BloomHarness::new();
        let mut mediocre_filters = 0;
        let mut good_filters = 0;

        let mut length = 1;
        while length <= 10000 {
            h.reset();
            for i in 0..length {
                h.add(&(i as u32).to_le_bytes());
            }
            h.build();

            assert!(
                h.filter.len() <= (length as usize * 10 / 8) + 40,
                "length={}",
                length
            );

            for i in 0..length {
                assert!(
                    h.matches(&(i as u32).to_le_bytes()),
                    "length={}; key={}",
                    length,
                    i
                );
            }

            let rate = h.false_positive_rate();
            assert!(rate <= 0.02, "false positive rate too high: {}", rate);
            if rate > 0.0125 {
                mediocre_filters += 1;
            } else {
                good_filters += 1;
            }

            length = next_length(length);
        }
        assert!(
            mediocre_filters <= good_filters / 5,
            "mediocre={}, good={}",
            mediocre_filters,
            good_filters
        );
    }

    #[test]
    fn test_filter_bloom_hash() {
        let d1 = vec![0x62];
        let d2 = vec![0xc3, 0x97];
        let d3 = vec![0xe2, 0x99, 0xa5];
        let d4 = vec![0xe1, 0x80, 0xb9, 0x32];

        let fp = BloomPolicy::new_unwrapped(_BITS_PER_KEY);

        assert_eq!(fp.bloom_hash(&d1), 0xef1345c4);
        assert_eq!(fp.bloom_hash(&d2), 0x5b663814);
        assert_eq!(fp.bloom_hash(&d3), 0x323c078f);
        assert_eq!(fp.bloom_hash(&d4), 0xed21633a);
    }
}
