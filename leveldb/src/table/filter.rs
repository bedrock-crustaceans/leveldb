use std::sync::Arc;

use integer_encoding::FixedInt;

/// Encapsulates a filter algorithm allowing to search for keys more efficiently.
///
/// Policies are shared by every thread using a database, hence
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

/// A shared filter policy, as stored in `Options`.
pub(crate) type SharedFilterPolicy = Arc<dyn FilterPolicy>;

const BLOOM_SEED: u32 = 0xbc9f_1d34;

/// The most bits a bloom filter has, the largest multiple of 8 below 2^32: the probes index them
/// with a u32 hash. (LevelDB has no such cap, but a filter only needs more bits for some 400
/// million keys.)
const MAX_BLOOM_BITS: u32 = !7;

/// A filter policy using a bloom filter internally.
#[derive(Clone, Debug)]
pub struct BloomPolicy {
    bits_per_key: u32,
    /// The number of probes per key, in [1, 30].
    k: u8,
}

/// Beware the magic numbers...
impl BloomPolicy {
    /// Returns a new `BloomPolicy` using `bits_per_key` bits of filter per key.
    #[must_use]
    pub fn new(bits_per_key: u32) -> BloomPolicy {
        BloomPolicy::new_unwrapped(bits_per_key)
    }

    /// Returns a new `BloomPolicy` with the given parameter.
    fn new_unwrapped(bits_per_key: u32) -> BloomPolicy {
        // bits_per_key * ln(2) (~0.69) probes minimize the false positive rate.
        let k = (bits_per_key.saturating_mul(69) / 100).clamp(1, 30);
        let k = u8::try_from(k).expect("k is clamped to [1, 30]");

        BloomPolicy { bits_per_key, k }
    }

    // Like LevelDB's, the hash mixes in the key length truncated to 32 bits.
    #[allow(clippy::cast_possible_truncation)]
    fn bloom_hash(data: &[u8]) -> u32 {
        let m: u32 = 0xc6a4_a793;
        let r: u32 = 24;

        let mut ix = 0;
        let limit = data.len();

        let mut h: u32 = BLOOM_SEED ^ (limit as u32).wrapping_mul(m);

        while ix + 4 <= limit {
            let w = u32::decode_fixed(&data[ix..ix + 4]).unwrap();
            ix += 4;

            h = h.wrapping_add(w);
            h = h.wrapping_mul(m);
            h ^= h >> 16;
        }

        // Process left-over bytes
        assert!(limit - ix < 4);

        if limit - ix > 0 {
            for (i, b) in data[ix..].iter().enumerate() {
                h = h.wrapping_add(u32::from(*b) << (8 * i));
            }

            h = h.wrapping_mul(m);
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
        let wanted = keys.len().saturating_mul(self.bits_per_key as usize);
        let bits = u32::try_from(wanted)
            .map_or(MAX_BLOOM_BITS, |bits| bits.min(MAX_BLOOM_BITS))
            .max(64)
            .div_ceil(8)
            * 8;
        let bytes = bits as usize / 8;

        let start = dst.len();
        dst.resize(start + bytes, 0);
        // Encode k at the end of the filter.
        dst.push(self.k);
        let filter = &mut dst[start..start + bytes];

        for key in keys {
            let mut h = Self::bloom_hash(key);
            let delta = h.rotate_left(15);
            for _ in 0..self.k {
                let bitpos = (h % bits) as usize;
                filter[bitpos / 8] |= 1 << (bitpos % 8);
                h = h.wrapping_add(delta);
            }
        }
    }
    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
        // NOTE: any filter shorter than 2 bytes is treated as "definitely no match": a filter with
        // 0 keys added -- or a corrupt/truncated filter -- can't possibly contain `key`. A
        // length-1 filter (no bits, just the trailing `k` byte) must also be rejected here rather
        // than falling through, since `bits` below would be 0 and divide by zero.
        let Some((&k, filter_adj)) = filter.split_last().filter(|(_, bits)| !bits.is_empty())
        else {
            return false;
        };

        // `create_filter` never builds a filter with more bits than a u32 holds, so a longer one
        // is corrupt; it may match.
        let Some(bits) = u32::try_from(filter_adj.len())
            .ok()
            .and_then(|bytes| bytes.checked_mul(8))
        else {
            return true;
        };

        if k > 30 {
            return true;
        }

        let mut h = Self::bloom_hash(key);
        let delta = h.rotate_left(15);
        for _ in 0..k {
            let bitpos = (h % bits) as usize;
            if (filter_adj[bitpos / 8] & (1 << (bitpos % 8))) == 0 {
                return false;
            }
            h = h.wrapping_add(delta);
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
        let user_keys: Vec<&[u8]> = keys
            .iter()
            .filter_map(|key| key.len().checked_sub(8).map(|len| &key[..len]))
            .collect();
        self.user.create_filter(&user_keys, dst);
    }

    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
        match key.len().checked_sub(8) {
            Some(len) => self.user.key_may_match(&key[..len], filter),
            None => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::key_types::LookupKey;
    use crate::util::types::SequenceNumber;

    const BITS_PER_KEY: u32 = 12;

    #[test]
    fn test_internal_filter_policy_short_keys_do_not_panic() {
        let policy = InternalFilterPolicy::new(Arc::new(BloomPolicy::new(BITS_PER_KEY)));
        let mut filter = Vec::new();
        let valid = [b"user".as_slice(), &[0; 8]].concat();
        policy.create_filter(&[b"short", b"", &valid], &mut filter);
        assert!(policy.key_may_match(&valid, &filter));
        assert!(policy.key_may_match(b"short", &filter));
    }

    fn input_data() -> [&'static [u8]; 4] {
        [
            b"abc123def456",
            b"xxx111xxx222",
            b"ab00cd00ab",
            b"908070605040302010",
        ]
    }

    /// Creates a filter using the keys from `input_data()`.
    fn create_filter() -> Vec<u8> {
        let fpol = BloomPolicy::new(BITS_PER_KEY);
        let mut filter = vec![];
        fpol.create_filter(&input_data(), &mut filter);

        assert_eq!(filter, vec![194, 148, 129, 140, 192, 196, 132, 164, 8]);
        filter
    }

    /// Creates a filter using the keys from `input_data()` but converted to `InternalKey` format.
    fn create_internalkey_filter() -> Vec<u8> {
        let fpol = InternalFilterPolicy::new(Arc::new(BloomPolicy::new(BITS_PER_KEY)));
        let ikeys: Vec<LookupKey> = input_data()
            .iter()
            .map(|key| LookupKey::new(*key, SequenceNumber::of(123)))
            .collect();
        let ikeys: Vec<&[u8]> = ikeys.iter().map(|k| k.internal_key().as_bytes()).collect();

        let mut filter = vec![];
        fpol.create_filter(&ikeys, &mut filter);
        filter
    }

    #[test]
    fn test_filter_bloom() {
        let f = create_filter();
        let fp = BloomPolicy::new(BITS_PER_KEY);

        for key in input_data() {
            assert!(fp.key_may_match(key, &f));
        }
    }

    /// A filter is appended to `dst`, leaving what it already holds untouched.
    #[test]
    fn test_filter_bloom_appends() {
        let mut dst = b"prefix".to_vec();
        BloomPolicy::new(BITS_PER_KEY).create_filter(&input_data(), &mut dst);
        assert_eq!(&dst[..6], b"prefix");
        assert_eq!(dst[6..], create_filter());
    }

    /// This test verifies that `InternalFilterPolicy` works correctly.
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
            f64::from(result) / 10000.0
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

    fn next_length(length: u32) -> u32 {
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

        let mut length: u32 = 1;
        while length <= 10000 {
            h.reset();
            for i in 0..length {
                h.add(&i.to_le_bytes());
            }
            h.build();

            assert!(
                h.filter.len() <= (length as usize * 10 / 8) + 40,
                "length={length}"
            );

            for i in 0..length {
                assert!(h.matches(&i.to_le_bytes()), "length={length}; key={i}");
            }

            let rate = h.false_positive_rate();
            assert!(rate <= 0.02, "false positive rate too high: {rate}");
            if rate > 0.0125 {
                mediocre_filters += 1;
            } else {
                good_filters += 1;
            }

            length = next_length(length);
        }
        assert!(
            mediocre_filters <= good_filters / 5,
            "mediocre={mediocre_filters}, good={good_filters}"
        );
    }

    #[test]
    fn test_filter_bloom_hash() {
        let d1 = vec![0x62];
        let d2 = vec![0xc3, 0x97];
        let d3 = vec![0xe2, 0x99, 0xa5];
        let d4 = vec![0xe1, 0x80, 0xb9, 0x32];

        assert_eq!(BloomPolicy::bloom_hash(&d1), 0xef13_45c4);
        assert_eq!(BloomPolicy::bloom_hash(&d2), 0x5b66_3814);
        assert_eq!(BloomPolicy::bloom_hash(&d3), 0x323c_078f);
        assert_eq!(BloomPolicy::bloom_hash(&d4), 0xed21_633a);
    }

    /// `k` is stored in every filter, so it must be LevelDB's
    /// `clamp(static_cast<size_t>(bits_per_key * 0.69), 1, 30)` (in double) and the f32 version
    /// this crate used before. The integer formula agrees with both: below 44 bits per key no
    /// product is within rounding error of an integer, and from 44 on all three clamp to 30.
    // The casts reproduce LevelDB's (and the old) floating-point computation to compare against.
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    #[test]
    fn test_filter_bloom_k_matches_leveldb() {
        assert_eq!(BloomPolicy::new(10).k, 6);
        // 100 * 0.69 is 68.99999999999999 in double; that and 69 both clamp to 30.
        assert_eq!(BloomPolicy::new(100).k, 30);

        let edge_cases = [u32::MAX - 1, u32::MAX];
        for bits_per_key in (0..=100_000).chain(edge_cases) {
            let leveldb = ((f64::from(bits_per_key) * 0.69) as u64).clamp(1, 30);
            let old_f32 = ((bits_per_key as f32 * 0.69) as u32).clamp(1, 30);
            let k = BloomPolicy::new(bits_per_key).k;
            assert_eq!(u64::from(k), leveldb, "bits_per_key={bits_per_key}");
            assert_eq!(u32::from(k), old_f32, "bits_per_key={bits_per_key}");
        }
    }
}
