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

fn create_filter() -> Vec<u8> {
    let fpol = BloomPolicy::new(BITS_PER_KEY);
    let mut filter = vec![];
    fpol.create_filter(&input_data(), &mut filter);

    assert_eq!(filter, vec![194, 148, 129, 140, 192, 196, 132, 164, 8]);
    filter
}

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

#[test]
fn test_filter_bloom_appends() {
    let mut dst = b"prefix".to_vec();
    BloomPolicy::new(BITS_PER_KEY).create_filter(&input_data(), &mut dst);
    assert_eq!(&dst[..6], b"prefix");
    assert_eq!(dst[6..], create_filter());
}

#[test]
fn test_filter_internal_keys_identical() {
    assert_eq!(create_filter(), create_internalkey_filter());
}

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

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss
)]
#[test]
fn test_filter_bloom_k_matches_leveldb() {
    assert_eq!(BloomPolicy::new(10).k, 6);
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
