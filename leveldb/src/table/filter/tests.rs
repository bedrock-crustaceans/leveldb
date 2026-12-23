use super::*;
use crate::util::key_types::LookupKey;
use crate::util::types::SequenceNumber;

const SAMPLE_KEYS: [&[u8]; 5] = [
    b"alpha-001",
    b"alpha-002",
    b"zz9",
    b"0123456789abcdef",
    b"k",
];

fn bloom_filter(bits_per_key: u32, keys: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    BloomPolicy::new(bits_per_key).build_filter(keys, &mut out);
    out
}

fn counter_keys(count: u32) -> Vec<[u8; 4]> {
    (0..count).map(u32::to_le_bytes).collect()
}

fn as_slices(keys: &[[u8; 4]]) -> Vec<&[u8]> {
    keys.iter().map(<[u8; 4]>::as_slice).collect()
}

fn false_positives(policy: &BloomPolicy, filter: &[u8]) -> f64 {
    let probes = 10_000u32;
    let hits = (0..probes)
        .map(|i| (i + 1_000_000_000).to_le_bytes())
        .filter(|probe| policy.may_contain(probe, filter))
        .count();
    f64::from(u32::try_from(hits).unwrap()) / f64::from(probes)
}

#[test]
fn internal_policy_tolerates_keys_shorter_than_a_trailer() {
    let policy = InternalFilterPolicy::new(Arc::new(BloomPolicy::new(12)));
    let full = [b"owner".as_slice(), &[0; 8]].concat();
    let mut filter = Vec::new();
    policy.build_filter(&[b"ab", b"", &full], &mut filter);
    for key in [full.as_slice(), b"ab"] {
        assert!(policy.may_contain(key, &filter));
    }
}

#[test]
fn internal_policy_filter_equals_user_key_filter() {
    let internal = InternalFilterPolicy::new(Arc::new(BloomPolicy::new(12)));
    let lookups: Vec<LookupKey> = SAMPLE_KEYS
        .iter()
        .map(|k| LookupKey::new(*k, SequenceNumber::of(77)))
        .collect();
    let encoded: Vec<&[u8]> = lookups
        .iter()
        .map(|l| l.internal_key().as_bytes())
        .collect();
    let mut wrapped = Vec::new();
    internal.build_filter(&encoded, &mut wrapped);
    assert_eq!(wrapped, bloom_filter(12, &SAMPLE_KEYS));
    for lookup in &lookups {
        assert!(internal.may_contain(lookup.internal_key().as_bytes(), &wrapped));
    }
}

#[test]
fn bloom_golden_bytes_and_membership() {
    let filter = bloom_filter(12, &SAMPLE_KEYS);
    assert_eq!(filter, vec![202, 16, 147, 189, 93, 221, 157, 248, 8]);
    let policy = BloomPolicy::new(12);
    for key in SAMPLE_KEYS {
        assert!(policy.may_contain(key, &filter));
    }
}

#[test]
fn bloom_create_filter_appends_to_destination() {
    let mut dst = b"header".to_vec();
    BloomPolicy::new(12).build_filter(&SAMPLE_KEYS, &mut dst);
    assert_eq!(&dst[..6], b"header");
    assert_eq!(&dst[6..], bloom_filter(12, &SAMPLE_KEYS).as_slice());
}

#[test]
fn bloom_empty_and_tiny_filters() {
    let policy = BloomPolicy::new(10);
    let empty = bloom_filter(10, &[]);
    for probe in [b"left".as_slice(), b"right", b""] {
        assert!(!policy.may_contain(probe, &empty));
    }

    let tiny = bloom_filter(10, &[b"north", b"south"]);
    assert!(policy.may_contain(b"north", &tiny));
    assert!(policy.may_contain(b"south", &tiny));
    for absent in [b"east".as_slice(), b"west", b"n"] {
        assert!(!policy.may_contain(absent, &tiny));
    }
}

#[test]
fn bloom_quality_across_key_counts() {
    let policy = BloomPolicy::new(10);
    let counts = std::iter::successors(Some(1u32), |&n| {
        let step = match n {
            0..=9 => 1,
            10..=99 => 10,
            100..=999 => 100,
            _ => 1000,
        };
        Some(n + step).filter(|next| *next <= 10_000)
    });

    let (mut good, mut mediocre) = (0u32, 0u32);
    for count in counts {
        let owned = counter_keys(count);
        let filter = bloom_filter(10, &as_slices(&owned));
        assert!(
            filter.len() <= count as usize * 10 / 8 + 40,
            "filter too large for {count} keys"
        );
        for (i, key) in owned.iter().enumerate() {
            assert!(policy.may_contain(key, &filter), "count={count} index={i}");
        }
        let rate = false_positives(&policy, &filter);
        assert!(rate <= 0.02, "count={count} rate={rate}");
        if rate > 0.0125 {
            mediocre += 1;
        } else {
            good += 1;
        }
    }
    assert!(mediocre * 5 <= good, "good={good} mediocre={mediocre}");
}

#[test]
fn bloom_hash_known_values() {
    let cases: [(&[u8], u32); 5] = [
        (b"", 0xbc9f_1d34),
        (&[0x41], 0x53d9_ab6b),
        (&[0xc3, 0xa9], 0xef2e_8ea0),
        (&[0xe2, 0x82, 0xac], 0xfc32_d241),
        (&[0xf0, 0x9f, 0x92, 0xa9, 0x31], 0xbb32_ef86),
    ];
    for (input, expected) in cases {
        assert_eq!(BloomPolicy::bloom_hash(input), expected, "input={input:x?}");
    }
}

#[test]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn bloom_probe_count_is_stored_in_last_byte() {
    let stored = |bits_per_key: u32| *bloom_filter(bits_per_key, &[]).last().unwrap();
    assert_eq!(stored(10), 6);
    assert_eq!(stored(100), 30);
    for bits_per_key in (0..=100_000u32).chain([u32::MAX - 1, u32::MAX]) {
        let expected = ((f64::from(bits_per_key) * 0.69) as u64).clamp(1, 30);
        assert_eq!(
            u64::from(stored(bits_per_key)),
            expected,
            "bits_per_key={bits_per_key}"
        );
    }
}

#[test]
fn a_huge_number_of_bits_per_key_is_limited() {
    assert_eq!(bloom_filter(u32::MAX, &[b"a".as_slice(); 8]).len(), 101);
}
