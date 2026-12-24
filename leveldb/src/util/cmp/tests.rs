use super::*;
use crate::util::key_types::{InternalKeyBuf, ValueType};
use crate::util::types::SequenceNumber;

fn ikey(user: &str, seq: u64, kind: ValueType) -> Vec<u8> {
    InternalKeyBuf::new(user, SequenceNumber::of(seq), kind)
        .as_key()
        .as_bytes()
        .to_vec()
}

fn value_key(user: &str, seq: u64) -> Vec<u8> {
    ikey(user, seq, ValueType::Value)
}

fn max_key(user: &str) -> Vec<u8> {
    ikey(user, SequenceNumber::MAX.get(), ValueType::Value)
}

#[test]
fn separator_shortens_when_a_gap_exists() {
    let cases: [(&[u8], &[u8], &[u8]); 7] = [
        (b"abcd", b"abcf", b"abce"),
        (b"abcdefghi", b"abcffghi", b"abce"),
        (b"abc", b"zzz", b"b"),
        (b"abc", b"acd", b"abc"),
        (b"a", b"b", b"a"),
        (b"yyy", b"z", b"yyy"),
        (b"", b"abc", b""),
    ];
    for (from, to, expected) in cases {
        assert_eq!(BytewiseComparator.separator(from, to), expected);
    }
}

#[test]
fn separator_keeps_from_when_inputs_are_adjacent_or_equal() {
    let cases: [(&[u8], &[u8]); 5] = [
        (b"abc", b"abc\0"),
        (b"abc", b"abd"),
        (&[0xff, 0xff], &[0xff, 0xff, 1]),
        (b"a", b"a"),
        (b"", b""),
    ];
    for (from, to) in cases {
        assert_eq!(BytewiseComparator.separator(from, to), from);
    }
}

#[test]
fn separator_properties_hold_on_random_keys() {
    let mut state = 0x2545_f491_u32;
    let mut roll = move |bound: usize| {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state as usize % bound
    };
    let alphabet = [0u8, 1, 0x7f, 0xfe, 0xff];
    for _ in 0..20_000 {
        let mut key = || -> Vec<u8> {
            let len = roll(6);
            (0..len).map(|_| alphabet[roll(alphabet.len())]).collect()
        };
        let (mut a, mut b) = (key(), key());
        if a > b {
            std::mem::swap(&mut a, &mut b);
        }
        let sep = BytewiseComparator.separator(&a, &b);
        assert!(sep >= a && sep.len() <= a.len());
        assert!(sep < b || sep == a);
        let succ = BytewiseComparator.successor(&a);
        assert!(succ >= a && succ.len() <= a.len());
    }
}

#[test]
fn successor_bumps_the_first_non_ff_byte() {
    let cases: [(&[u8], &[u8]); 5] = [
        (b"abcd", b"b"),
        (b"zzzz", b"{"),
        (&[0xff, 0x01, 0x02], &[0xff, 0x02]),
        (&[], &[]),
        (&[0xff, 0xff], &[0xff, 0xff]),
    ];
    for (key, expected) in cases {
        assert_eq!(BytewiseComparator.successor(key), expected);
    }
}

#[test]
fn prefix_upper_bounds() {
    let upper = |p: &[u8]| BytewiseComparator.prefix_bound(p);
    assert_eq!(upper(b"ab"), Some(Bound::Excluded(b"ac".to_vec())));
    assert_eq!(
        upper(&[b'a', 0xff, 0xff]),
        Some(Bound::Excluded(b"b".to_vec()))
    );
    assert_eq!(upper(&[0xff]), Some(Bound::Unbounded));
    assert_eq!(upper(&[]), Some(Bound::Unbounded));
    assert!(KeyOrder::InternalBytewise.prefix_bound(b"a").is_none());
}

#[test]
fn internal_order_is_user_key_then_newest_first() {
    let cmp = InternalKeyComparator(KeyOrder::Bytewise);
    let (new, old, next) = (
        value_key("abc", 2),
        value_key("abc", 1),
        value_key("abd", 3),
    );
    assert_eq!(cmp.compare(&new, &old), Ordering::Less);
    assert_eq!(cmp.compare(&old, &new), Ordering::Greater);
    assert_eq!(cmp.compare(&new, &new), Ordering::Equal);
    assert_eq!(cmp.compare(&new, &next), Ordering::Less);
    let (low, high) = (UserKey::from(b"xyy"), UserKey::from(b"xyz"));
    assert_eq!(cmp.compare_user_keys(low, high), Ordering::Less);
    assert_eq!(cmp.compare_user_keys(high, low), Ordering::Greater);
    assert_eq!(cmp.name(), "leveldb.InternalKeyComparator");
}

#[test]
fn internal_separator() {
    let cmp = InternalKeyComparator(KeyOrder::Bytewise);
    assert_eq!(
        cmp.separator(&value_key("abc", 1), &value_key("zzz", 2)),
        max_key("b")
    );
    assert_eq!(
        cmp.separator(&value_key("foo", 100), &value_key("hello", 200)),
        max_key("g")
    );
    let unchanged = [
        ("abcd", "abcf"),
        ("abc", "acd"),
        ("b", "f"),
        ("", ""),
        ("abc", "abc"),
        ("foo", "foobar"),
        ("foobar", "foo"),
        ("foo", "bar"),
    ];
    for (a, b) in unchanged {
        let from = value_key(a, 100);
        assert_eq!(cmp.separator(&from, &value_key(b, 99)), from);
    }
    for kind in [ValueType::Value, ValueType::Deletion] {
        let from = value_key("foo", 100);
        assert_eq!(cmp.separator(&from, &ikey("foo", 100, kind)), from);
    }
}

#[test]
fn internal_successor() {
    let cmp = InternalKeyComparator(KeyOrder::Bytewise);
    assert_eq!(cmp.successor(&value_key("foo", 100)), max_key("g"));
    let all_ff = InternalKeyBuf::new(&[0xffu8, 0xff], SequenceNumber::of(100), ValueType::Value);
    let all_ff = all_ff.as_key().as_bytes();
    assert_eq!(cmp.successor(all_ff), all_ff);
}

#[test]
fn comparator_dispatch_matches_the_wrapped_order() {
    struct Reverse;
    impl Comparator for Reverse {
        fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
            b.cmp(a)
        }
        fn name(&self) -> &'static str {
            "test.Reverse"
        }
    }

    let bytewise = KeyOrder::new(BytewiseComparator);
    assert!(matches!(bytewise, KeyOrder::Bytewise));
    assert!(matches!(
        KeyOrder::internal(bytewise.clone()),
        KeyOrder::InternalBytewise
    ));

    let custom = KeyOrder::new(Reverse);
    assert_eq!(custom.name(), "test.Reverse");
    assert_eq!(custom.compare(b"a", b"b"), Ordering::Greater);
    assert!(custom.prefix_bound(b"a").is_none());

    let internal = KeyOrder::internal(custom);
    assert_eq!(internal.name(), "leveldb.InternalKeyComparator");
    assert_eq!(
        internal.compare(&value_key("a", 1), &value_key("b", 1)),
        Ordering::Greater
    );
    let plain = KeyOrder::internal(bytewise);
    assert_eq!(
        plain.compare(&value_key("a", 1), &value_key("b", 1)),
        Ordering::Less
    );
}

#[test]
fn a_user_separator_is_only_asked_about_keys_in_order() {
    struct Descending;
    impl Comparator for Descending {
        fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
            b.cmp(a)
        }

        fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
            assert_eq!(self.compare(from, to), Ordering::Less);
            from.to_vec()
        }

        fn name(&self) -> &'static str {
            "descending"
        }
    }
    let cmp = InternalKeyComparator(KeyOrder::new(Descending));
    let newer = value_key("k", 2);
    assert_eq!(cmp.separator(&newer, &value_key("k", 1)), newer);
}
