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
    ikey(user, seq, ValueType::TypeValue)
}

fn max_key(user: &str) -> Vec<u8> {
    ikey(user, SequenceNumber::MAX.get(), ValueType::TypeValue)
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
        assert_eq!(DefaultCmp.find_shortest_sep(from, to), expected);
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
        assert_eq!(DefaultCmp.find_shortest_sep(from, to), from);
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
        let sep = DefaultCmp.find_shortest_sep(&a, &b);
        assert!(sep >= a && sep.len() <= a.len());
        assert!(sep < b || sep == a);
        let succ = DefaultCmp.find_short_succ(&a);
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
        assert_eq!(DefaultCmp.find_short_succ(key), expected);
    }
}

#[test]
fn prefix_upper_bounds() {
    let upper = |p: &[u8]| DefaultCmp.prefix_upper(p);
    assert_eq!(upper(b"ab"), Some(Bound::Excluded(b"ac".to_vec())));
    assert_eq!(
        upper(&[b'a', 0xff, 0xff]),
        Some(Bound::Excluded(b"b".to_vec()))
    );
    assert_eq!(upper(&[0xff]), Some(Bound::Unbounded));
    assert_eq!(upper(&[]), Some(Bound::Unbounded));
    assert!(Comparator::InternalBytewise.prefix_upper(b"a").is_none());
}

#[test]
fn internal_order_is_user_key_then_newest_first() {
    let cmp = InternalKeyCmp(Comparator::Bytewise);
    let (new, old, next) = (
        value_key("abc", 2),
        value_key("abc", 1),
        value_key("abd", 3),
    );
    assert_eq!(cmp.cmp(&new, &old), Ordering::Less);
    assert_eq!(cmp.cmp(&old, &new), Ordering::Greater);
    assert_eq!(cmp.cmp(&new, &new), Ordering::Equal);
    assert_eq!(cmp.cmp(&new, &next), Ordering::Less);
    let (low, high) = (UserKey::from_bytes(b"xyy"), UserKey::from_bytes(b"xyz"));
    assert_eq!(cmp.user_compare(low, high), Ordering::Less);
    assert_eq!(cmp.user_compare(high, low), Ordering::Greater);
    assert_eq!(cmp.id(), "leveldb.InternalKeyComparator");
}

#[test]
fn internal_separator() {
    let cmp = InternalKeyCmp(Comparator::Bytewise);
    assert_eq!(
        cmp.find_shortest_sep(&value_key("abc", 1), &value_key("zzz", 2)),
        max_key("b")
    );
    assert_eq!(
        cmp.find_shortest_sep(&value_key("foo", 100), &value_key("hello", 200)),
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
        assert_eq!(cmp.find_shortest_sep(&from, &value_key(b, 99)), from);
    }
    for kind in [ValueType::TypeValue, ValueType::TypeDeletion] {
        let from = value_key("foo", 100);
        assert_eq!(cmp.find_shortest_sep(&from, &ikey("foo", 100, kind)), from);
    }
}

#[test]
fn internal_successor() {
    let cmp = InternalKeyCmp(Comparator::Bytewise);
    assert_eq!(cmp.find_short_succ(&value_key("foo", 100)), max_key("g"));
    let all_ff = InternalKeyBuf::new(
        &[0xffu8, 0xff],
        SequenceNumber::of(100),
        ValueType::TypeValue,
    );
    let all_ff = all_ff.as_key().as_bytes();
    assert_eq!(cmp.find_short_succ(all_ff), all_ff);
}

#[test]
fn comparator_dispatch_matches_the_wrapped_order() {
    struct Reverse;
    impl Cmp for Reverse {
        fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
            b.cmp(a)
        }
        fn find_shortest_sep(&self, from: &[u8], _to: &[u8]) -> Vec<u8> {
            from.to_vec()
        }
        fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
            key.to_vec()
        }
        fn id(&self) -> &'static str {
            "test.Reverse"
        }
    }

    let bytewise = Comparator::new(DefaultCmp);
    assert!(matches!(bytewise, Comparator::Bytewise));
    assert!(matches!(
        Comparator::internal(bytewise.clone()),
        Comparator::InternalBytewise
    ));

    let custom = Comparator::new(Reverse);
    assert_eq!(custom.id(), "test.Reverse");
    assert_eq!(custom.cmp(b"a", b"b"), Ordering::Greater);
    assert!(custom.prefix_upper(b"a").is_none());

    let internal = Comparator::internal(custom);
    assert_eq!(internal.id(), "leveldb.InternalKeyComparator");
    assert_eq!(
        internal.cmp(&value_key("a", 1), &value_key("b", 1)),
        Ordering::Greater
    );
    let plain = Comparator::internal(bytewise);
    assert_eq!(
        plain.cmp(&value_key("a", 1), &value_key("b", 1)),
        Ordering::Less
    );
}
