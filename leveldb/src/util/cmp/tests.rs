use super::*;
use crate::util::types::SequenceNumber;
use key_types::LookupKey;

#[test]
fn test_cmp_defaultcmp_shortest_sep() {
    assert_eq!(
        DefaultCmp.find_shortest_sep("abcd".as_bytes(), "abcf".as_bytes()),
        "abce".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_shortest_sep("abc".as_bytes(), "acd".as_bytes()),
        "abc".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_shortest_sep("abcdefghi".as_bytes(), "abcffghi".as_bytes()),
        "abce".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_shortest_sep("a".as_bytes(), "a".as_bytes()),
        "a".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_shortest_sep("a".as_bytes(), "b".as_bytes()),
        "a".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_shortest_sep("abc".as_bytes(), "zzz".as_bytes()),
        "b".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_shortest_sep("yyy".as_bytes(), "z".as_bytes()),
        "yyy".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_shortest_sep("".as_bytes(), "".as_bytes()),
        "".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_shortest_sep("".as_bytes(), "abc".as_bytes()),
        "".as_bytes()
    );
}

#[test]
fn test_cmp_defaultcmp_shortest_sep_returns_a_without_a_shorter_separator() {
    let cases: [(&[u8], &[u8]); 4] = [
        (b"abc", &[b'a', b'b', b'c', 0]),
        (b"abc", b"abd"),
        (&[0xff, 0xff], &[0xff, 0xff, 1]),
        (b"a", b"b"),
    ];
    for (a, b) in cases {
        assert_eq!(DefaultCmp.find_shortest_sep(a, b), a);
    }
}

#[test]
fn test_cmp_defaultcmp_shortest_sep_property() {
    let mut state = 0x2545_f491_u32;
    let mut next = move |bound: usize| {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state as usize % bound
    };
    let alphabet = [0u8, 1, 0x7f, 0xfe, 0xff];
    for _ in 0..20_000 {
        let mut random_key = || -> Vec<u8> {
            let len = next(6);
            (0..len).map(|_| alphabet[next(alphabet.len())]).collect()
        };
        let mut a = random_key();
        let mut b = random_key();
        if a > b {
            std::mem::swap(&mut a, &mut b);
        }
        let sep = DefaultCmp.find_shortest_sep(&a, &b);
        assert!(sep >= a, "sep {sep:?} below a {a:?}");
        assert!(sep.len() <= a.len(), "sep {sep:?} longer than a {a:?}");
        assert!(sep < b || sep == a, "sep {sep:?} not below b {b:?}");
    }
}

#[test]
fn test_cmp_defaultcmp_short_succ() {
    assert_eq!(
        DefaultCmp.find_short_succ("abcd".as_bytes()),
        "b".as_bytes()
    );
    assert_eq!(
        DefaultCmp.find_short_succ("zzzz".as_bytes()),
        "{".as_bytes()
    );
    assert_eq!(DefaultCmp.find_short_succ(&[]), &[] as &[u8]);
    assert_eq!(
        DefaultCmp.find_short_succ(&[0xff, 0xff, 0xff]),
        &[0xff, 0xff, 0xff]
    );
}

#[test]
fn test_cmp_internalkeycmp_shortest_sep() {
    let cmp = InternalKeyCmp(Comparator::Bytewise);
    let ikey = |k: &str, seq| {
        LookupKey::new(k.as_bytes(), SequenceNumber::of(seq))
            .internal_key()
            .as_bytes()
            .to_vec()
    };

    assert_eq!(
        cmp.find_shortest_sep(&ikey("abc", 1), &ikey("zzz", 2)),
        ikey("b", types::SequenceNumber::MAX.get())
    );

    for (a, b) in [
        ("abcd", "abcf"),
        ("abcd", "abce"),
        ("abc", "acd"),
        ("abc", "abe"),
        ("b", "f"),
        ("", ""),
        ("abc", "abc"),
    ] {
        assert_eq!(cmp.find_shortest_sep(&ikey(a, 5), &ikey(b, 2)), ikey(a, 5));
    }
}

#[test]
fn test_cmp_internalkeycmp_id() {
    assert_eq!(
        InternalKeyCmp(Comparator::Bytewise).id(),
        "leveldb.InternalKeyComparator"
    );
}

#[test]
fn test_cmp_internalkeycmp() {
    let cmp = InternalKeyCmp(Comparator::Bytewise);
    let newer_abc = LookupKey::new("abc".as_bytes(), SequenceNumber::of(2))
        .internal_key()
        .as_bytes()
        .to_vec();
    let older_abc = LookupKey::new("abc".as_bytes(), SequenceNumber::of(1))
        .internal_key()
        .as_bytes()
        .to_vec();
    let abd = LookupKey::new("abd".as_bytes(), SequenceNumber::of(3))
        .internal_key()
        .as_bytes()
        .to_vec();
    let xyy = UserKey::from_bytes(b"xyy");
    let xyz = UserKey::from_bytes(b"xyz");

    assert_eq!(Ordering::Less, cmp.cmp(&newer_abc, &older_abc));
    assert_eq!(Ordering::Equal, cmp.cmp(&newer_abc, &newer_abc));
    assert_eq!(Ordering::Greater, cmp.cmp(&older_abc, &newer_abc));
    assert_eq!(Ordering::Less, cmp.cmp(&newer_abc, &abd));
    assert_eq!(Ordering::Less, cmp.user_compare(xyy, xyz));
    assert_eq!(Ordering::Greater, cmp.user_compare(xyz, xyy));
}

#[test]
fn test_cpp_port_internal_key_short_separator() {
    use crate::util::key_types::ValueType;

    fn ikey(key: &str, seq: u64, vt: ValueType) -> Vec<u8> {
        LookupKey::new_full(key.as_bytes(), SequenceNumber::of(seq), vt)
            .internal_key()
            .as_bytes()
            .to_vec()
    }

    let cmp = InternalKeyCmp(Comparator::Bytewise);

    assert_eq!(
        ikey("foo", 100, ValueType::TypeValue),
        cmp.find_shortest_sep(
            &ikey("foo", 100, ValueType::TypeValue),
            &ikey("foo", 99, ValueType::TypeValue)
        )
    );
    assert_eq!(
        ikey("foo", 100, ValueType::TypeValue),
        cmp.find_shortest_sep(
            &ikey("foo", 100, ValueType::TypeValue),
            &ikey("foo", 101, ValueType::TypeValue)
        )
    );
    assert_eq!(
        ikey("foo", 100, ValueType::TypeValue),
        cmp.find_shortest_sep(
            &ikey("foo", 100, ValueType::TypeValue),
            &ikey("foo", 100, ValueType::TypeValue)
        )
    );
    assert_eq!(
        ikey("foo", 100, ValueType::TypeValue),
        cmp.find_shortest_sep(
            &ikey("foo", 100, ValueType::TypeValue),
            &ikey("foo", 100, ValueType::TypeDeletion)
        )
    );

    assert_eq!(
        ikey("foo", 100, ValueType::TypeValue),
        cmp.find_shortest_sep(
            &ikey("foo", 100, ValueType::TypeValue),
            &ikey("bar", 99, ValueType::TypeValue)
        )
    );

    assert_eq!(
        ikey("g", types::SequenceNumber::MAX.get(), ValueType::TypeValue),
        cmp.find_shortest_sep(
            &ikey("foo", 100, ValueType::TypeValue),
            &ikey("hello", 200, ValueType::TypeValue)
        )
    );

    assert_eq!(
        ikey("foo", 100, ValueType::TypeValue),
        cmp.find_shortest_sep(
            &ikey("foo", 100, ValueType::TypeValue),
            &ikey("foobar", 200, ValueType::TypeValue)
        )
    );

    assert_eq!(
        ikey("foobar", 100, ValueType::TypeValue),
        cmp.find_shortest_sep(
            &ikey("foobar", 100, ValueType::TypeValue),
            &ikey("foo", 200, ValueType::TypeValue)
        )
    );
}

#[test]
fn test_cpp_port_internal_key_shortest_successor() {
    use crate::util::key_types::ValueType;

    fn ikey(key: &str, seq: u64, vt: ValueType) -> Vec<u8> {
        LookupKey::new_full(key.as_bytes(), SequenceNumber::of(seq), vt)
            .internal_key()
            .as_bytes()
            .to_vec()
    }

    let cmp = InternalKeyCmp(Comparator::Bytewise);

    assert_eq!(
        ikey("g", types::SequenceNumber::MAX.get(), ValueType::TypeValue),
        cmp.find_short_succ(&ikey("foo", 100, ValueType::TypeValue))
    );
    let ff_ff = LookupKey::new_full(
        &[0xffu8, 0xff],
        SequenceNumber::of(100),
        ValueType::TypeValue,
    )
    .internal_key()
    .as_bytes()
    .to_vec();
    assert_eq!(ff_ff, cmp.find_short_succ(&ff_ff));
}
