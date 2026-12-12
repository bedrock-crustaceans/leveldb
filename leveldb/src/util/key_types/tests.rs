use super::*;

fn seq(n: u64) -> SequenceNumber {
    SequenceNumber::of(n)
}

#[test]
fn internal_key_fixed_bytes() {
    let key = InternalKeyBuf::new(b"xyabxy", seq(97), ValueType::Value);
    assert_eq!(key.as_key().as_bytes(), b"xyabxy\x01a\0\0\0\0\0\0");
    let del = InternalKeyBuf::new(b"k", seq(0x0102), ValueType::Deletion);
    assert_eq!(del.as_key().as_bytes(), b"k\x00\x02\x01\0\0\0\0\0");
}

#[test]
fn lookup_key_is_a_tagged_user_key() {
    let lk = LookupKey::new("abcde", seq(123));
    assert_eq!(lk.user_key().as_bytes(), b"abcde");
    assert_eq!(lk.internal_key().len(), 13);
    assert_eq!(lk.internal_key().value_type(), Some(ValueType::Value));
    assert_eq!(lk.internal_key().seq(), Some(seq(123)));
}

#[test]
fn max_tag_appended() {
    let key = with_max_tag(b"ab".to_vec());
    let parsed = InternalKey::from_bytes(&key).parse().unwrap();
    assert_eq!(parsed.seq, SequenceNumber::MAX);
    assert_eq!(parsed.value_type, ValueType::Value);
    assert_eq!(parsed.user_key.as_bytes(), b"ab");
    assert_eq!(&key[2..], &[1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
}

#[test]
fn debug_format() {
    let key = LookupKey::with_type(b"a\0~\x7f", seq(7), ValueType::Deletion);
    assert_eq!(
        debug_internal_key(key.internal_key()),
        "'a\\x00~\\x7f' @ 7 : 0"
    );
    assert_eq!(
        debug_internal_key(InternalKey::from_bytes(b"ab\n")),
        "(bad)ab\\x0a"
    );
    let mut raw = LookupKey::new(b"a", seq(7))
        .internal_key()
        .as_bytes()
        .to_vec();
    raw[1] = 2;
    assert_eq!(
        debug_internal_key(InternalKey::from_bytes(&raw)),
        "(bad)a\\x02\\x07\\x00\\x00\\x00\\x00\\x00\\x00"
    );
}

#[test]
fn tag_layout() {
    let tag = Tag::new(seq(5), ValueType::Value);
    assert_eq!(tag.raw(), 0x501);
    assert_eq!(tag.seq(), seq(5));
    assert_eq!(tag.value_type(), Some(ValueType::Value));
    for (raw, expected) in [
        (0x500, Some(ValueType::Deletion)),
        (0x502, None),
        (0x5ff, None),
    ] {
        assert_eq!(Tag::from_raw(raw).value_type(), expected);
        assert_eq!(Tag::from_raw(raw).seq(), seq(5));
    }
}

#[test]
fn parse_reports_corruption() {
    let good = LookupKey::with_type(b"ab", seq(7), ValueType::Deletion);
    let parsed = good.internal_key().parse().unwrap();
    assert_eq!(parsed.user_key.as_bytes(), b"ab");
    assert_eq!(parsed.seq, seq(7));
    assert_eq!(parsed.value_type, ValueType::Deletion);

    let mut bad_type = good.internal_key().as_bytes().to_vec();
    bad_type[2] = 0x42;
    let bad_type = InternalKey::from_bytes(&bad_type);
    assert_eq!(bad_type.parse().unwrap_err().kind(), ErrorKind::Corruption);
    assert_eq!(bad_type.value_type(), None);
    assert_eq!(bad_type.seq(), Some(seq(7)));
    assert_eq!(bad_type.user_key().as_bytes(), b"ab");

    let short = InternalKey::from_bytes(&[1, 2, 3]);
    assert_eq!(short.parse().unwrap_err().kind(), ErrorKind::Corruption);
    assert_eq!(short.tag(), None);
    assert_eq!(short.user_key().as_bytes(), b"");
}

#[test]
fn sequence_number_bounds() {
    let max = SequenceNumber::MAX.get();
    assert_eq!(SequenceNumber::new(max), Some(SequenceNumber::MAX));
    assert_eq!(SequenceNumber::new(max + 1), None);
    assert_eq!(SequenceNumber::MAX.checked_add(1), None);
    assert_eq!(seq(max - 1).checked_add(1), Some(SequenceNumber::MAX));
    let packed = InternalKeyBuf::new("k", SequenceNumber::MAX, ValueType::Value);
    assert_eq!(packed.as_key().seq(), Some(SequenceNumber::MAX));
}

#[test]
fn ordering_is_user_key_then_newest_first() {
    let key = |u: &str, n| InternalKeyBuf::new(u, seq(n), ValueType::Value);
    let (a5, a9, b1) = (key("a", 5), key("a", 9), key("b", 1));
    let cmp = |x: &InternalKeyBuf, y: &InternalKeyBuf| {
        compare_internal_keys(
            &crate::util::cmp::BytewiseComparator,
            x.as_key(),
            y.as_key(),
        )
    };
    assert_eq!(cmp(&a9, &a5), Ordering::Less);
    assert_eq!(cmp(&a5, &b1), Ordering::Less);
    assert_eq!(cmp(&a5, &a5), Ordering::Equal);
    let short = InternalKeyBuf::from_vec(vec![0xff]);
    assert_eq!(cmp(&short, &a5), Ordering::Less);
    assert_eq!(cmp(&a5, &short), Ordering::Greater);
}
