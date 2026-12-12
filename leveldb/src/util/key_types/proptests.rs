use super::*;
use proptest::collection::vec;
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn arbitrary_tag_never_panics(raw in any::<u64>()) {
        let tag = Tag::from_raw(raw);
        let _ = (tag.seq(), tag.value_type());
    }

    #[test]
    fn arbitrary_bytes_never_panic(a in vec(any::<u8>(), 0..256), b in vec(any::<u8>(), 0..128)) {
        let _ = InternalKey::from_bytes(&a).parse();
        let _ = debug_internal_key(InternalKey::from_bytes(&a));
        let _ = compare_internal_keys(
            &crate::util::cmp::BytewiseComparator,
            InternalKey::from_bytes(&a),
            InternalKey::from_bytes(&b),
        );
    }

    #[test]
    fn internal_key_round_trips(
        user in vec(any::<u8>(), 0..64),
        n in 0u64..SequenceNumber::MAX.get(),
        is_value in any::<bool>(),
    ) {
        let kind = if is_value { ValueType::Value } else { ValueType::Deletion };
        let key = InternalKeyBuf::new(&user, SequenceNumber::of(n), kind);
        let parsed = key.as_key().parse().unwrap();
        prop_assert_eq!(parsed.user_key.as_bytes(), user.as_slice());
        prop_assert_eq!(parsed.value_type, kind);
        prop_assert_eq!(parsed.seq, SequenceNumber::of(n));
    }
}
