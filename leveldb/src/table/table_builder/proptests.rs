use super::*;
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn footer_decode_tolerates_any_bytes(bytes in proptest::collection::vec(any::<u8>(), 0..128)) {
        let _ = Footer::decode(&bytes);
    }

    #[test]
    fn footer_survives_a_roundtrip(handles in proptest::array::uniform4(any::<u64>())) {
        let [meta_offset, meta_size, index_offset, index_size] = handles;
        let footer = Footer::new(
            BlockHandle::new(meta_offset, meta_size),
            BlockHandle::new(index_offset, index_size),
        );
        let decoded = Footer::decode(&footer.encode()).unwrap();
        assert_eq!(
            [
                decoded.meta_index.offset(),
                decoded.meta_index.size(),
                decoded.index.offset(),
                decoded.index.size()
            ],
            handles
        );
    }
}
