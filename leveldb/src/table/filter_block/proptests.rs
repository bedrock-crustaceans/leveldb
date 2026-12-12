use super::*;
use crate::table::filter::BloomPolicy;
use proptest::prelude::*;
use std::sync::Arc;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn filter_block_arbitrary_bytes_no_panic(
        data in proptest::collection::vec(any::<u8>(), 0..512),
        key in proptest::collection::vec(any::<u8>(), 0..64),
        blk_offset in 0u64..100_000,
    ) {
        let reader = FilterBlockReader::new_owned(
            Arc::new(BloomPolicy::new(10)),
            data,
        );
        let _ = reader.may_contain(blk_offset, &key);
    }
}
