use super::test_util::read_records;
use super::*;
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn arbitrary_bytes_always_terminate(
        noise in proptest::collection::vec(any::<u8>(), 0..2048),
        checksums in any::<bool>(),
    ) {
        read_records(&noise, checksums);
    }

    #[test]
    fn written_records_read_back(
        records in proptest::collection::vec(
            proptest::collection::vec(any::<u8>(), 0..256),
            0..20,
        ),
    ) {
        let mut writer = LogWriter::new();
        for record in &records {
            writer.add_record(record);
        }
        prop_assert_eq!(read_records(&writer.take_buffered(), true), records);
    }
}
