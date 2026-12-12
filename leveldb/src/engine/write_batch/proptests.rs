use super::*;
use crate::options;
use proptest::prelude::*;

type Op = (Vec<u8>, Option<Vec<u8>>);

fn ops() -> impl Strategy<Value = Vec<Op>> {
    let bytes = || proptest::collection::vec(any::<u8>(), 0..64);
    proptest::collection::vec((bytes(), proptest::option::of(bytes())), 0..30)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn arbitrary_bytes_are_handled(noise in proptest::collection::vec(any::<u8>(), 0..512)) {
        let mut batch = WriteBatch::new();
        let _ = batch.set_contents(&noise);
        let _ = (batch.count(), batch.sequence());
        batch.records().for_each(drop);
        let mut memtable = MemTable::new(options::for_test().cmp);
        let _ = batch.insert_into_memtable(SequenceNumber::of(1), &mut memtable);
        batch.put(b"k", b"v");
        batch.delete(b"k");
    }

    #[test]
    fn encoded_batches_decode_to_their_ops(ops in ops()) {
        let mut batch = WriteBatch::new();
        for (key, value) in &ops {
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            }
        }
        let reread = WriteBatch::from_bytes(&batch.encode(SequenceNumber::of(42))).unwrap();
        prop_assert_eq!(reread.count() as usize, ops.len());
        prop_assert_eq!(reread.sequence().unwrap(), SequenceNumber::of(42));
        let decoded: Vec<Op> = reread
            .records()
            .map(|record| {
                let (key, value) = record.unwrap();
                (key.to_vec(), value.map(<[u8]>::to_vec))
            })
            .collect();
        prop_assert_eq!(decoded, ops);
    }
}
