use super::*;
use crate::engine::memtable::LookupResult;
use crate::integer_encoding::VarIntWriter;
use crate::util::key_types::{InternalKey, LookupKey, ParsedInternalKey};
use crate::util::types::SequenceNumber;

fn seq(n: u64) -> SequenceNumber {
    SequenceNumber::of(n)
}

fn fresh_memtable() -> MemTable {
    MemTable::new(crate::options::for_test().cmp)
}

fn batch_of(ops: &[(&[u8], Option<&[u8]>)]) -> WriteBatch {
    let mut batch = WriteBatch::new();
    for &(key, value) in ops {
        match value {
            Some(v) => batch.put(key, v),
            None => batch.delete(key),
        }
    }
    batch
}

fn reload(bytes: &[u8], declared_count: Option<u32>) -> WriteBatch {
    let mut batch = WriteBatch::new();
    batch.set_contents(bytes).unwrap();
    if let Some(n) = declared_count {
        batch.set_count(n);
    }
    batch
}

fn assert_corrupt<T: std::fmt::Debug>(result: Result<T>) {
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Corruption);
}

fn render(batch: &WriteBatch) -> String {
    let mut table = fresh_memtable();
    let outcome = batch.insert_into_memtable(batch.sequence().unwrap(), &mut table);

    let mut parts = Vec::new();
    for (internal, value) in table.entries() {
        let ParsedInternalKey {
            user_key,
            seq,
            value_type,
        } = InternalKey::from_bytes(internal).parse().unwrap();
        let name = String::from_utf8_lossy(user_key.as_bytes());
        parts.push(match value_type {
            ValueType::TypeValue => format!("put:{name}={}#{seq}", String::from_utf8_lossy(value)),
            ValueType::TypeDeletion => format!("del:{name}#{seq}"),
        });
    }

    let mut out = parts.join(" ");
    if outcome.is_err() {
        out.push_str(" !parse");
    } else if parts.len() != batch.count() as usize {
        out.push_str(" !count");
    }
    out.trim().to_string()
}

#[test]
fn records_come_back_in_insertion_order() {
    let ops: [(&[u8], Option<&[u8]>); 4] = [
        (b"alpha", Some(b"one")),
        (b"beta", None),
        (b"gamma", Some(b"three")),
        (b"delta", None),
    ];
    let batch = batch_of(&ops);

    let read: Vec<_> = batch.records().map(|r| r.unwrap()).collect();
    assert_eq!(read.len(), ops.len());
    for (got, want) in read.iter().zip(ops.iter()) {
        assert_eq!(got.0, want.0);
        assert_eq!(got.1, want.1);
    }

    let expected_len = HEADER_SIZE
        + ops
            .iter()
            .map(|(k, v)| 1 + 1 + k.len() + v.map_or(0, |v| 1 + v.len()))
            .sum::<usize>();
    assert_eq!(batch.approximate_size(), expected_len);
    assert_eq!(batch.encode(seq(7)).len(), expected_len);
}

#[test]
fn memtable_receives_every_record() {
    let batch = batch_of(&[
        (b"a", Some(b"1")),
        (b"b", None),
        (b"c", Some(b"3")),
        (b"d", Some(b"4")),
    ]);
    assert_eq!(batch.count(), 4);

    let mut table = fresh_memtable();
    batch.insert_into_memtable(seq(10), &mut table).unwrap();
    assert_eq!(table.len(), 4);
}

#[test]
fn memtable_reports_only_newly_added_records_on_reinsert() {
    let mut batch = batch_of(&[(b"x", Some(b"1")), (b"y", None)]);
    let mut table = fresh_memtable();

    assert_eq!(batch.insert_into_memtable(seq(5), &mut table), Ok(0));

    batch.put(b"z", b"3");
    assert_eq!(batch.insert_into_memtable(seq(5), &mut table), Ok(2));
    assert_eq!(table.len(), 3);
}

#[test]
fn sequence_beyond_56_bits_is_rejected() {
    let batch = batch_of(&[(b"p", Some(b"v")), (b"q", Some(b"v"))]);

    let mut raw = batch.as_bytes().to_vec();
    raw[..8].copy_from_slice(&(1u64 << 56).to_le_bytes());
    assert_corrupt(reload(&raw, None).sequence());

    let mut table = fresh_memtable();
    assert_corrupt(batch.insert_into_memtable(SequenceNumber::MAX, &mut table));
    assert_eq!(table.len(), 1);
}

#[test]
fn short_header_is_refused_and_batch_stays_usable() {
    let mut batch = batch_of(&[(b"first", Some(b"v"))]);
    assert_corrupt(batch.set_contents(&[0u8; HEADER_SIZE - 1]));
    assert_eq!(batch.count(), 1);

    batch.put(b"second", b"w");
    batch.delete(b"first");
    assert_eq!(batch.count(), 3);

    let mut table = fresh_memtable();
    batch.insert_into_memtable(seq(1), &mut table).unwrap();
    assert_eq!(table.len(), 3);
}

#[test]
fn unknown_tag_is_corruption_and_adds_nothing_bogus() {
    let good = batch_of(&[(b"present", Some(b"yes"))]);
    let mut raw = good.encode(seq(1));
    raw.push(0xff);
    raw.write_varint(3usize).unwrap();
    raw.extend_from_slice(b"bad");
    let tampered = reload(&raw, Some(2));

    let mut table = fresh_memtable();
    assert_corrupt(tampered.insert_into_memtable(seq(1), &mut table));
    let probe = table.get(&LookupKey::new(b"bad", seq(100)));
    assert!(!matches!(probe, LookupResult::Value(_)));
}

#[test]
fn declared_count_larger_than_contents_is_corruption() {
    let mut batch = batch_of(&[(b"m", Some(b"n")), (b"o", Some(b"p"))]);
    batch.set_count(9);

    let mut table = fresh_memtable();
    assert_corrupt(batch.insert_into_memtable(seq(1), &mut table));
}

#[test]
fn oversized_length_prefix_is_corruption_not_panic() {
    let mut raw = WriteBatch::new().encode(seq(1));
    raw.push(ValueType::TypeValue as u8);
    raw.write_varint(usize::MAX).unwrap();
    raw.extend_from_slice(b"y");
    let tampered = reload(&raw, Some(1));

    let mut table = fresh_memtable();
    assert_corrupt(tampered.insert_into_memtable(seq(1), &mut table));
}

#[test]
fn truncated_final_record_is_corruption() {
    let batch = batch_of(&[(b"greeting", Some(b"earth"))]);
    let mut raw = batch.encode(seq(1));
    raw.truncate(raw.len() - 3);
    let cut = reload(&raw, None);

    let mut table = fresh_memtable();
    assert_corrupt(cut.insert_into_memtable(seq(1), &mut table));
}

#[test]
fn validate_flags_truncation_and_count_mismatch() {
    let mut batch = WriteBatch::new();
    assert!(batch.validate().is_ok());
    batch.put(b"a", b"b");
    batch.delete(b"c");
    assert!(batch.validate().is_ok());

    let raw = batch.encode(seq(1));
    let truncated = reload(&raw[..raw.len() - 1], None);
    let miscounted = reload(&raw, Some(3));
    for broken in [truncated, miscounted] {
        assert_corrupt(broken.validate());
    }
}

#[test]
fn from_bytes_accepts_valid_input_and_rejects_malformed() {
    let batch = batch_of(&[(b"left", Some(b"right")), (b"gone", None)]);
    let parsed = WriteBatch::from_bytes(batch.as_bytes()).unwrap();
    assert_eq!(parsed.as_bytes(), batch.as_bytes());
    assert_eq!(
        parsed.iter().collect::<Vec<_>>(),
        [
            BatchOp::Put {
                key: b"left",
                value: b"right"
            },
            BatchOp::Delete { key: b"gone" },
        ]
    );

    let good = batch.as_bytes();
    let mut bumped = good.to_vec();
    bumped[COUNT_OFFSET] += 1;
    let candidates: [&[u8]; 3] = [&good[..HEADER_SIZE - 1], &good[..good.len() - 1], &bumped];
    for candidate in candidates {
        assert_corrupt(WriteBatch::from_bytes(candidate));
    }
}

#[test]
fn clone_is_independent_and_debug_lists_ops() {
    let mut original = batch_of(&[(b"q", Some(b"r"))]);
    let copy = original.clone();
    original.delete(b"q");

    assert_eq!(copy.count(), 1);
    assert_eq!(original.count(), 2);
    assert_eq!(
        format!("{copy:?}"),
        "WriteBatch([Put { key: [113], value: [114] }])"
    );
}

#[test]
fn render_of_empty_batch_is_blank() {
    let batch = WriteBatch::new();
    assert_eq!(render(&batch), "");
    assert_eq!(batch.count(), 0);
}

#[test]
fn sequences_are_assigned_per_record_and_sorted_by_key() {
    let mut batch = batch_of(&[
        (b"kiwi", Some(b"green")),
        (b"fig", None),
        (b"plum", Some(b"purple")),
    ]);
    batch.set_sequence(seq(40));

    assert_eq!(batch.sequence().unwrap(), seq(40));
    assert_eq!(batch.count(), 3);
    assert_eq!(
        render(&batch),
        "del:fig#41 put:kiwi=green#40 put:plum=purple#42"
    );
}

#[test]
fn render_surfaces_parse_failure_after_valid_prefix() {
    let mut batch = batch_of(&[(b"one", Some(b"1")), (b"two", None)]);
    batch.set_sequence(seq(9));
    let bytes = batch.entries.clone();
    batch.set_contents(&bytes[..bytes.len() - 1]).unwrap();

    assert_eq!(render(&batch), "put:one=1#9 !parse");
}

#[test]
fn append_merges_records_and_renumbers_sequences() {
    let mut dest = WriteBatch::new();
    let mut src = WriteBatch::new();
    dest.set_sequence(seq(70));
    src.set_sequence(seq(80));

    dest.append(&src);
    assert_eq!(render(&dest), "");

    src.put(b"k1", b"v1");
    dest.append(&src);
    assert_eq!(render(&dest), "put:k1=v1#70");

    src.clear();
    assert_eq!(src.count(), 0);
    src.put(b"k2", b"v2");
    dest.append(&src);
    assert_eq!(render(&dest), "put:k1=v1#70 put:k2=v2#71");

    src.delete(b"k3");
    dest.append(&src);
    assert_eq!(
        render(&dest),
        "put:k1=v1#70 put:k2=v2#72 put:k2=v2#71 del:k3#73"
    );
}

#[test]
fn append_saturates_count_instead_of_overflowing() {
    let mut header = [0u8; HEADER_SIZE];
    header[COUNT_OFFSET..].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut saturated = reload(&header, None);
    let extra = batch_of(&[(b"e", Some(b"f"))]);

    saturated.append(&extra);
    assert_eq!(saturated.count(), u32::MAX);
    assert!(saturated.validate().is_err());
}

#[test]
fn approximate_size_grows_with_each_operation() {
    let mut batch = WriteBatch::new();
    let mut sizes = vec![batch.approximate_size()];

    batch.put(b"red", b"apple");
    sizes.push(batch.approximate_size());
    batch.put(b"yellow", b"banana");
    sizes.push(batch.approximate_size());
    batch.delete(b"orange");
    sizes.push(batch.approximate_size());

    assert!(sizes.windows(2).all(|w| w[0] < w[1]));
}
