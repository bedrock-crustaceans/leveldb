use super::*;
use crate::integer_encoding::VarIntWriter;
use crate::util::types::SequenceNumber;
use std::iter::Iterator;

#[test]
fn test_write_batch() {
    let mut b = WriteBatch::new();
    let entries: [(&[u8], &[u8]); 5] = [
        (b"abc", b"def"),
        (b"123", b"456"),
        (b"xxx", b"yyy"),
        (b"zzz", b""),
        (b"010", b""),
    ];

    for &(k, v) in &entries {
        if v.is_empty() {
            b.delete(k);
        } else {
            b.put(k, v);
        }
    }

    eprintln!("{:?}", b.entries);
    assert_eq!(b.approximate_size(), 49);
    assert_eq!(b.records().count(), 5);

    let mut i = 0;

    for entry in b.records() {
        let (k, v) = entry.unwrap();
        assert_eq!(k, entries[i].0);

        match v {
            None => assert_eq!(entries[i].1.len(), 0),
            Some(v_) => assert_eq!(v_, entries[i].1),
        }

        i += 1;
    }

    assert_eq!(i, 5);
    assert_eq!(b.encode(SequenceNumber::of(1)).len(), 49);
}

fn memtable_for_test() -> MemTable {
    MemTable::new(crate::options::for_test().cmp)
}

#[test]
fn test_insert_into_memtable_happy() {
    let mut b = WriteBatch::new();
    b.put(b"key1", b"val1");
    b.delete(b"key2");
    b.put(b"key3", b"val3");
    assert_eq!(b.count(), 3);

    let mut mt = memtable_for_test();
    b.insert_into_memtable(SequenceNumber::of(10), &mut mt)
        .unwrap();
    assert_eq!(mt.len(), 3);
}

#[test]
fn test_insert_into_memtable_duplicate() {
    let mut b = WriteBatch::new();
    b.put(b"key1", b"val1");
    b.delete(b"key2");

    let mut mt = memtable_for_test();
    assert_eq!(
        b.insert_into_memtable(SequenceNumber::of(10), &mut mt),
        Ok(0)
    );
    b.put(b"key3", b"val3");
    assert_eq!(
        b.insert_into_memtable(SequenceNumber::of(10), &mut mt),
        Ok(2)
    );
    assert_eq!(mt.len(), 3);
}

#[test]
fn test_out_of_range_sequence_is_corruption() {
    let mut b = WriteBatch::new();
    b.put(b"k1", b"v");
    b.put(b"k2", b"v");

    let mut bytes = b.as_bytes().to_vec();
    bytes[..8].copy_from_slice(&(1u64 << 56).to_le_bytes());
    let mut corrupt = WriteBatch::new();
    corrupt.set_contents(&bytes).unwrap();
    assert_eq!(
        corrupt.sequence().unwrap_err().kind(),
        ErrorKind::Corruption
    );

    let mut mt = memtable_for_test();
    let r = b.insert_into_memtable(SequenceNumber::MAX, &mut mt);
    assert_eq!(r.unwrap_err().kind(), ErrorKind::Corruption);
    assert_eq!(mt.len(), 1);
}

#[test]
fn test_set_contents_rejects_short_header() {
    let mut b = WriteBatch::new();
    b.put(b"k", b"v");
    let r = b.set_contents(&[0u8; 5]);
    assert_eq!(r.unwrap_err().kind(), ErrorKind::Corruption);
    assert_eq!(b.count(), 1);

    b.put(b"k2", b"v2");
    b.delete(b"k");
    assert_eq!(b.count(), 3);
    let mut mt = memtable_for_test();
    b.insert_into_memtable(SequenceNumber::of(1), &mut mt)
        .unwrap();
    assert_eq!(mt.len(), 3);
}

#[test]
fn test_bad_tag_no_silent_deletion() {
    let mut b = WriteBatch::new();
    b.put(b"realkey", b"realval");
    {
        let raw = b.encode(SequenceNumber::of(1));
        let mut bytes = raw;
        bytes.push(0xff);
        bytes.write_varint(3usize).unwrap();
        bytes.extend_from_slice(b"bad");
        let mut b2 = WriteBatch::new();
        b2.set_contents(&bytes).unwrap();
        b2.set_count(2);

        let mut mt = memtable_for_test();
        let r = b2.insert_into_memtable(SequenceNumber::of(1), &mut mt);
        assert!(r.is_err());
        assert_eq!(r.unwrap_err().kind(), ErrorKind::Corruption);
        assert!(!matches!(
            mt.get(&crate::util::key_types::LookupKey::new(
                b"bad",
                SequenceNumber::of(100)
            )),
            crate::engine::memtable::LookupResult::Value(_)
        ));
    }
}

#[test]
fn test_wrong_count() {
    let mut b = WriteBatch::new();
    b.put(b"a", b"b");
    b.put(b"c", b"d");
    b.set_count(5);

    let mut mt = memtable_for_test();
    let r = b.insert_into_memtable(SequenceNumber::of(1), &mut mt);
    assert!(r.is_err());
    assert_eq!(r.unwrap_err().kind(), ErrorKind::Corruption);
}

#[test]
fn test_huge_length_prefix_no_panic() {
    let b = WriteBatch::new();
    let mut bytes = b.encode(SequenceNumber::of(1));
    bytes.push(ValueType::TypeValue as u8);
    bytes.write_varint(usize::MAX).unwrap();
    bytes.extend_from_slice(b"x");
    let mut b2 = WriteBatch::new();
    b2.set_contents(&bytes).unwrap();
    b2.set_count(1);

    let mut mt = memtable_for_test();
    let r = b2.insert_into_memtable(SequenceNumber::of(1), &mut mt);
    assert!(r.is_err());
    assert_eq!(r.unwrap_err().kind(), ErrorKind::Corruption);
}

#[test]
fn test_validate() {
    let mut b = WriteBatch::new();
    assert!(b.validate().is_ok());
    b.put(b"k", b"v");
    b.delete(b"d");
    assert!(b.validate().is_ok());

    let bytes = b.encode(SequenceNumber::of(1));
    let mut truncated = WriteBatch::new();
    truncated.set_contents(&bytes[..bytes.len() - 1]).unwrap();
    let mut wrong_count = WriteBatch::new();
    wrong_count.set_contents(&bytes).unwrap();
    wrong_count.set_count(3);
    for bad in [truncated, wrong_count] {
        assert_eq!(bad.validate().unwrap_err().kind(), ErrorKind::Corruption);
    }
}

#[test]
fn test_from_bytes_round_trips_and_validates() {
    let mut b = WriteBatch::new();
    b.put(b"k", b"v");
    b.delete(b"d");
    let parsed = WriteBatch::from_bytes(b.as_bytes()).unwrap();
    assert_eq!(parsed.as_bytes(), b.as_bytes());
    assert_eq!(
        parsed.iter().collect::<Vec<_>>(),
        [
            BatchOp::Put {
                key: b"k",
                value: b"v"
            },
            BatchOp::Delete { key: b"d" },
        ]
    );

    let bytes = b.as_bytes();
    let mut wrong_count = bytes.to_vec();
    wrong_count[COUNT_OFFSET] += 1;
    for bad in [&bytes[..5], &bytes[..bytes.len() - 1], &wrong_count[..]] {
        let e = WriteBatch::from_bytes(bad).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Corruption);
    }
}

#[test]
fn test_clone_and_debug() {
    let mut b = WriteBatch::new();
    b.put(b"k", b"v");
    let c = b.clone();
    b.delete(b"k");
    assert_eq!(c.count(), 1);
    assert_eq!(
        format!("{c:?}"),
        "WriteBatch([Put { key: [107], value: [118] }])"
    );
}

fn print_contents(b: &WriteBatch) -> String {
    use crate::util::key_types::{InternalKey, ParsedInternalKey};
    let mut mt = memtable_for_test();
    let insert_result = b.insert_into_memtable(b.sequence().unwrap(), &mut mt);

    let mut state = String::new();
    let mut count = 0;
    for (ikey, val) in mt.entries() {
        let ParsedInternalKey {
            user_key: ukey,
            seq,
            value_type: typ,
        } = InternalKey::from_bytes(ikey).parse().unwrap();
        match typ {
            ValueType::TypeValue => {
                state.push_str("Put(");
                state.push_str(&String::from_utf8_lossy(ukey.as_bytes()));
                state.push_str(", ");
                state.push_str(&String::from_utf8_lossy(val));
                state.push(')');
                count += 1;
            }
            ValueType::TypeDeletion => {
                state.push_str("Delete(");
                state.push_str(&String::from_utf8_lossy(ukey.as_bytes()));
                state.push(')');
                count += 1;
            }
        }
        state.push('@');
        state.push_str(&seq.to_string());
    }
    if insert_result.is_err() {
        state.push_str("ParseError()");
    } else if count != b.count() {
        state.push_str("CountMismatch()");
    }
    state
}

#[test]
fn test_cpp_port_write_batch_empty() {
    let b = WriteBatch::new();
    assert_eq!(print_contents(&b), "");
    assert_eq!(b.count(), 0);
}

#[test]
fn test_cpp_port_write_batch_multiple() {
    let mut b = WriteBatch::new();
    b.put(b"foo", b"bar");
    b.delete(b"box");
    b.put(b"baz", b"boo");
    b.set_sequence(SequenceNumber::of(100));
    assert_eq!(b.sequence().unwrap(), SequenceNumber::of(100));
    assert_eq!(b.count(), 3);
    assert_eq!(
        print_contents(&b),
        "Put(baz, boo)@102Delete(box)@101Put(foo, bar)@100"
    );
}

#[test]
fn test_cpp_port_write_batch_corruption() {
    let mut b = WriteBatch::new();
    b.put(b"foo", b"bar");
    b.delete(b"box");
    b.set_sequence(SequenceNumber::of(200));
    let contents = b.entries.clone();
    b.set_contents(&contents[0..contents.len() - 1]).unwrap();
    assert_eq!(print_contents(&b), "Put(foo, bar)@200ParseError()");
}

#[test]
fn test_cpp_port_write_batch_append() {
    let mut b1 = WriteBatch::new();
    let mut b2 = WriteBatch::new();
    b1.set_sequence(SequenceNumber::of(200));
    b2.set_sequence(SequenceNumber::of(300));

    b1.append(&b2);
    assert_eq!(print_contents(&b1), "");

    b2.put(b"a", b"va");
    b1.append(&b2);
    assert_eq!(print_contents(&b1), "Put(a, va)@200");

    b2.clear();
    b2.put(b"b", b"vb");
    b1.append(&b2);
    assert_eq!(print_contents(&b1), "Put(a, va)@200Put(b, vb)@201");

    b2.delete(b"foo");
    b1.append(&b2);
    assert_eq!(
        print_contents(&b1),
        "Put(a, va)@200Put(b, vb)@202Put(b, vb)@201Delete(foo)@203"
    );
}

#[test]
fn test_append_saturates_a_forged_count() {
    let mut header = [0u8; HEADER_SIZE];
    header[COUNT_OFFSET..].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut forged = WriteBatch::new();
    forged.set_contents(&header).unwrap();
    let mut one = WriteBatch::new();
    one.put(b"k", b"v");

    forged.append(&one);
    assert_eq!(forged.count(), u32::MAX);
    assert!(forged.validate().is_err());
}

#[test]
fn test_cpp_port_write_batch_approximate_size() {
    let mut b = WriteBatch::new();
    let empty_size = b.approximate_size();

    b.put(b"foo", b"bar");
    let one_key_size = b.approximate_size();
    assert!(empty_size < one_key_size);

    b.put(b"baz", b"boo");
    let two_keys_size = b.approximate_size();
    assert!(one_key_size < two_keys_size);

    b.delete(b"box");
    let post_delete_size = b.approximate_size();
    assert!(two_keys_size < post_delete_size);
}

#[test]
fn test_truncated_record() {
    let mut b = WriteBatch::new();
    b.put(b"hello", b"world");
    let mut bytes = b.encode(SequenceNumber::of(1));
    bytes.truncate(bytes.len() - 3);

    let mut b2 = WriteBatch::new();
    b2.set_contents(&bytes).unwrap();

    let mut mt = memtable_for_test();
    let r = b2.insert_into_memtable(SequenceNumber::of(1), &mut mt);
    assert!(r.is_err());
    assert_eq!(r.unwrap_err().kind(), ErrorKind::Corruption);
}
