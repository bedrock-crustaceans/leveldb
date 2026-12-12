use super::*;
use std::fmt::Write;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

#[test]
fn golden_empty_batch() {
    let batch = WriteBatch::new();
    assert_eq!(hex(batch.as_bytes()), "000000000000000000000000");
}

#[test]
fn golden_mixed_batch() {
    let mut batch = WriteBatch::new();
    batch.put(b"abc", b"def");
    batch.delete(b"gone");
    batch.put(b"", b"");
    batch.set_sequence(SequenceNumber::of(0x0102_0304_0506));
    assert_eq!(
        hex(batch.as_bytes()),
        "0605040302010000030000000103616263036465660004676f6e65010000"
    );
}

#[test]
fn golden_wide_varint_lengths() {
    let mut batch = WriteBatch::new();
    batch.put(&[7; 200], &[9; 300]);
    batch.set_sequence(SequenceNumber::of(5));
    let bytes = batch.as_bytes();
    assert_eq!(bytes.len(), 12 + 1 + 2 + 200 + 2 + 300);
    assert_eq!(hex(&bytes[..16]), "05000000000000000100000001c80107");
    assert_eq!(hex(&bytes[215..217]), "ac02");
}

#[test]
fn golden_append_batches() {
    let mut first = WriteBatch::new();
    first.put(b"a", b"1");
    let mut second = WriteBatch::new();
    second.delete(b"b");
    second.put(b"c", b"3");
    first.append(&second);
    first.set_sequence(SequenceNumber::of(9));
    assert_eq!(
        hex(first.as_bytes()),
        "09000000000000000300000001016101310001620101630133"
    );
}
