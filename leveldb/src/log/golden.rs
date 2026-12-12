use super::*;
use std::fmt::Write;

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add(u8::try_from(i % 251).unwrap_or(0)))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

fn fingerprint(bytes: &[u8]) -> (usize, u32) {
    (bytes.len(), crc::crc32(bytes))
}

fn written(records: &[Vec<u8>], offset: usize) -> Vec<u8> {
    let mut writer = LogWriter::new_with_off(offset);
    for record in records {
        writer.add_record(record);
    }
    writer.take_buffered()
}

#[test]
fn golden_small_records_bytes() {
    let bytes = written(&[b"foo".to_vec(), b"".to_vec(), b"bar".to_vec()], 0);
    assert_eq!(
        hex(&bytes),
        "dd5fb37a030001666f6f052b2843000001baeaec44030001626172"
    );
}

#[test]
fn golden_spanning_records_fingerprint() {
    let records = [
        pattern(10, 1),
        pattern(BLOCK_SIZE - 2 * HEADER_SIZE - 10, 2),
        pattern(BLOCK_SIZE * 2 + 5, 3),
        pattern(0, 4),
        pattern(BLOCK_SIZE - HEADER_SIZE - 3, 5),
        pattern(1, 6),
        pattern(70_000, 7),
    ];
    assert_eq!(fingerprint(&written(&records, 0)), (201_138, 1_563_670_358));
}

#[test]
fn golden_trailer_padding_bytes() {
    let first = pattern(BLOCK_SIZE - HEADER_SIZE - 6, 9);
    let bytes = written(&[first, b"tail".to_vec()], 0);
    assert_eq!(bytes.len(), BLOCK_SIZE + HEADER_SIZE + 4);
    assert_eq!(hex(&bytes[BLOCK_SIZE - 6..BLOCK_SIZE]), "000000000000");
    assert_eq!(hex(&bytes[BLOCK_SIZE..]), "aa4f69d60400017461696c");
}

#[test]
fn golden_append_offset_bytes() {
    let bytes = written(&[b"abc".to_vec()], BLOCK_SIZE - 9);
    assert_eq!(hex(&bytes), "6964a9010200026162d285b48f01000463");
}

#[test]
fn golden_fragment_types() {
    let bytes = written(&[pattern(BLOCK_SIZE * 2, 11)], 0);
    let types: Vec<u8> = (0..bytes.len())
        .step_by(BLOCK_SIZE)
        .map(|at| bytes[at + 6])
        .collect();
    assert_eq!(types, [2, 3, 4]);
}
