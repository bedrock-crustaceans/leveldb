use super::*;

fn encoded(handle: BlockHandle) -> Vec<u8> {
    let mut scratch = [0_u8; BlockHandle::MAX_ENCODED_LEN];
    handle.encode_to(&mut scratch).to_vec()
}

#[test]
fn known_encodings() {
    assert_eq!(encoded(BlockHandle::new(0, 0)), [0, 0]);
    assert_eq!(encoded(BlockHandle::new(127, 128)), [127, 0x80, 1]);
    assert_eq!(encoded(BlockHandle::new(300, 1)), [0xac, 2, 1]);
}

#[test]
fn roundtrip_reports_the_bytes_used() {
    for (offset, size) in [
        (0, 0),
        (1, 70_000),
        (890, 777),
        (u64::MAX, 3),
        (u64::MAX, u64::MAX),
    ] {
        let handle = BlockHandle::new(offset, size);
        let mut bytes = encoded(handle);
        let len = bytes.len();
        bytes.extend_from_slice(&[0xff; 4]);
        assert_eq!(BlockHandle::decode(&bytes), Some((handle, len)));
    }
    assert_eq!(
        encoded(BlockHandle::new(u64::MAX, u64::MAX)).len(),
        BlockHandle::MAX_ENCODED_LEN
    );
}

#[test]
fn truncated_input_is_rejected() {
    assert_eq!(BlockHandle::decode(&[]), None);
    assert_eq!(BlockHandle::decode(&[5]), None);
    assert_eq!(BlockHandle::decode(&[0x80]), None);
    assert_eq!(BlockHandle::decode(&[5, 0x80, 0x80]), None);
}
