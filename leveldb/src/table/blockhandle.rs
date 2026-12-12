#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use integer_encoding::VarInt;

/// Where a block lies in a table file: the offset of its payload and the payload's size. Both
/// are varint64s on disk, so they are kept as `u64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockHandle {
    offset: u64,
    size: u64,
}

impl BlockHandle {
    /// The longest possible encoding: two 10-byte varint64s.
    pub const MAX_ENCODED_LEN: usize = 2 * 10;

    pub fn new(offset: u64, size: u64) -> BlockHandle {
        BlockHandle { offset, size }
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// Decodes a handle from the start of `from` and returns it with the number of bytes read.
    pub fn decode(from: &[u8]) -> Option<(BlockHandle, usize)> {
        let (offset, offset_len) = u64::decode_var(from)?;
        let (size, size_len) = u64::decode_var(from.get(offset_len..)?)?;
        let used = offset_len.checked_add(size_len)?;
        Some((BlockHandle { offset, size }, used))
    }

    /// Encodes the handle into the start of `dst` and returns the bytes written.
    pub fn encode_to<'a>(&self, dst: &'a mut [u8; Self::MAX_ENCODED_LEN]) -> &'a [u8] {
        let offset_len = self.offset.encode_var(dst);
        let size_len = dst
            .get_mut(offset_len..)
            .map_or(0, |rest| self.size.encode_var(rest));
        dst.get(..offset_len.saturating_add(size_len))
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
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
}
