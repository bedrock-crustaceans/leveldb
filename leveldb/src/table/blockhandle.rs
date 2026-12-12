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
mod tests;
