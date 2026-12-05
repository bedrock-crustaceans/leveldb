#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use integer_encoding::VarInt;

/// Contains an offset and a length (or size); can be efficiently encoded in to varints. This is
/// used typically as file-internal pointer in table (SSTable) files. For example, the index block
/// in an SSTable is a block of (key = largest key in block) -> (value = encoded block handle of
/// block).
///
/// Both fields are varint64s on disk, so they are kept as `u64`; readers convert them to `usize`
/// only after checking them against the file size.
#[derive(Debug, Clone, Copy)]
pub struct BlockHandle {
    offset: u64,
    size: u64,
}

impl BlockHandle {
    /// The longest possible encoding: two 10-byte varint64s.
    pub const MAX_ENCODED_LEN: usize = 20;

    /// Decodes a block handle from `from` and returns a block handle
    /// together with how many bytes were read from the slice.
    pub fn decode(from: &[u8]) -> Option<(BlockHandle, usize)> {
        let (off, offsize) = u64::decode_var(from)?;
        let (sz, szsize) = u64::decode_var(from.get(offsize..)?)?;

        Some((
            BlockHandle {
                offset: off,
                size: sz,
            },
            offsize.checked_add(szsize)?,
        ))
    }

    pub fn new(offset: u64, size: u64) -> BlockHandle {
        BlockHandle { offset, size }
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// Encodes the handle into the start of `dst` and returns the bytes that were written.
    pub fn encode_to<'a>(&self, dst: &'a mut [u8; Self::MAX_ENCODED_LEN]) -> &'a [u8] {
        let off = self.offset.encode_var(dst);
        let Some((_, rest)) = dst.split_at_mut_checked(off) else {
            return &[];
        };
        let size = self.size.encode_var(rest);
        dst.get(..off.saturating_add(size)).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_blockhandle() {
        let bh = BlockHandle::new(890, 777);
        let mut dst = [0_u8; BlockHandle::MAX_ENCODED_LEN];
        let enc_sz = bh.encode_to(&mut dst).len();

        let (bh2, dec_sz) = BlockHandle::decode(&dst).unwrap();

        assert_eq!(enc_sz, dec_sz);
        assert_eq!(bh.size(), bh2.size());
        assert_eq!(bh.offset(), bh2.offset());
    }

    #[test]
    fn test_blockhandle_max_values() {
        let bh = BlockHandle::new(u64::MAX, u64::MAX);
        let mut dst = [0_u8; BlockHandle::MAX_ENCODED_LEN];
        assert_eq!(bh.encode_to(&mut dst).len(), BlockHandle::MAX_ENCODED_LEN);

        let (bh2, dec_sz) = BlockHandle::decode(&dst).unwrap();
        assert_eq!(dec_sz, BlockHandle::MAX_ENCODED_LEN);
        assert_eq!(bh2.offset(), u64::MAX);
        assert_eq!(bh2.size(), u64::MAX);
    }
}
