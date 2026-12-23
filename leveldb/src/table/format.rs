use crate::table::blockhandle::BlockHandle;

/// The footer without its magic number: the two block handles, zero-padded to their maximum
/// encoded length.
pub const FOOTER_LENGTH: usize = 2 * BlockHandle::MAX_ENCODED_LEN;
/// The length of the whole footer, magic number included.
pub const FULL_FOOTER_LENGTH: usize = FOOTER_LENGTH + MAGIC_FOOTER_ENCODED.len();
/// The magic number 0xdb4775248b80fb57, little-endian.
pub const MAGIC_FOOTER_ENCODED: [u8; 8] = 0xdb47_7524_8b80_fb57_u64.to_le_bytes();

/// The length of the compression type byte in a block trailer.
pub const TABLE_BLOCK_COMPRESS_LEN: usize = 1;
/// The length of the masked CRC in a block trailer.
pub const TABLE_BLOCK_CKSUM_LEN: usize = 4;
/// The length of the trailer after every block: the compression type and the checksum.
pub const BLOCK_TRAILER_LEN: usize = TABLE_BLOCK_COMPRESS_LEN + TABLE_BLOCK_CKSUM_LEN;

/// A table footer.
#[derive(Debug, Clone, Copy)]
pub struct Footer {
    pub meta_index: BlockHandle,
    pub index: BlockHandle,
}

impl Footer {
    pub fn new(meta_index: BlockHandle, index: BlockHandle) -> Footer {
        Footer { meta_index, index }
    }

    /// Decodes a footer from the start of `from`. Returns `None` if the buffer is too short or the
    /// magic number does not match.
    pub fn decode(from: &[u8]) -> Option<Footer> {
        let footer = from.first_chunk::<FULL_FOOTER_LENGTH>()?;
        let handles = footer.first_chunk::<FOOTER_LENGTH>()?;
        if footer.last_chunk::<{ MAGIC_FOOTER_ENCODED.len() }>()? != &MAGIC_FOOTER_ENCODED {
            return None;
        }
        Footer::decode_handles(handles)
    }

    /// Decodes the handles at the start of a footer without a look at the magic number.
    pub fn decode_handles(handles: &[u8]) -> Option<Footer> {
        let (meta_index, used) = BlockHandle::decode(handles)?;
        let (index, _) = BlockHandle::decode(handles.get(used..)?)?;
        Some(Footer { meta_index, index })
    }

    pub fn encode(&self) -> [u8; FULL_FOOTER_LENGTH] {
        let mut out = [0_u8; FULL_FOOTER_LENGTH];
        let mut scratch = [0_u8; BlockHandle::MAX_ENCODED_LEN];
        let mut written = 0_usize;
        for handle in [&self.meta_index, &self.index] {
            let bytes = handle.encode_to(&mut scratch);
            let end = written.saturating_add(bytes.len());
            if let Some(target) = out.get_mut(written..end) {
                for (slot, &byte) in target.iter_mut().zip(bytes) {
                    *slot = byte;
                }
            }
            written = end;
        }
        if let Some(magic_at) = out.get_mut(FOOTER_LENGTH..) {
            for (slot, &byte) in magic_at.iter_mut().zip(&MAGIC_FOOTER_ENCODED) {
                *slot = byte;
            }
        }
        out
    }
}
