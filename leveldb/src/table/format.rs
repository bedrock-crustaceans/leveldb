use crate::table::blockhandle::BlockHandle;

/// The footer without its magic number: the two block handles, zero-padded to their maximum
/// encoded length.
pub const FOOTER_LENGTH: usize = 2 * BlockHandle::MAX_ENCODED_LEN;
/// The length of the whole footer, magic number included.
pub const FULL_FOOTER_LENGTH: usize = FOOTER_LENGTH + 8;
/// The magic number 0xdb4775248b80fb57, little-endian.
pub const MAGIC_FOOTER_ENCODED: [u8; 8] = [0x57, 0xfb, 0x80, 0x8b, 0x24, 0x75, 0x47, 0xdb];

/// The length of the compression type byte in a block trailer.
pub const TABLE_BLOCK_COMPRESS_LEN: usize = 1;
/// The length of the masked CRC in a block trailer.
pub const TABLE_BLOCK_CKSUM_LEN: usize = 4;

/// Footer is a helper for encoding/decoding a table footer.
#[derive(Debug, Clone, Copy)]
pub struct Footer {
    pub meta_index: BlockHandle,
    pub index: BlockHandle,
}

impl Footer {
    pub fn new(metaix: BlockHandle, index: BlockHandle) -> Footer {
        Footer {
            meta_index: metaix,
            index,
        }
    }

    /// Decodes a footer from `from`. Returns None if the buffer is too short or the magic number
    /// doesn't match (i.e. the input is not a valid sstable / is corrupt). Callers translate the
    /// None into a `ErrorKind::Corruption` error.
    pub fn decode(from: &[u8]) -> Option<Footer> {
        if from.len() < FULL_FOOTER_LENGTH
            || from.get(FOOTER_LENGTH..) != Some(MAGIC_FOOTER_ENCODED.as_slice())
        {
            return None;
        }
        let (meta, metalen) = BlockHandle::decode(from)?;
        let (ix, _) = BlockHandle::decode(from.get(metalen..)?)?;

        Some(Footer {
            meta_index: meta,
            index: ix,
        })
    }

    pub fn encode(&self) -> [u8; FULL_FOOTER_LENGTH] {
        let mut out = [0u8; FULL_FOOTER_LENGTH];
        let mut handle = [0u8; BlockHandle::MAX_ENCODED_LEN];
        let Some((head, magic)) = out.split_at_mut_checked(FOOTER_LENGTH) else {
            return out;
        };
        let mut cursor = head.iter_mut();
        for block_handle in [&self.meta_index, &self.index] {
            for (&byte, dst) in block_handle
                .encode_to(&mut handle)
                .iter()
                .zip(cursor.by_ref())
            {
                *dst = byte;
            }
        }
        for (dst, &byte) in magic.iter_mut().zip(&MAGIC_FOOTER_ENCODED) {
            *dst = byte;
        }
        out
    }
}

/// The length of the trailer after every block: the compression type and the checksum.
pub const BLOCK_TRAILER_LEN: usize = TABLE_BLOCK_COMPRESS_LEN + TABLE_BLOCK_CKSUM_LEN;
