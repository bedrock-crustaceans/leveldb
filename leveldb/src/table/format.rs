use crate::table::blockhandle::BlockHandle;

/// The footer without its magic number: the two block handles, zero-padded to their maximum
/// encoded length.
pub const FOOTER_LENGTH: usize = 2 * BlockHandle::MAX_ENCODED_LEN;
pub const FULL_FOOTER_LENGTH: usize = FOOTER_LENGTH + 8;
/// The magic number 0xdb4775248b80fb57, little-endian.
pub const MAGIC_FOOTER_ENCODED: [u8; 8] = [0x57, 0xfb, 0x80, 0x8b, 0x24, 0x75, 0x47, 0xdb];

pub const TABLE_BLOCK_COMPRESS_LEN: usize = 1;
pub const TABLE_BLOCK_CKSUM_LEN: usize = 4;

/// Footer is a helper for encoding/decoding a table footer.
#[derive(Debug, Clone, Copy)]
pub struct Footer {
    pub meta_index: BlockHandle,
    pub index: BlockHandle,
}

/// A Table footer contains a pointer to the metaindex block, another pointer to the index block,
/// and a magic number:
/// [ { table data ... , METAINDEX blockhandle, INDEX blockhandle, PADDING bytes } = 40 bytes,
/// `MAGIC_FOOTER_ENCODED` ]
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
        if from.len() < FULL_FOOTER_LENGTH || from[FOOTER_LENGTH..] != MAGIC_FOOTER_ENCODED {
            return None;
        }
        let (meta, metalen) = BlockHandle::decode(&from[0..])?;
        let (ix, _) = BlockHandle::decode(&from[metalen..])?;

        Some(Footer {
            meta_index: meta,
            index: ix,
        })
    }

    pub fn encode(&self, to: &mut [u8]) {
        const HANDLE_LEN: usize = BlockHandle::MAX_ENCODED_LEN;
        assert!(to.len() >= FOOTER_LENGTH + 8);

        let s1 = self
            .meta_index
            .encode_to((&mut to[..HANDLE_LEN]).try_into().unwrap());
        let s2 = self
            .index
            .encode_to((&mut to[s1..s1 + HANDLE_LEN]).try_into().unwrap());

        (s1 + s2..FOOTER_LENGTH).for_each(|i| {
            to[i] = 0;
        });
        (FOOTER_LENGTH..FULL_FOOTER_LENGTH).for_each(|i| {
            to[i] = MAGIC_FOOTER_ENCODED[i - FOOTER_LENGTH];
        });
    }
}

pub const BLOCK_TRAILER_LEN: usize = TABLE_BLOCK_COMPRESS_LEN + TABLE_BLOCK_CKSUM_LEN;
