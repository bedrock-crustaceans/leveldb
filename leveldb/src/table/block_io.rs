use crate::table::block::{Block, BlockContents};
use crate::table::blockhandle::BlockHandle;
use crate::table::format::{BLOCK_TRAILER_LEN, TABLE_BLOCK_COMPRESS_LEN};
use crate::table::table_options::TableOptions;
use crate::util::cmp::KeyOrder;
use crate::util::compressor::{NO_COMPRESSION, Scratch};
use crate::util::crc;
use crate::util::crc::unmask_crc;
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::poll_cursor::ReadRequest;

use bytes::Bytes;
use integer_encoding::FixedInt;

/// The read that fetches the block at `location` and its trailer. Fails with `Corruption` if it
/// extends past `source_size`.
pub fn plan_block_read(location: &BlockHandle, source_size: usize) -> Result<ReadRequest> {
    let len = usize::try_from(location.size()).ok().and_then(|data_size| {
        let total_read_size = data_size.checked_add(BLOCK_TRAILER_LEN)?;
        let end = usize::try_from(location.offset())
            .ok()?
            .checked_add(total_read_size)?;
        (end <= source_size).then_some(total_read_size)
    });
    let Some(len) = len else {
        return err(
            ErrorKind::Corruption,
            format!(
                "block handle at offset {} with size {} extends past the end of the source",
                location.offset(),
                location.size()
            ),
        );
    };
    Ok(ReadRequest {
        offset: location.offset(),
        len,
    })
}

enum Decoded {
    Stored(usize),
    Inflated(Vec<u8>),
}

impl TableOptions {
    /// Whether decoding the stored block `bytes` should run as a job instead of inline. That is
    /// when it is compressed or checksummed and weighs more than the inline decode limit. A
    /// compressed block weighs its stored size times the decode weight of its compressor.
    pub fn is_costly(&self, request: ReadRequest, bytes: &[u8], verify: bool) -> bool {
        if bytes.len() != request.len {
            return false;
        }
        let Some(kind) = bytes
            .len()
            .checked_sub(BLOCK_TRAILER_LEN)
            .and_then(|at| bytes.get(at))
        else {
            return false;
        };
        let compressed = *kind != NO_COMPRESSION;
        let weight = if compressed {
            self.compressors.decode_weight(*kind)
        } else {
            1
        };
        bytes.len().saturating_mul(weight) > self.inline_decode_limit && (compressed || verify)
    }

    fn decode_payload(
        &self,
        request: ReadRequest,
        combined: &[u8],
        verify: bool,
        scratch: &mut Scratch,
    ) -> Result<Decoded> {
        if combined.len() != request.len {
            return err(ErrorKind::Io, "Failed to read complete block and trailer");
        }
        let Some((payload, trailer)) = split_trailer(combined) else {
            return err(ErrorKind::Corruption, "block is shorter than its trailer");
        };
        let data_size = payload.len();
        let Some(&compress_type) = trailer.first() else {
            return err(ErrorKind::Corruption, "block is shorter than its trailer");
        };

        if verify {
            let Some(stored_cksum) = trailer
                .get(TABLE_BLOCK_COMPRESS_LEN..)
                .and_then(u32::decode_fixed)
            else {
                return err(ErrorKind::Corruption, "block trailer has no checksum");
            };
            let expected_cksum = unmask_crc(stored_cksum);

            if !verify_table_block(payload, compress_type, expected_cksum) {
                return err(
                    ErrorKind::Corruption,
                    format!(
                        "checksum verification failed for block at {}",
                        request.offset
                    ),
                );
            }
        }
        if compress_type == NO_COMPRESSION {
            return Ok(Decoded::Stored(data_size));
        }
        let Ok(compressor) = self.compressors.get(compress_type) else {
            return err(
                ErrorKind::Corruption,
                format!(
                    "bad block type {} for block at {}",
                    compress_type, request.offset
                ),
            );
        };
        compressor
            .decode_with(payload, self.compressors.max_block_size(), scratch)
            .map(|mut inflated| {
                if inflated.capacity().saturating_sub(inflated.len()) > inflated.len() / 8 {
                    inflated.shrink_to_fit();
                }
                Decoded::Inflated(inflated)
            })
    }

    /// The payload of the stored block `combined`, checked and decompressed.
    pub fn decode_contents(
        &self,
        request: ReadRequest,
        mut combined: Bytes,
        verify: bool,
        scratch: &mut Scratch,
    ) -> Result<Bytes> {
        match self.decode_payload(request, &combined, verify, scratch)? {
            Decoded::Stored(data_size) => {
                combined.truncate(data_size);
                Ok(combined)
            }
            Decoded::Inflated(bytes) => Ok(Bytes::from(bytes)),
        }
    }

    /// Decodes the stored block `raw` into a block ordered like the table's keys.
    pub fn decode(
        &self,
        request: ReadRequest,
        raw: Bytes,
        verify: bool,
        scratch: &mut Scratch,
    ) -> Result<Block> {
        self.decode_ordered(self.cmp.clone(), request, raw, verify, scratch)
    }

    /// Decodes the stored block `raw` into a block of byte-ordered keys, such as the metaindex.
    pub fn decode_meta(
        &self,
        request: ReadRequest,
        raw: Bytes,
        verify: bool,
        scratch: &mut Scratch,
    ) -> Result<Block> {
        self.decode_ordered(KeyOrder::Bytewise, request, raw, verify, scratch)
    }

    fn decode_ordered(
        &self,
        cmp: KeyOrder,
        request: ReadRequest,
        raw: Bytes,
        verify: bool,
        scratch: &mut Scratch,
    ) -> Result<Block> {
        let contents = self.decode_contents(request, raw, verify, scratch)?;
        Block::new(cmp, BlockContents::from_bytes(contents))
    }

    /// Decodes the block for `request` out of a larger `window` of file bytes, at `start`.
    pub fn decode_in(
        &self,
        request: ReadRequest,
        window: &Bytes,
        start: usize,
        verify: bool,
        scratch: &mut Scratch,
    ) -> Result<Block> {
        let Some(combined) = start
            .checked_add(request.len)
            .and_then(|end| window.get(start..end))
        else {
            return err(ErrorKind::Io, "Failed to read complete block and trailer");
        };
        let contents = match self.decode_payload(request, combined, verify, scratch)? {
            Decoded::Stored(data_size) => BlockContents::shared(window, start, data_size)
                .ok_or_else(|| {
                    Error::new(ErrorKind::Corruption, "block lies outside its window")
                })?,
            Decoded::Inflated(bytes) => BlockContents::new(bytes),
        };
        Block::new(self.cmp.clone(), contents)
    }
}

/// The part of `src` that `request` names, clamped to its end.
pub fn fetch(src: &Bytes, request: ReadRequest) -> Bytes {
    let start = usize::try_from(request.offset).map_or(src.len(), |off| off.min(src.len()));
    let end = start.saturating_add(request.len).min(src.len());
    crate::util::coding::slice_within(src, start, end).unwrap_or_default()
}

#[cfg(test)]
pub fn read_table_block(
    opt: &TableOptions,
    verify: bool,
    src: &[u8],
    location: &BlockHandle,
    source_size: usize,
) -> Result<Block> {
    let request = plan_block_read(location, source_size)?;
    opt.decode(
        request,
        fetch(&Bytes::copy_from_slice(src), request),
        verify,
        &mut Scratch::default(),
    )
}

/// Whether a block as a table stores it, payload and trailer, carries the checksum of its payload.
pub fn stored_checksum_matches(stored: &[u8]) -> bool {
    let Some((payload, trailer)) = split_trailer(stored) else {
        return false;
    };
    let Some((&kind, checksum)) = trailer.split_first() else {
        return false;
    };
    u32::decode_fixed(checksum)
        .is_some_and(|checksum| verify_table_block(payload, kind, unmask_crc(checksum)))
}

fn split_trailer(stored: &[u8]) -> Option<(&[u8], &[u8])> {
    let at = stored.len().checked_sub(BLOCK_TRAILER_LEN)?;
    stored.split_at_checked(at)
}

fn verify_table_block(data: &[u8], compression: u8, want: u32) -> bool {
    let mut digest = crc::digest();
    digest.update(data);
    digest.update(&[compression; 1]);
    digest.finalize() == want
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use crate::table::blockhandle::BlockHandle;
    use std::sync::Arc;

    #[test]
    fn decoding_from_a_window_shares_the_window_and_matches_decoding_a_copy() {
        use crate::util::entry_cursor::BlockingCursor;

        let opt = options::for_test().table_options();
        let mut builder = opt.data_block_builder();
        builder.add(b"alpha", b"1");
        builder.add(b"beta", b"2");
        let mut bytes = builder.finish().unwrap().to_vec();
        let data_size = bytes.len();
        bytes.push(NO_COMPRESSION);
        bytes.extend_from_slice(&[0; 4]);
        let request = ReadRequest {
            offset: 10,
            len: bytes.len(),
        };
        let mut padded = vec![9_u8; 10];
        padded.extend_from_slice(&bytes);
        padded.extend_from_slice(&[9; 10]);
        let window = Bytes::from(padded);

        let shared = opt
            .decode_in(request, &window, 10, false, &mut Scratch::default())
            .unwrap();
        let copied = opt
            .decode(request, Bytes::from(bytes), false, &mut Scratch::default())
            .unwrap();

        assert_eq!(shared.len(), data_size);
        let (mut a, mut b) = (shared.iter(), copied.iter());
        while let (Some(x), Some(y)) = (a.next_entry(), b.next_entry()) {
            assert_eq!(x, y);
        }
    }

    #[test]
    fn inflated_blocks_do_not_keep_spare_capacity() {
        struct Padded;
        impl crate::Compressor for Padded {
            fn id(&self) -> std::num::NonZeroU8 {
                std::num::NonZeroU8::new(9).unwrap()
            }
            fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
                Ok(block.to_vec())
            }
            fn decode(&self, block: &[u8], _limit: usize) -> Result<Vec<u8>> {
                let mut out = Vec::with_capacity(1 << 20);
                out.extend_from_slice(block);
                Ok(out)
            }
        }
        let opt = options::for_test()
            .register_compressor(Padded)
            .table_options();
        let mut bytes = vec![1_u8; 4096];
        bytes.push(9);
        bytes.extend_from_slice(&[0; 4]);
        let request = ReadRequest {
            offset: 0,
            len: bytes.len(),
        };
        let decoded = opt
            .decode_payload(request, &bytes, false, &mut Scratch::default())
            .unwrap();
        let Decoded::Inflated(inflated) = decoded else {
            panic!("expected an inflated block");
        };
        assert_eq!(inflated.len(), 4096);
        assert!(inflated.capacity() <= 4096 + 4096 / 8);
    }

    #[test]
    fn read_table_block_huge_size_errors() {
        let backing = Bytes::from(vec![0u8; 64]);
        let opt = options::for_test().table_options();
        let handle = BlockHandle::new(0, u64::MAX - 2);

        let res = read_table_block(&opt, true, &backing, &handle, backing.len());
        assert!(res.is_err());
    }

    #[test]
    fn read_table_block_unknown_type_is_corruption() {
        let data = b"block contents";
        let block_type = 42;
        let mut digest = crc::digest();
        digest.update(data);
        digest.update(&[block_type]);
        let mut file = data.to_vec();
        file.push(block_type);
        file.extend_from_slice(&crate::util::crc::mask_crc(digest.finalize()).to_le_bytes());

        let handle = BlockHandle::new(0, data.len() as u64);
        let opt = options::for_test().table_options();
        let res = read_table_block(&opt, true, &file, &handle, file.len());
        assert_eq!(res.err().map(|e| e.kind()), Some(ErrorKind::Corruption));
    }

    #[test]
    fn read_table_block_oversize_non_overflowing_errors() {
        let backing = Bytes::from(vec![0u8; 64]);
        let opt = options::for_test().table_options();
        let handle = BlockHandle::new(0, 10_000_000_000);

        let res = read_table_block(&opt, true, &backing, &handle, backing.len());
        assert!(res.is_err());
    }

    fn stored(len: usize, kind: u8) -> (ReadRequest, Vec<u8>) {
        let mut bytes = vec![0; len];
        bytes[len - BLOCK_TRAILER_LEN] = kind;
        (ReadRequest { offset: 0, len }, bytes)
    }

    #[test]
    fn a_compressed_block_counts_more_than_its_stored_size() {
        let mut opt = options::for_test().table_options();
        opt.inline_decode_limit = 8 * 1024;
        let (request, small) = stored(2 * 1024, 4);
        assert!(opt.is_costly(request, &small, false));
        let (request, tiny) = stored(512, 4);
        assert!(!opt.is_costly(request, &tiny, false));
        let (request, plain) = stored(2 * 1024, NO_COMPRESSION);
        assert!(!opt.is_costly(request, &plain, true));
        let (request, plain) = stored(16 * 1024, NO_COMPRESSION);
        assert!(!opt.is_costly(request, &plain, false));
        assert!(opt.is_costly(request, &plain, true));
    }

    #[test]
    fn the_decode_weight_follows_the_compressor_and_its_override() {
        let snappy = crate::util::compressor::SnappyCompressor::ID;
        let mut opt = options::for_test().table_options();
        opt.inline_decode_limit = 8 * 1024;
        let (request, block) = stored(4 * 1024, snappy.get());
        assert!(!opt.is_costly(request, &block, false));
        Arc::make_mut(&mut opt.compressors).set_weight(snappy, 8);
        assert!(opt.is_costly(request, &block, false));
        Arc::make_mut(&mut opt.compressors).set_weight(snappy, 1);
        assert!(!opt.is_costly(request, &block, false));
    }
}
