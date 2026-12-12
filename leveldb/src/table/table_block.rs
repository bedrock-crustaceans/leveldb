use crate::options::CompressorList;
use crate::table::block::{Block, BlockContents};
use crate::table::blockhandle::BlockHandle;
use crate::table::format::{BLOCK_TRAILER_LEN, TABLE_BLOCK_COMPRESS_LEN};
use crate::util::cmp::KeyOrder;
use crate::util::compressor::{NO_COMPRESSION, Scratch};
use crate::util::crc;
use crate::util::crc::unmask_crc;
use crate::util::error::{Error, ErrorKind, Result, err};

use bytes::Bytes;
use integer_encoding::FixedInt;

pub use crate::engine::sansio::ReadRequest;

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
            &format!(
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

/// Whether decoding the stored block `bytes` should run as a job instead of inline. That is when
/// it is compressed or checksummed and weighs more than `inline_limit`. A compressed block weighs
/// its stored size times the decode weight of its compressor.
pub fn is_costly_decode(
    compressors: &CompressorList,
    request: ReadRequest,
    bytes: &[u8],
    verify_checksums: bool,
    inline_limit: usize,
) -> bool {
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
        compressors.decode_weight(*kind)
    } else {
        1
    };
    bytes.len().saturating_mul(weight) > inline_limit && (compressed || verify_checksums)
}

enum Decoded {
    Stored(usize),
    Inflated(Vec<u8>),
}

fn decode_payload(
    compressors: &CompressorList,
    verify_checksums: bool,
    request: ReadRequest,
    combined: &[u8],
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

    if verify_checksums {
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
                &format!(
                    "checksum verification failed for block at {}",
                    request.offset
                ),
            );
        }
    }
    if compress_type == NO_COMPRESSION {
        return Ok(Decoded::Stored(data_size));
    }
    let Ok(compressor) = compressors.get(compress_type) else {
        return err(
            ErrorKind::Corruption,
            &format!(
                "bad block type {} for block at {}",
                compress_type, request.offset
            ),
        );
    };
    compressor
        .decode_with(payload, compressors.max_block_size(), scratch)
        .map(|mut inflated| {
            if inflated.capacity().saturating_sub(inflated.len()) > inflated.len() / 8 {
                inflated.shrink_to_fit();
            }
            Decoded::Inflated(inflated)
        })
}

/// The payload of the stored block `combined`, checked and decompressed.
pub fn decode_block_contents(
    compressors: &CompressorList,
    verify_checksums: bool,
    request: ReadRequest,
    mut combined: Bytes,
    scratch: &mut Scratch,
) -> Result<Bytes> {
    match decode_payload(compressors, verify_checksums, request, &combined, scratch)? {
        Decoded::Stored(data_size) => {
            combined.truncate(data_size);
            Ok(combined)
        }
        Decoded::Inflated(bytes) => Ok(Bytes::from(bytes)),
    }
}

pub fn decode_table_block(
    cmp: KeyOrder,
    compressors: &CompressorList,
    verify_checksums: bool,
    request: ReadRequest,
    raw: Bytes,
    scratch: &mut Scratch,
) -> Result<Block> {
    let contents = decode_block_contents(compressors, verify_checksums, request, raw, scratch)?;
    Block::new(cmp, BlockContents::from_bytes(contents))
}

pub fn decode_table_block_from(
    cmp: KeyOrder,
    compressors: &CompressorList,
    verify_checksums: bool,
    request: ReadRequest,
    window: &Bytes,
    start: usize,
    scratch: &mut Scratch,
) -> Result<Block> {
    let Some(combined) = start
        .checked_add(request.len)
        .and_then(|end| window.get(start..end))
    else {
        return err(ErrorKind::Io, "Failed to read complete block and trailer");
    };
    let contents = match decode_payload(compressors, verify_checksums, request, combined, scratch)?
    {
        Decoded::Stored(data_size) => BlockContents::shared(window, start, data_size)
            .ok_or_else(|| Error::new(ErrorKind::Corruption, "block lies outside its window"))?,
        Decoded::Inflated(bytes) => BlockContents::new(bytes),
    };
    Block::new(cmp, contents)
}

/// The part of `src` that `request` names, clamped to its end.
pub fn fetch(src: &Bytes, request: ReadRequest) -> Bytes {
    let start = usize::try_from(request.offset).map_or(src.len(), |off| off.min(src.len()));
    let end = start.saturating_add(request.len).min(src.len());
    crate::util::coding::slice_within(src, start, end).unwrap_or_default()
}

#[cfg(test)]
pub fn read_table_block(
    cmp: KeyOrder,
    compressors: &CompressorList,
    verify_checksums: bool,
    src: &[u8],
    location: &BlockHandle,
    source_size: usize,
) -> Result<Block> {
    let request = plan_block_read(location, source_size)?;
    decode_table_block(
        cmp,
        compressors,
        verify_checksums,
        request,
        fetch(&Bytes::copy_from_slice(src), request),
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

    #[test]
    fn test_decoding_from_a_window_shares_the_window_and_matches_decoding_a_copy() {
        use crate::table::block_builder::BlockBuilder;
        use crate::util::entry_cursor::BlockingCursor;

        let opt = options::for_test();
        let mut builder = BlockBuilder::new(opt.clone());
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

        let shared = decode_table_block_from(
            opt.cmp.clone(),
            &opt.compressor_list,
            false,
            request,
            &window,
            10,
            &mut Scratch::default(),
        )
        .unwrap();
        let copied = decode_table_block(
            opt.cmp,
            &opt.compressor_list,
            false,
            request,
            Bytes::from(bytes),
            &mut Scratch::default(),
        )
        .unwrap();

        assert_eq!(shared.len(), data_size);
        let (mut a, mut b) = (shared.iter(), copied.iter());
        while let (Some(x), Some(y)) = (a.next_entry(), b.next_entry()) {
            assert_eq!(x, y);
        }
    }

    #[test]
    fn test_inflated_blocks_do_not_keep_spare_capacity() {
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
        let opt = options::for_test().register_compressor(Padded);
        let mut bytes = vec![1_u8; 4096];
        bytes.push(9);
        bytes.extend_from_slice(&[0; 4]);
        let request = ReadRequest {
            offset: 0,
            len: bytes.len(),
        };
        let decoded = decode_payload(
            &opt.compressor_list,
            false,
            request,
            &bytes,
            &mut Scratch::default(),
        )
        .unwrap();
        let Decoded::Inflated(inflated) = decoded else {
            panic!("expected an inflated block");
        };
        assert_eq!(inflated.len(), 4096);
        assert!(inflated.capacity() <= 4096 + 4096 / 8);
    }

    #[test]
    fn test_read_table_block_huge_size_errors() {
        let backing = Bytes::from(vec![0u8; 64]);
        let opt = options::for_test();
        let handle = BlockHandle::new(0, u64::MAX - 2);

        let res = read_table_block(
            opt.cmp,
            &opt.compressor_list,
            true,
            &backing,
            &handle,
            backing.len(),
        );
        assert!(res.is_err());
    }

    #[test]
    fn test_read_table_block_unknown_type_is_corruption() {
        let data = b"block contents";
        let block_type = 42;
        let mut digest = crc::digest();
        digest.update(data);
        digest.update(&[block_type]);
        let mut file = data.to_vec();
        file.push(block_type);
        file.extend_from_slice(&crate::util::crc::mask_crc(digest.finalize()).to_le_bytes());

        let handle = BlockHandle::new(0, data.len() as u64);
        let opt = options::for_test();
        let res = read_table_block(
            opt.cmp,
            &opt.compressor_list,
            true,
            &file,
            &handle,
            file.len(),
        );
        assert_eq!(res.err().map(|e| e.kind()), Some(ErrorKind::Corruption));
    }

    #[test]
    fn test_read_table_block_oversize_non_overflowing_errors() {
        let backing = Bytes::from(vec![0u8; 64]);
        let opt = options::for_test();
        let handle = BlockHandle::new(0, 10_000_000_000);

        let res = read_table_block(
            opt.cmp,
            &opt.compressor_list,
            true,
            &backing,
            &handle,
            backing.len(),
        );
        assert!(res.is_err());
    }

    fn stored(len: usize, kind: u8) -> (ReadRequest, Vec<u8>) {
        let mut bytes = vec![0; len];
        bytes[len - BLOCK_TRAILER_LEN] = kind;
        (ReadRequest { offset: 0, len }, bytes)
    }

    #[test]
    fn test_a_compressed_block_counts_more_than_its_stored_size() {
        let limit = 8 * 1024;
        let list = CompressorList::default();
        let (request, small) = stored(2 * 1024, 4);
        assert!(is_costly_decode(&list, request, &small, false, limit));
        let (request, tiny) = stored(512, 4);
        assert!(!is_costly_decode(&list, request, &tiny, false, limit));
        let (request, plain) = stored(2 * 1024, NO_COMPRESSION);
        assert!(!is_costly_decode(&list, request, &plain, true, limit));
        let (request, plain) = stored(16 * 1024, NO_COMPRESSION);
        assert!(!is_costly_decode(&list, request, &plain, false, limit));
        assert!(is_costly_decode(&list, request, &plain, true, limit));
    }

    #[test]
    fn test_the_decode_weight_follows_the_compressor_and_its_override() {
        let limit = 8 * 1024;
        let snappy = crate::util::compressor::SnappyCompressor::ID;
        let mut list = CompressorList::default();
        let (request, block) = stored(4 * 1024, snappy.get());
        assert!(!is_costly_decode(&list, request, &block, false, limit));
        list.set_weight(snappy, 8);
        assert!(is_costly_decode(&list, request, &block, false, limit));
        list.set_weight(snappy, 1);
        assert!(!is_costly_decode(&list, request, &block, false, limit));
    }
}
