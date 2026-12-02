use crate::options::CompressorList;
use crate::table::block::{Block, BlockContents};
use crate::table::blockhandle::BlockHandle;
use crate::table::format::{BLOCK_TRAILER_LEN, TABLE_BLOCK_COMPRESS_LEN};
use crate::util::cmp::Comparator;
use crate::util::compressor::NO_COMPRESSION;
use crate::util::crc;
use crate::util::crc::unmask_crc;
use crate::util::error::{Error, ErrorKind, Result, err};

use integer_encoding::FixedInt;
use std::sync::Arc;

pub use crate::engine::sansio::ReadRequest;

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

pub fn is_costly_decode(
    request: ReadRequest,
    bytes: &[u8],
    verify_checksums: bool,
    inline_limit: usize,
) -> bool {
    if bytes.len() <= inline_limit || bytes.len() != request.len {
        return false;
    }
    let Some(kind) = bytes
        .len()
        .checked_sub(BLOCK_TRAILER_LEN)
        .and_then(|at| bytes.get(at))
    else {
        return false;
    };
    *kind != NO_COMPRESSION || verify_checksums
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
) -> Result<Decoded> {
    if combined.len() != request.len {
        return err(ErrorKind::Io, "Failed to read complete block and trailer");
    }
    let Some(data_size) = request.len.checked_sub(BLOCK_TRAILER_LEN) else {
        return err(ErrorKind::Corruption, "block is shorter than its trailer");
    };
    let compress_type = combined[data_size];

    if verify_checksums {
        let cksum_slice = &combined[data_size + TABLE_BLOCK_COMPRESS_LEN..];
        let expected_cksum = unmask_crc(u32::decode_fixed(cksum_slice).unwrap());

        if !verify_table_block(&combined[0..data_size], compress_type, expected_cksum) {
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
        .decode(&combined[0..data_size])
        .map(Decoded::Inflated)
}

pub fn decode_block_contents(
    compressors: &CompressorList,
    verify_checksums: bool,
    request: ReadRequest,
    mut combined_buf: Vec<u8>,
) -> Result<Vec<u8>> {
    match decode_payload(compressors, verify_checksums, request, &combined_buf)? {
        Decoded::Stored(data_size) => {
            combined_buf.truncate(data_size);
            Ok(combined_buf)
        }
        Decoded::Inflated(bytes) => Ok(bytes),
    }
}

pub fn decode_table_block(
    cmp: Comparator,
    compressors: &CompressorList,
    verify_checksums: bool,
    request: ReadRequest,
    raw: Vec<u8>,
) -> Result<Block> {
    let contents = decode_block_contents(compressors, verify_checksums, request, raw)?;
    Block::new(cmp, BlockContents::new(contents))
}

pub fn decode_table_block_from(
    cmp: Comparator,
    compressors: &CompressorList,
    verify_checksums: bool,
    request: ReadRequest,
    window: &Arc<Vec<u8>>,
    start: usize,
) -> Result<Block> {
    let Some(combined) = start
        .checked_add(request.len)
        .and_then(|end| window.get(start..end))
    else {
        return err(ErrorKind::Io, "Failed to read complete block and trailer");
    };
    let contents = match decode_payload(compressors, verify_checksums, request, combined)? {
        Decoded::Stored(data_size) => BlockContents::shared(window, start, data_size)
            .ok_or_else(|| Error::new(ErrorKind::Corruption, "block lies outside its window"))?,
        Decoded::Inflated(bytes) => BlockContents::new(bytes),
    };
    Block::new(cmp, contents)
}

pub fn fetch(src: &[u8], request: ReadRequest) -> Vec<u8> {
    let start = usize::try_from(request.offset).map_or(src.len(), |off| off.min(src.len()));
    let end = start.saturating_add(request.len).min(src.len());
    src[start..end].to_vec()
}

#[cfg(test)]
pub fn read_table_block(
    cmp: Comparator,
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
        fetch(src, request),
    )
}

/// Verify checksum of block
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

    // A corrupt on-disk footer/index/metaindex entry can claim a `BlockHandle` size near
    // `u64::MAX`. `read_table_block` must reject this with `Err(Corruption)` rather than
    // overflowing the `data_size + trailer_size` addition (panicking in debug, wrapping silently
    // in release and then slicing out of bounds).
    #[test]
    fn test_decoding_from_a_window_shares_the_window_and_matches_decoding_a_copy() {
        use crate::table::block_builder::BlockBuilder;
        use crate::util::iterator::LdbIterator;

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
        let window = Arc::new(padded);

        let shared = decode_table_block_from(
            opt.cmp.clone(),
            &opt.compressor_list,
            false,
            request,
            &window,
            10,
        )
        .unwrap();
        let copied =
            decode_table_block(opt.cmp, &opt.compressor_list, false, request, bytes).unwrap();

        assert_eq!(Arc::strong_count(&window), 2);
        assert_eq!(shared.len(), data_size);
        let (mut a, mut b) = (shared.iter(), copied.iter());
        while let (Some(x), Some(y)) = (a.next(), b.next()) {
            assert_eq!(x, y);
        }
    }

    #[test]
    fn test_read_table_block_huge_size_errors() {
        let backing: Vec<u8> = vec![0u8; 64];
        let opt = options::for_test();
        // A BlockHandle whose size is astronomically large, as if decoded from a corrupt footer
        // or index entry.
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

    // A corrupt handle can also claim a size that is large but doesn't overflow the
    // `data_size + trailer_size` addition; it must still be rejected up front instead of driving
    // an unbounded allocation (which would abort the process rather than return an error) or
    // slicing past the actual source length.
    #[test]
    fn test_read_table_block_oversize_non_overflowing_errors() {
        let backing: Vec<u8> = vec![0u8; 64];
        let opt = options::for_test();
        // Doesn't overflow when adding the trailer size, but is far larger than `backing`.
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
}
