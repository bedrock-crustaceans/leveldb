use crate::env::RandomAccess;
use crate::log::unmask_crc;
use crate::options::CompressorList;
use crate::table::block::Block;
use crate::table::blockhandle::BlockHandle;
use crate::table::filter::SharedFilterPolicy;
use crate::table::filter_block::FilterBlockReader;
use crate::table::table_builder;
use crate::util::cmp::Cmp;
use crate::util::compressor::NO_COMPRESSION;
use crate::util::crc;
use crate::util::error::{err, Result, StatusCode};

use integer_encoding::FixedInt;
use std::sync::Arc;

/// Reads a serialized filter block from a file and returns a FilterBlockReader using `policy`. The
/// block is checked and decoded like any other table block.
pub fn read_filter_block(
    compressors: &CompressorList,
    verify_checksums: bool,
    policy: SharedFilterPolicy,
    src: &dyn RandomAccess,
    location: &BlockHandle,
    source_size: usize,
) -> Result<FilterBlockReader> {
    if location.size() == 0 {
        return err(
            StatusCode::InvalidArgument,
            "no filter block in empty location",
        );
    }
    let contents = read_block_contents(compressors, verify_checksums, src, location, source_size)?;
    Ok(FilterBlockReader::new_owned(policy, contents))
}

/// Reads a table block, ordered by `cmp`, from a random-access source. Fails with Corruption if
/// the block's checksum (when verified) or restart array is bad.
pub fn read_table_block(
    cmp: Arc<dyn Cmp + Send + Sync>,
    compressors: &CompressorList,
    verify_checksums: bool,
    f: &dyn RandomAccess,
    location: &BlockHandle,
    source_size: usize,
) -> Result<Block> {
    let contents = read_block_contents(compressors, verify_checksums, f, location, source_size)?;
    Block::new(cmp, Arc::new(contents))
}

/// Reads the block at `location`, verifies its checksum (if `verify_checksums`) and returns its
/// decompressed contents.
///
/// A table block consists of [bytes..., compress (1B), checksum (4B)]; the handle only refers to
/// the location and length of [bytes...]. `source_size` is the total size of the underlying
/// file/buffer; it bounds the handle so a corrupt (but non-overflowing) size can't trigger an
/// unbounded allocation before the short-read check below ever runs.
pub fn read_block_contents(
    compressors: &CompressorList,
    verify_checksums: bool,
    f: &dyn RandomAccess,
    location: &BlockHandle,
    source_size: usize,
) -> Result<Vec<u8>> {
    let trailer_size =
        (table_builder::TABLE_BLOCK_COMPRESS_LEN + table_builder::TABLE_BLOCK_CKSUM_LEN) as u64;
    let total_read_size = match location.size().checked_add(trailer_size) {
        Some(sz) => sz,
        None => {
            return err(
                StatusCode::Corruption,
                &format!("block handle size overflow at offset {}", location.offset()),
            )
        }
    };
    match location.offset().checked_add(total_read_size) {
        Some(end) if end <= source_size as u64 => {}
        _ => {
            return err(
                StatusCode::Corruption,
                &format!(
                    "block handle at offset {} with size {} extends past the end of the source",
                    location.offset(),
                    location.size()
                ),
            )
        }
    }
    // The block lies within the source, so these fit in a usize.
    let data_size = location.size() as usize;
    let total_read_size = total_read_size as usize;

    let mut combined_buf = vec![0; total_read_size];
    let bytes_read = f.read_at(location.offset(), &mut combined_buf)?;

    if bytes_read != total_read_size {
        return err(
            StatusCode::IOError,
            "Failed to read complete block and trailer",
        );
    }

    let block_data_slice = &combined_buf[0..data_size];
    let compress_type = combined_buf[data_size];

    // Only verify the block CRC when requested. See the docs on `Options::verify_checksums` for the
    // (deliberately safe) default behavior.
    if verify_checksums {
        let cksum_slice =
            &combined_buf[data_size + table_builder::TABLE_BLOCK_COMPRESS_LEN..total_read_size];
        let expected_cksum = unmask_crc(u32::decode_fixed(cksum_slice));

        if !verify_table_block(block_data_slice, compress_type, expected_cksum) {
            return err(
                StatusCode::Corruption,
                &format!(
                    "checksum verification failed for block at {}",
                    location.offset()
                ),
            );
        }
    }
    if compress_type == NO_COMPRESSION {
        combined_buf.truncate(data_size);
        return Ok(combined_buf);
    }
    let Ok(compressor) = compressors.get(compress_type) else {
        return err(
            StatusCode::Corruption,
            &format!(
                "bad block type {} for block at {}",
                compress_type,
                location.offset()
            ),
        );
    };
    compressor.decode(block_data_slice)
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
            &backing as &dyn crate::env::RandomAccess,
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
        file.extend_from_slice(&crate::log::mask_crc(digest.finalize()).to_le_bytes());

        let handle = BlockHandle::new(0, data.len() as u64);
        let opt = options::for_test();
        let res = read_table_block(
            opt.cmp,
            &opt.compressor_list,
            true,
            &file as &dyn crate::env::RandomAccess,
            &handle,
            file.len(),
        );
        assert_eq!(res.err().map(|e| e.code), Some(StatusCode::Corruption));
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
            &backing as &dyn crate::env::RandomAccess,
            &handle,
            backing.len(),
        );
        assert!(res.is_err());
    }
}
