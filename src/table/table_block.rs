use crate::env::RandomAccess;
use crate::log::unmask_crc;
use crate::options::Options;
use crate::table::block::Block;
use crate::table::blockhandle::BlockHandle;
use crate::table::filter;
use crate::table::filter_block::FilterBlockReader;
use crate::table::table_builder;
use crate::util::crc;
use crate::util::error::{err, Result, StatusCode};

use integer_encoding::FixedInt;
use std::sync::Arc;

/// Reads the data for the specified block handle from a file.
fn read_bytes_from_file(f: &dyn RandomAccess, offset: usize, size: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0; size];
    let bytes_read = f.read_at(offset, &mut buf)?;
    if bytes_read != size {
        return err(
            StatusCode::IOError,
            "Failed to read complete data from file",
        );
    }
    Ok(buf)
}

/// Reads a serialized filter block from a file and returns a FilterBlockReader.
pub fn read_filter_block(
    src: &dyn RandomAccess,
    location: &BlockHandle,
    policy: filter::BoxedFilterPolicy,
) -> Result<FilterBlockReader> {
    if location.size() == 0 {
        return err(
            StatusCode::InvalidArgument,
            "no filter block in empty location",
        );
    }
    let buf = read_bytes_from_file(src, location.offset(), location.size())?;
    Ok(FilterBlockReader::new_owned(policy, buf))
}

/// Reads a table block from a random-access source.
/// A table block consists of [bytes..., compress (1B), checksum (4B)]; the handle only refers to
/// the location and length of [bytes...].
///
/// `source_size` is the total size of the underlying file/buffer; it bounds the handle so a
/// corrupt (but non-overflowing) size can't trigger an unbounded allocation before the
/// short-read check below ever runs.
pub fn read_table_block(
    opt: Options,
    f: &dyn RandomAccess,
    location: &BlockHandle,
    source_size: usize,
) -> Result<Block> {
    let data_size = location.size();
    let trailer_size =
        table_builder::TABLE_BLOCK_COMPRESS_LEN + table_builder::TABLE_BLOCK_CKSUM_LEN;
    let total_read_size = match data_size.checked_add(trailer_size) {
        Some(sz) => sz,
        None => {
            return err(
                StatusCode::Corruption,
                &format!("block handle size overflow at offset {}", location.offset()),
            )
        }
    };
    match location.offset().checked_add(total_read_size) {
        Some(end) if end <= source_size => {}
        _ => {
            return err(
                StatusCode::Corruption,
                &format!(
                    "block handle at offset {} with size {} extends past the end of the source",
                    location.offset(),
                    data_size
                ),
            )
        }
    }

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

    // Only verify the block CRC when requested (`options.verify_checksums`). See the docs on
    // `Options::verify_checksums` for the (deliberately safe) default behavior.
    if opt.verify_checksums {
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
    let compressor_list = opt.compressor_list.clone();

    // The compressor's decode method expects a Vec<u8>.
    // If block_data_slice is empty, to_vec() is fine.
    let decoded_data = compressor_list
        .get(compress_type)?
        .decode(block_data_slice.to_vec())?;

    Ok(Block::new(opt, Arc::new(decoded_data)))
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
    // `usize::MAX`. `read_table_block` must reject this with `Err(Corruption)` rather than
    // overflowing the `data_size + trailer_size` addition (panicking in debug, wrapping silently
    // in release and then slicing out of bounds).
    #[test]
    fn test_read_table_block_huge_size_errors() {
        let backing: Vec<u8> = vec![0u8; 64];
        let opt = options::for_test();
        // A BlockHandle whose size is astronomically large, as if decoded from a corrupt footer
        // or index entry.
        let handle = BlockHandle::new(0, usize::MAX - 2);

        let res = read_table_block(
            opt,
            &backing as &dyn crate::env::RandomAccess,
            &handle,
            backing.len(),
        );
        assert!(res.is_err());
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
            opt,
            &backing as &dyn crate::env::RandomAccess,
            &handle,
            backing.len(),
        );
        assert!(res.is_err());
    }
}
