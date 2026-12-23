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
                return Err(checksum_mismatch(request));
            }
        }
        if compress_type == NO_COMPRESSION {
            return Ok(Decoded::Stored(data_size));
        }
        let compressor = match self.compressors.get(compress_type) {
            Ok(compressor) => compressor,
            Err(unregistered) if verify || stored_checksum_matches(combined) => {
                return Err(unregistered.annotate(format!("block at {}", request.offset)));
            }
            Err(_) => return Err(checksum_mismatch(request)),
        };
        compressor
            .decode_with(payload, self.compressors.max_block_size(), scratch)
            .map(|mut inflated| {
                if inflated.capacity().saturating_sub(inflated.len()) > inflated.len() / 8 {
                    inflated.shrink_to_fit();
                }
                Decoded::Inflated(inflated)
            })
            .map_err(|e| {
                if !stored_checksum_matches(combined) {
                    return e;
                }
                e.annotate(format!(
                    "block at {} is intact, but the compressor registered for id {compress_type} \
                     cannot decode it, perhaps because another compressor wrote it",
                    request.offset
                ))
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

fn checksum_mismatch(request: ReadRequest) -> Error {
    Error::new(
        ErrorKind::Corruption,
        format!(
            "checksum verification failed for block at {}",
            request.offset
        ),
    )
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
mod tests;
