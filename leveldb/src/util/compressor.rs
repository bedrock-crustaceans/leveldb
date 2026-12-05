#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use std::any::Any;
use std::num::NonZeroU8;

pub(crate) const NO_COMPRESSION: u8 = 0;

/// A compression method for table blocks. A custom one:
///
/// ```
/// # use std::num::NonZeroU8;
/// # use leveldb::{Compressor, Options};
///
/// pub struct CustomCompressor;
///
/// impl Compressor for CustomCompressor {
///     fn id(&self) -> NonZeroU8 {
///         NonZeroU8::new(42).unwrap()
///     }
///
///     fn encode(&self, block: &[u8]) -> leveldb::Result<Vec<u8>> {
///         Ok(block.to_vec())
///     }
///
///     fn decode(&self, block: &[u8], limit: usize) -> leveldb::Result<Vec<u8>> {
///         Ok(block.to_vec())
///     }
/// }
///
/// let options = Options::default().compressor(CustomCompressor);
/// ```
///
/// Compressors are shared by every thread using a database, hence `Send + Sync`. Register one
/// with [`Options::register_compressor`](crate::Options::register_compressor) or select it with
/// [`Options::compressor`](crate::Options::compressor).
pub trait Compressor: Send + Sync {
    /// The compression type stored with every block this compressor writes, from 1 to 255. Id 0
    /// marks uncompressed blocks, so it is not available.
    fn id(&self) -> NonZeroU8;

    /// Compresses a table block. The table keeps the result only if it is smaller than the block
    /// by more than 1/8; otherwise the block is stored uncompressed.
    ///
    /// # Errors
    ///
    /// Returns an error if the block cannot be compressed. The table builder passes it on, so
    /// writing the table fails.
    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>>;

    /// Like [`encode`](Compressor::encode), with state kept between the blocks of one table, such
    /// as a compression stream to reset instead of building it again for every block. Every call
    /// with the same `scratch` comes from one table builder on one thread.
    ///
    /// # Errors
    ///
    /// As for [`encode`](Compressor::encode).
    fn encode_with(&self, block: &[u8], scratch: &mut Scratch) -> crate::Result<Vec<u8>> {
        let _ = scratch;
        self.encode(block)
    }

    /// Decompresses a block that `encode` produced, into at most `limit` bytes. The table builder
    /// never compresses a block longer than the limit, so a longer result means the block is
    /// damaged or was written with a larger limit; see
    /// [`Options::max_block_size`](crate::Options::max_block_size).
    ///
    /// # Errors
    ///
    /// Returns an error if `block` is not valid compressed data or would decompress to more than
    /// `limit` bytes, which reading the table reports for that block. The built-in compressors
    /// return `ErrorKind::Corruption`.
    fn decode(&self, block: &[u8], limit: usize) -> crate::Result<Vec<u8>>;

    /// Like [`decode`](Compressor::decode), with state kept between the blocks one owner decodes,
    /// such as a decompression stream to reset instead of building it again for every block.
    /// Every call with the same `scratch` comes from one owner on one thread. The scratch may
    /// have been used with another compressor, which replaces its state.
    ///
    /// # Errors
    ///
    /// As for [`decode`](Compressor::decode).
    fn decode_with(
        &self,
        block: &[u8],
        limit: usize,
        scratch: &mut Scratch,
    ) -> crate::Result<Vec<u8>> {
        let _ = scratch;
        self.decode(block, limit)
    }

    /// How much decoding a block costs next to copying it, as a multiplier on the stored size.
    /// The engine multiplies a stored block's size by this weight and compares the result with
    /// [`Options::inline_decode_limit`](crate::Options::inline_decode_limit): a block that
    /// weighs more is decoded as a [`Job`](crate::engine::Job) instead of inline, so a larger
    /// weight sends smaller blocks to jobs. Defaults to 8, the cost of inflating deflate data.
    /// [`Options::decode_weight`](crate::Options::decode_weight) overrides it per compressor id.
    fn decode_weight(&self) -> usize {
        DEFAULT_DECODE_WEIGHT
    }
}

/// The decode weight of a compressor that does not say otherwise, and of a block whose
/// compressor is not registered.
pub const DEFAULT_DECODE_WEIGHT: usize = 8;

/// State a [`Compressor`] keeps between the blocks of one table or one decoding owner, passed to
/// [`Compressor::encode_with`] and [`Compressor::decode_with`].
#[derive(Default)]
pub struct Scratch(Option<Box<dyn Any + Send + Sync>>);

impl Scratch {
    /// Runs `f` on the state of type `T`, made with `make` if the scratch holds none or holds
    /// another type.
    pub fn with<T: Any + Send + Sync, R>(
        &mut self,
        make: impl FnOnce() -> T,
        f: impl FnOnce(&mut T) -> R,
    ) -> R {
        let held = self.0.take().and_then(|state| state.downcast::<T>().ok());
        let mut state = held.unwrap_or_else(|| Box::new(make()));
        let result = f(&mut state);
        self.0 = Some(state);
        result
    }
}

impl std::fmt::Debug for Scratch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Scratch").field(&self.0.is_some()).finish()
    }
}

/// The default for [`Options::max_block_size`](crate::Options::max_block_size): the largest size,
/// in bytes, a compressed block may decompress to.
pub const DEFAULT_MAX_BLOCK_SIZE: usize = 128 * 1024 * 1024;

/// A compressor that compresses data with Google's Snappy. Its id is `1`, as in LevelDB.
#[derive(Debug, Clone, Copy, Default)]
pub struct SnappyCompressor;

impl SnappyCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::MIN;
}

impl Compressor for SnappyCompressor {
    fn id(&self) -> NonZeroU8 {
        Self::ID
    }

    fn decode_weight(&self) -> usize {
        1
    }

    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        self.encode_with(block, &mut Scratch::default())
    }

    fn encode_with(&self, block: &[u8], scratch: &mut Scratch) -> crate::Result<Vec<u8>> {
        scratch
            .with(snap::raw::Encoder::new, |encoder| {
                encoder.compress_vec(block)
            })
            .map_err(|e| crate::Error::with_source(crate::ErrorKind::Io, "snappy encode failed", e))
    }

    fn decode(&self, block: &[u8], limit: usize) -> crate::Result<Vec<u8>> {
        let corrupt = |detail: &str| {
            crate::Error::new(
                crate::ErrorKind::Corruption,
                &format!("corrupted compressed block contents: {detail}"),
            )
        };
        let declared = snap::raw::decompress_len(block).map_err(|e| corrupt(&e.to_string()))?;
        if declared > limit {
            return Err(corrupt("declared length is too large"));
        }
        snap::raw::Decoder::new()
            .decompress_vec(block)
            .map_err(|e| corrupt(&e.to_string()))
    }
}

/// A compressor that compresses data with Zstandard (zstd).
///
/// Its id is `2`, matching the on-disk compression type used by
/// canonical LevelDB for zstd. Only available when the `zstd` feature is enabled, and not
/// registered by default, since zlib shares its id: register it with `Options::compressor`
/// or `Options::register_compressor`.
#[cfg(feature = "zstd")]
#[derive(Debug, Clone, Copy, Default)]
pub struct ZstdCompressor;

#[cfg(feature = "zstd")]
impl ZstdCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::new(2).unwrap();
}

#[cfg(feature = "zstd")]
impl Compressor for ZstdCompressor {
    fn id(&self) -> NonZeroU8 {
        Self::ID
    }

    fn decode_weight(&self) -> usize {
        3
    }

    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        self.encode_with(block, &mut Scratch::default())
    }

    fn encode_with(&self, block: &[u8], scratch: &mut Scratch) -> crate::Result<Vec<u8>> {
        let fail = |e| crate::Error::with_source(crate::ErrorKind::Io, "zstd encode failed", e);
        scratch.with(
            || zstd::bulk::Compressor::new(3),
            |compressor| match compressor {
                Ok(compressor) => compressor.compress(block).map_err(fail),
                Err(_) => zstd::bulk::compress(block, 3).map_err(fail),
            },
        )
    }

    fn decode(&self, block: &[u8], limit: usize) -> crate::Result<Vec<u8>> {
        self.decode_with(block, limit, &mut Scratch::default())
    }

    fn decode_with(
        &self,
        block: &[u8],
        limit: usize,
        scratch: &mut Scratch,
    ) -> crate::Result<Vec<u8>> {
        let fail =
            |e: std::io::Error| crate::Error::new(crate::ErrorKind::Corruption, &e.to_string());
        scratch.with(
            zstd::bulk::Decompressor::new,
            |decompressor| match decompressor {
                Ok(decompressor) => decompressor.decompress(block, limit).map_err(fail),
                Err(_) => zstd::bulk::decompress(block, limit).map_err(fail),
            },
        )
    }
}

/// The zlib level a [`ZlibCompressor`] or [`RawDeflateCompressor`] uses unless given another.
#[cfg(feature = "zlib")]
pub const DEFAULT_ZLIB_LEVEL: u8 = 6;

/// A compressor that writes zlib streams (deflate with the zlib header and checksum).
///
/// Its id is `2`, the id some LevelDB forks store zlib blocks under. Canonical
/// LevelDB uses `2` for zstd, so it is not registered by default: register it with
/// [`Options::register_compressor`](crate::Options::register_compressor) or select it with
/// [`Options::compressor`](crate::Options::compressor), and not together with
/// `ZstdCompressor`. Only available when the `zlib` feature is enabled.
#[cfg(feature = "zlib")]
#[derive(Debug, Clone, Copy)]
pub struct ZlibCompressor {
    level: u8,
}

#[cfg(feature = "zlib")]
impl ZlibCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::new(2).unwrap();

    /// A zlib compressor at `level`, from 0 (store) to 9 (smallest); larger levels are capped at
    /// 9.
    #[must_use]
    pub fn new(level: u8) -> Self {
        Self {
            level: level.min(9),
        }
    }
}

#[cfg(feature = "zlib")]
impl Default for ZlibCompressor {
    fn default() -> Self {
        Self::new(DEFAULT_ZLIB_LEVEL)
    }
}

#[cfg(feature = "zlib")]
impl Compressor for ZlibCompressor {
    fn id(&self) -> NonZeroU8 {
        Self::ID
    }

    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        deflate(block, self.level, true, "zlib", &mut Scratch::default())
    }

    fn encode_with(&self, block: &[u8], scratch: &mut Scratch) -> crate::Result<Vec<u8>> {
        deflate(block, self.level, true, "zlib", scratch)
    }

    fn decode(&self, block: &[u8], limit: usize) -> crate::Result<Vec<u8>> {
        inflate(block, limit, true, "zlib", &mut Scratch::default())
    }

    fn decode_with(
        &self,
        block: &[u8],
        limit: usize,
        scratch: &mut Scratch,
    ) -> crate::Result<Vec<u8>> {
        inflate(block, limit, true, "zlib", scratch)
    }
}

/// A compressor that writes raw deflate streams, with no zlib header or checksum.
///
/// Its id is `4`, the id some LevelDB forks store raw deflate blocks under. It is
/// not registered by default. Only available when the `zlib` feature is enabled.
#[cfg(feature = "zlib")]
#[derive(Debug, Clone, Copy)]
pub struct RawDeflateCompressor {
    level: u8,
}

#[cfg(feature = "zlib")]
impl RawDeflateCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::new(4).unwrap();

    /// A raw deflate compressor at `level`, from 0 (store) to 9 (smallest); larger levels are
    /// capped at 9.
    #[must_use]
    pub fn new(level: u8) -> Self {
        Self {
            level: level.min(9),
        }
    }
}

#[cfg(feature = "zlib")]
impl Default for RawDeflateCompressor {
    fn default() -> Self {
        Self::new(DEFAULT_ZLIB_LEVEL)
    }
}

#[cfg(feature = "zlib")]
impl Compressor for RawDeflateCompressor {
    fn id(&self) -> NonZeroU8 {
        Self::ID
    }

    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        deflate(
            block,
            self.level,
            false,
            "raw deflate",
            &mut Scratch::default(),
        )
    }

    fn encode_with(&self, block: &[u8], scratch: &mut Scratch) -> crate::Result<Vec<u8>> {
        deflate(block, self.level, false, "raw deflate", scratch)
    }

    fn decode(&self, block: &[u8], limit: usize) -> crate::Result<Vec<u8>> {
        inflate(block, limit, false, "raw deflate", &mut Scratch::default())
    }

    fn decode_with(
        &self,
        block: &[u8],
        limit: usize,
        scratch: &mut Scratch,
    ) -> crate::Result<Vec<u8>> {
        inflate(block, limit, false, "raw deflate", scratch)
    }
}

#[cfg(feature = "zlib")]
struct DeflateStream {
    compress: flate2::Compress,
    level: u8,
    zlib_header: bool,
}

#[cfg(feature = "zlib")]
impl DeflateStream {
    fn new(level: u8, zlib_header: bool) -> DeflateStream {
        DeflateStream {
            compress: flate2::Compress::new(
                flate2::Compression::new(u32::from(level)),
                zlib_header,
            ),
            level,
            zlib_header,
        }
    }
}

#[cfg(feature = "zlib")]
fn deflate(
    block: &[u8],
    level: u8,
    zlib_header: bool,
    codec: &str,
    scratch: &mut Scratch,
) -> crate::Result<Vec<u8>> {
    scratch.with(
        || DeflateStream::new(level, zlib_header),
        |stream| {
            if stream.level == level && stream.zlib_header == zlib_header {
                stream.compress.reset();
            } else {
                *stream = DeflateStream::new(level, zlib_header);
            }
            deflate_into(block, &mut stream.compress, codec)
        },
    )
}

#[cfg(feature = "zlib")]
fn deflate_into(
    block: &[u8],
    compress: &mut flate2::Compress,
    codec: &str,
) -> crate::Result<Vec<u8>> {
    use flate2::{FlushCompress, Status};
    let mut out = Vec::with_capacity(
        block
            .len()
            .saturating_add(block.len() / 1000)
            .saturating_add(64),
    );
    loop {
        let consumed = usize::try_from(compress.total_in()).unwrap_or(block.len());
        let status = compress
            .compress_vec(
                block.get(consumed..).unwrap_or_default(),
                &mut out,
                FlushCompress::Finish,
            )
            .map_err(|e| codec_error(codec, "compress", &e))?;
        if status == Status::StreamEnd {
            return Ok(out);
        }
        out.reserve(out.capacity().max(64));
    }
}

#[cfg(feature = "zlib")]
fn inflate(
    block: &[u8],
    limit: usize,
    zlib_header: bool,
    codec: &str,
    scratch: &mut Scratch,
) -> crate::Result<Vec<u8>> {
    scratch.with(
        || flate2::Decompress::new(zlib_header),
        |decompress| {
            decompress.reset(zlib_header);
            inflate_into(block, limit, codec, decompress)
        },
    )
}

#[cfg(feature = "zlib")]
fn inflate_into(
    block: &[u8],
    limit: usize,
    codec: &str,
    decompress: &mut flate2::Decompress,
) -> crate::Result<Vec<u8>> {
    use flate2::{FlushDecompress, Status};
    let mut out = Vec::with_capacity(block.len().saturating_mul(4).clamp(64, limit.max(64)));
    loop {
        let consumed = usize::try_from(decompress.total_in()).unwrap_or(block.len());
        let rest = block.get(consumed..).unwrap_or_default();
        let status = decompress
            .decompress_vec(rest, &mut out, FlushDecompress::Finish)
            .map_err(|e| codec_error(codec, "corrupted", &e))?;
        if status == Status::StreamEnd {
            if out.len() > limit {
                return Err(too_large(codec));
            }
            if out.capacity().saturating_sub(out.len()) > out.len() / 8 {
                out.shrink_to_fit();
            }
            return Ok(out);
        }
        if out.len() < out.capacity() {
            return Err(crate::Error::new(
                crate::ErrorKind::Corruption,
                &format!("corrupted {codec} block contents: truncated stream"),
            ));
        }
        if out.len() >= limit {
            return Err(too_large(codec));
        }
        out.reserve_exact(out.capacity().min(limit.saturating_sub(out.len())).max(1));
    }
}

#[cfg(feature = "zlib")]
fn too_large(codec: &str) -> crate::Error {
    crate::Error::new(
        crate::ErrorKind::Corruption,
        &format!("corrupted {codec} block contents: larger than the block size limit"),
    )
}

#[cfg(feature = "zlib")]
fn codec_error(codec: &str, what: &str, error: &dyn std::fmt::Display) -> crate::Error {
    crate::Error::new(
        crate::ErrorKind::Corruption,
        &format!("{what} {codec} block contents: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_one_scratch_serves_many_blocks_and_compressors() {
        let mut compressors: Vec<Box<dyn Compressor>> = vec![Box::new(SnappyCompressor)];
        #[cfg(feature = "zlib")]
        {
            compressors.push(Box::new(ZlibCompressor::default()));
            compressors.push(Box::new(RawDeflateCompressor::default()));
        }
        #[cfg(feature = "zstd")]
        compressors.push(Box::new(ZstdCompressor));
        let mut encode_scratch = Scratch::default();
        let mut decode_scratch = Scratch::default();
        for round in 0..3u8 {
            for compressor in &compressors {
                let data: Vec<u8> = (0..5000u32)
                    .map(|i| u8::try_from(i % 13).unwrap_or(0).wrapping_add(round))
                    .collect();
                let encoded = compressor.encode_with(&data, &mut encode_scratch).unwrap();
                let decoded = compressor
                    .decode_with(&encoded, DEFAULT_MAX_BLOCK_SIZE, &mut decode_scratch)
                    .unwrap();
                assert_eq!(decoded, data);
                let damaged = &encoded[..encoded.len() / 2];
                assert!(
                    compressor
                        .decode_with(damaged, DEFAULT_MAX_BLOCK_SIZE, &mut decode_scratch)
                        .is_err()
                );
                let again = compressor
                    .decode_with(&encoded, DEFAULT_MAX_BLOCK_SIZE, &mut decode_scratch)
                    .unwrap();
                assert_eq!(again, data);
            }
        }
    }

    #[cfg(feature = "zlib")]
    #[test]
    fn test_inflated_blocks_do_not_keep_spare_capacity() {
        for len in [0usize, 1, 100, 4096, 70_000, 300_000] {
            let data: Vec<u8> = (0..len).map(|i| u8::try_from(i % 7).unwrap_or(0)).collect();
            for compressor in [
                &ZlibCompressor::default() as &dyn Compressor,
                &RawDeflateCompressor::default(),
            ] {
                let encoded = compressor.encode(&data).unwrap();
                let decoded = compressor.decode(&encoded, DEFAULT_MAX_BLOCK_SIZE).unwrap();
                assert_eq!(decoded, data);
                assert!(decoded.capacity() <= decoded.len() + decoded.len() / 8);
            }
        }
    }

    #[cfg(feature = "zlib")]
    #[test]
    fn test_zlib_decode_enforces_the_limit_and_rejects_truncation() {
        let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        for compressor in [
            &ZlibCompressor::default() as &dyn Compressor,
            &RawDeflateCompressor::default(),
        ] {
            let encoded = compressor.encode(&data).unwrap();
            assert_eq!(compressor.decode(&encoded, data.len()).unwrap(), data);
            let over = compressor.decode(&encoded, data.len() - 1).unwrap_err();
            assert_eq!(over.kind(), crate::ErrorKind::Corruption);
            let cut = compressor
                .decode(&encoded[..encoded.len() / 2], DEFAULT_MAX_BLOCK_SIZE)
                .unwrap_err();
            assert_eq!(cut.kind(), crate::ErrorKind::Corruption);
            assert_eq!(
                compressor
                    .decode(&compressor.encode(&[]).unwrap(), 0)
                    .unwrap(),
                b""
            );
        }
    }

    #[cfg(feature = "zlib")]
    #[test]
    fn test_a_shared_scratch_encodes_each_block_as_a_fresh_stream_would() {
        let blocks = [
            b"first block first block first block".repeat(30),
            b"second".repeat(200),
            Vec::new(),
            b"third block".repeat(50),
        ];
        let mut scratch = Scratch::default();
        for compressor in [
            &ZlibCompressor::new(6) as &dyn Compressor,
            &RawDeflateCompressor::new(6),
            &RawDeflateCompressor::new(1),
            &ZlibCompressor::new(9),
        ] {
            for block in &blocks {
                let reused = compressor.encode_with(block, &mut scratch).unwrap();
                assert_eq!(reused, compressor.encode(block).unwrap());
                assert_eq!(
                    &compressor.decode(&reused, DEFAULT_MAX_BLOCK_SIZE).unwrap(),
                    block
                );
            }
        }
    }

    #[cfg(feature = "zlib")]
    #[test]
    fn test_zlib_compressors_roundtrip_under_their_fork_ids() {
        let data = b"zlib zlib zlib zlib zlib zlib zlib zlib zlib zlib zlib".repeat(20);
        let zlib = ZlibCompressor::default();
        let raw = RawDeflateCompressor::new(9);
        assert_eq!((zlib.id().get(), raw.id().get()), (2, 4));
        for compressor in [&zlib as &dyn Compressor, &raw] {
            let encoded = compressor.encode(&data).unwrap();
            assert!(encoded.len() < data.len());
            assert_eq!(
                compressor.decode(&encoded, DEFAULT_MAX_BLOCK_SIZE).unwrap(),
                data
            );
        }
        let zlib_stream = zlib.encode(&data).unwrap();
        assert_eq!(zlib_stream[0] & 0x0f, 8, "a zlib header names deflate");
    }

    #[cfg(feature = "zlib")]
    #[test]
    fn test_zlib_decode_garbage_is_corruption() {
        for compressor in [
            &ZlibCompressor::default() as &dyn Compressor,
            &RawDeflateCompressor::default(),
        ] {
            let res = compressor.decode(&[0xff; 11], DEFAULT_MAX_BLOCK_SIZE);
            assert_eq!(
                res.err().map(|e| e.kind()),
                Some(crate::ErrorKind::Corruption)
            );
        }
    }

    #[cfg(feature = "zlib")]
    #[test]
    fn test_zlib_compressors_are_not_registered_by_default() {
        let list = crate::options::CompressorList::default();
        assert!(!list.contains(RawDeflateCompressor::ID));
        assert!(!list.contains(ZlibCompressor::ID));
    }

    #[test]
    fn test_snappy_decode_rejects_huge_declared_length() {
        let block = [0xff, 0xff, 0xff, 0xff, 0x0f, 0x00];
        let res = SnappyCompressor.decode(&block, DEFAULT_MAX_BLOCK_SIZE);
        assert_eq!(
            res.err().map(|e| e.kind()),
            Some(crate::ErrorKind::Corruption)
        );
    }

    #[test]
    fn test_snappy_decode_garbage_is_corruption() {
        let res = SnappyCompressor.decode(&[0xff; 11], DEFAULT_MAX_BLOCK_SIZE);
        assert_eq!(
            res.err().map(|e| e.kind()),
            Some(crate::ErrorKind::Corruption)
        );
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_compressor_id() {
        assert_eq!(ZstdCompressor::ID.get(), 2);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_compressor_roundtrip() {
        let compressor = ZstdCompressor;
        let data = b"Hello, zstd compression in LevelDB! \
                     This is a test of the round-trip encode/decode path."
            .to_vec();
        let encoded = compressor.encode(&data).unwrap();
        assert_ne!(encoded, data);
        let decoded = compressor.decode(&encoded, DEFAULT_MAX_BLOCK_SIZE).unwrap();
        assert_eq!(decoded, data);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_compressor_empty_input() {
        let compressor = ZstdCompressor;
        let data = Vec::new();
        let encoded = compressor.encode(&data).unwrap();
        let decoded = compressor.decode(&encoded, DEFAULT_MAX_BLOCK_SIZE).unwrap();
        assert_eq!(decoded, data);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_is_not_registered_by_default() {
        let list = crate::options::CompressorList::default();
        assert!(list.contains(SnappyCompressor::ID));
        assert!(!list.contains(ZstdCompressor::ID));
    }
}
