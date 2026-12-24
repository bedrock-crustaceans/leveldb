#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use std::any::Any;
use std::num::NonZeroU8;
use std::sync::Arc;

pub(crate) const NO_COMPRESSION: u8 = 0;

/// A compression method for table blocks. Implementations must be `Send + Sync`.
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
/// Register one with [`Options::register_compressor`](crate::Options::register_compressor) or
/// select it with [`Options::compressor`](crate::Options::compressor). One chosen at run time can be
/// passed as an `Arc<dyn Compressor>` or `Box<dyn Compressor>`.
pub trait Compressor: Send + Sync {
    /// The compression type stored with every block this compressor writes. Id 0 marks
    /// uncompressed blocks, so it is not available.
    fn id(&self) -> NonZeroU8;

    /// Compresses a table block. The result is kept only if it is more than 1/8 smaller than the
    /// block. Otherwise the block is stored uncompressed.
    ///
    /// # Errors
    ///
    /// Returns an error if the block cannot be compressed. Writing the table then fails.
    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>>;

    /// Like [`encode`](Compressor::encode), with state kept between the blocks of one table.
    /// All calls with the same `scratch` come from one table builder on one thread.
    ///
    /// # Errors
    ///
    /// As for [`encode`](Compressor::encode).
    fn encode_with(&self, block: &[u8], scratch: &mut Scratch) -> crate::Result<Vec<u8>> {
        let _ = scratch;
        self.encode(block)
    }

    /// Decompresses a block produced by `encode` into at most `limit` bytes. See
    /// [`Options::max_block_size`](crate::Options::max_block_size).
    ///
    /// # Errors
    ///
    /// Return an `ErrorKind::Corruption` error if `block` is not valid compressed data or would
    /// decompress to more than `limit` bytes. A repair steps over such blocks, while an error of
    /// any other kind stops it.
    fn decode(&self, block: &[u8], limit: usize) -> crate::Result<Vec<u8>>;

    /// Like [`decode`](Compressor::decode), with state kept between the blocks one owner decodes.
    /// All calls with the same `scratch` come from one owner on one thread. The scratch may have
    /// been used with another compressor.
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

    /// How costly decoding a block is compared with copying it. A block whose stored size times
    /// this weight exceeds
    /// [`Options::inline_decode_limit`](crate::Options::inline_decode_limit) is decoded as a
    /// [`Job`](crate::engine::Job) instead of inline. Defaults to 8.
    /// [`Options::decode_weight`](crate::Options::decode_weight) overrides it per compressor id.
    fn decode_weight(&self) -> usize {
        DEFAULT_DECODE_WEIGHT
    }
}

macro_rules! forward_compressor {
    ($($pointer:ident),*) => {$(
        impl<T: Compressor + ?Sized> Compressor for $pointer<T> {
            fn id(&self) -> NonZeroU8 {
                (**self).id()
            }

            fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
                (**self).encode(block)
            }

            fn encode_with(&self, block: &[u8], scratch: &mut Scratch) -> crate::Result<Vec<u8>> {
                (**self).encode_with(block, scratch)
            }

            fn decode(&self, block: &[u8], limit: usize) -> crate::Result<Vec<u8>> {
                (**self).decode(block, limit)
            }

            fn decode_with(
                &self,
                block: &[u8],
                limit: usize,
                scratch: &mut Scratch,
            ) -> crate::Result<Vec<u8>> {
                (**self).decode_with(block, limit, scratch)
            }

            fn decode_weight(&self) -> usize {
                (**self).decode_weight()
            }
        }
    )*};
}

forward_compressor!(Arc, Box);

/// The default decode weight, also used for blocks whose compressor is not registered.
pub const DEFAULT_DECODE_WEIGHT: usize = 8;

/// State a [`Compressor`] keeps between blocks, passed to [`Compressor::encode_with`] and
/// [`Compressor::decode_with`].
#[derive(Default)]
pub struct Scratch(Option<Box<dyn Any + Send + Sync>>);

impl Scratch {
    /// Runs `f` on the state of type `T`. The state is made with `make` if the scratch holds none
    /// or holds another type.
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

/// The default for [`Options::max_block_size`](crate::Options::max_block_size).
pub const DEFAULT_MAX_BLOCK_SIZE: usize = 128 * 1024 * 1024;

/// A Snappy compressor with id `1`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SnappyCompressor;

impl SnappyCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::MIN;
}

/// The densest element of the format is a copy of 64 bytes stored in 3.
const SNAPPY_MAX_RATIO: usize = 22;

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
        let declared = snap::raw::decompress_len(block).map_err(|e| corrupted("snappy", e))?;
        if declared > limit {
            return Err(too_large("snappy"));
        }
        if declared > block.len().saturating_mul(SNAPPY_MAX_RATIO) {
            return Err(crate::Error::new(
                crate::ErrorKind::Corruption,
                "snappy block declares more bytes than it can hold",
            ));
        }
        snap::raw::Decoder::new()
            .decompress_vec(block)
            .map_err(|e| corrupted("snappy", e))
    }
}

/// A Zstandard compressor with id `2`, the id LevelDB uses for zstd.
///
/// Requires the `zstd` feature. It is not registered by default because zlib shares its id.
/// Register it with `Options::compressor` or `Options::register_compressor`.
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
        let fail = |e: std::io::Error| corrupted("zstd", e);
        if zstd::bulk::Decompressor::upper_bound(block).is_none() {
            return zstd_stream_decode(block, limit).map_err(fail);
        }
        scratch.with(
            zstd::bulk::Decompressor::new,
            |decompressor| match decompressor {
                Ok(decompressor) => decompressor.decompress(block, limit).map_err(fail),
                Err(_) => zstd::bulk::decompress(block, limit).map_err(fail),
            },
        )
    }
}

#[cfg(feature = "zstd")]
fn zstd_stream_decode(block: &[u8], limit: usize) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    let cap = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    let mut out = Vec::with_capacity(block.len().saturating_mul(4).min(limit));
    zstd::stream::read::Decoder::with_buffer(block)?
        .take(cap)
        .read_to_end(&mut out)?;
    if out.len() > limit {
        return Err(std::io::Error::other(
            "zstd block is larger than the block size limit",
        ));
    }
    Ok(out)
}

/// The default level of [`ZlibCompressor`] and [`RawDeflateCompressor`].
#[cfg(feature = "zlib")]
pub const DEFAULT_ZLIB_LEVEL: u8 = 6;

/// A compressor that writes zlib streams, with id `2`.
///
/// Requires the `zlib` feature. It is not registered by default because LevelDB uses id `2` for
/// zstd. Register it with [`Options::register_compressor`](crate::Options::register_compressor)
/// or select it with [`Options::compressor`](crate::Options::compressor), but not together with
/// `ZstdCompressor`.
#[cfg(feature = "zlib")]
#[derive(Debug, Clone, Copy)]
pub struct ZlibCompressor {
    level: u8,
}

#[cfg(feature = "zlib")]
impl ZlibCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::new(2).unwrap();

    /// A zlib compressor at `level`, from 0 (store) to 9 (smallest). Larger levels are capped.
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

/// A compressor that writes raw deflate streams, with id `4`.
///
/// Requires the `zlib` feature. It is not registered by default.
#[cfg(feature = "zlib")]
#[derive(Debug, Clone, Copy)]
pub struct RawDeflateCompressor {
    level: u8,
}

#[cfg(feature = "zlib")]
impl RawDeflateCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::new(4).unwrap();

    /// A raw deflate compressor at `level`, from 0 (store) to 9 (smallest). Larger levels are
    /// capped.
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
            .map_err(|e| {
                let message = format!("{codec} encode failed");
                crate::Error::with_source(crate::ErrorKind::Io, message, e)
            })?;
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
            .map_err(|e| corrupted(codec, e))?;
        if status == Status::StreamEnd {
            if out.len() > limit {
                return Err(too_large(codec));
            }
            return Ok(out);
        }
        if out.len() < out.capacity() {
            return Err(crate::Error::new(
                crate::ErrorKind::Corruption,
                format!("corrupted {codec} block contents: truncated stream"),
            ));
        }
        if out.len() >= limit {
            return Err(too_large(codec));
        }
        out.reserve_exact(out.capacity().min(limit.saturating_sub(out.len())).max(1));
    }
}

fn too_large(codec: &str) -> crate::Error {
    crate::Error::new(
        crate::ErrorKind::Corruption,
        format!("corrupted {codec} block contents: larger than the block size limit"),
    )
}

fn corrupted<E>(codec: &str, error: E) -> crate::Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    crate::Error::with_source(
        crate::ErrorKind::Corruption,
        format!("corrupted {codec} block contents"),
        error,
    )
}

#[cfg(test)]
mod tests;
