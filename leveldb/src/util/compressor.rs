use std::num::NonZeroU8;

/// The on-disk compression type of a block stored uncompressed. It is part of the table format, so
/// no compressor can be registered under it.
pub(crate) const NO_COMPRESSION: u8 = 0;

/// Custom compression method
///
/// ```
/// # use std::num::NonZeroU8;
/// # use leveldb::{Compressor, Options};
///
/// pub struct CustomCompressor;
///
/// impl Compressor for CustomCompressor {
///     // The compression type stored with each block this compressor writes.
///     fn id(&self) -> NonZeroU8 {
///         NonZeroU8::new(42).unwrap()
///     }
///
///     fn encode(&self, block: &[u8]) -> leveldb::Result<Vec<u8>> {
///         // Do something
///         Ok(block.to_vec())
///     }
///
///     fn decode(&self, block: &[u8]) -> leveldb::Result<Vec<u8>> {
///         // Do something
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

    /// Decompresses a block that `encode` produced.
    ///
    /// # Errors
    ///
    /// Returns an error if `block` is not valid compressed data, which reading the table reports
    /// for that block. The built-in compressors return `ErrorKind::Corruption`.
    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>>;
}

const MAX_DECOMPRESSED_BLOCK: usize = 128 * 1024 * 1024;

/// A compressor that compress data with Google's Snappy
///
/// Its id is `1`, as in LevelDB.
#[derive(Debug, Clone, Copy, Default)]
pub struct SnappyCompressor;

impl SnappyCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::MIN;
}

impl Compressor for SnappyCompressor {
    fn id(&self) -> NonZeroU8 {
        Self::ID
    }

    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        snap::raw::Encoder::new()
            .compress_vec(block)
            .map_err(|e| crate::Error::with_source(crate::ErrorKind::Io, "snappy encode failed", e))
    }

    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        let corrupt = |detail: &str| {
            crate::Error::new(
                crate::ErrorKind::Corruption,
                &format!("corrupted compressed block contents: {detail}"),
            )
        };
        let declared = snap::raw::decompress_len(block).map_err(|e| corrupt(&e.to_string()))?;
        if declared > MAX_DECOMPRESSED_BLOCK {
            return Err(corrupt("declared length is too large"));
        }
        snap::raw::Decoder::new()
            .decompress_vec(block)
            .map_err(|e| {
                crate::Error::new(
                    crate::ErrorKind::Corruption,
                    &format!("corrupted compressed block contents: {e}"),
                )
            })
    }
}

/// A compressor that compresses data with Zstandard (zstd).
///
/// Its id is `2`, matching the on-disk compression type used by
/// canonical LevelDB for zstd. Only available when the `zstd` feature is enabled.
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

    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        zstd::bulk::compress(block, 3)
            .map_err(|e| crate::Error::with_source(crate::ErrorKind::Io, "zstd encode failed", e))
    }

    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        // Use a generous capacity limit; zstd embeds the original size in the
        // frame header so the decompressor knows the exact output length.
        zstd::bulk::decompress(block, 128 * 1024 * 1024)
            .map_err(|e| crate::Error::new(crate::ErrorKind::Corruption, &e.to_string()))
    }
}

/// The zlib level a [`ZlibCompressor`] or [`RawDeflateCompressor`] uses unless given another.
#[cfg(feature = "zlib")]
pub const DEFAULT_ZLIB_LEVEL: u8 = 6;

/// A compressor that writes zlib streams (deflate with the zlib header and checksum).
///
/// Its id is `2`, the id Minecraft Bedrock's LevelDB fork stores zlib blocks under. Canonical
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

    /// A zlib compressor at `level`, from 0 (store) to 10 (smallest); larger levels are capped at
    /// 10.
    #[must_use]
    pub fn new(level: u8) -> Self {
        Self {
            level: level.min(10),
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
        Ok(miniz_oxide::deflate::compress_to_vec_zlib(
            block, self.level,
        ))
    }

    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        miniz_oxide::inflate::decompress_to_vec_zlib_with_limit(block, MAX_DECOMPRESSED_BLOCK)
            .map_err(|e| inflate_error("zlib", &e))
    }
}

/// A compressor that writes raw deflate streams, with no zlib header or checksum.
///
/// Its id is `4`, the id Minecraft Bedrock's LevelDB fork stores raw deflate blocks under. It is
/// not registered by default. Only available when the `zlib` feature is enabled.
#[cfg(feature = "zlib")]
#[derive(Debug, Clone, Copy)]
pub struct RawDeflateCompressor {
    level: u8,
}

#[cfg(feature = "zlib")]
impl RawDeflateCompressor {
    pub(crate) const ID: NonZeroU8 = NonZeroU8::new(4).unwrap();

    /// A raw deflate compressor at `level`, from 0 (store) to 10 (smallest); larger levels are
    /// capped at 10.
    #[must_use]
    pub fn new(level: u8) -> Self {
        Self {
            level: level.min(10),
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
        Ok(miniz_oxide::deflate::compress_to_vec(block, self.level))
    }

    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        miniz_oxide::inflate::decompress_to_vec_with_limit(block, MAX_DECOMPRESSED_BLOCK)
            .map_err(|e| inflate_error("raw deflate", &e))
    }
}

#[cfg(feature = "zlib")]
fn inflate_error(codec: &str, error: &miniz_oxide::inflate::DecompressError) -> crate::Error {
    crate::Error::new(
        crate::ErrorKind::Corruption,
        &format!("corrupted {codec} block contents: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "zlib")]
    #[test]
    fn test_zlib_compressors_roundtrip_under_their_bedrock_ids() {
        let data = b"zlib zlib zlib zlib zlib zlib zlib zlib zlib zlib zlib".repeat(20);
        let zlib = ZlibCompressor::default();
        let raw = RawDeflateCompressor::new(9);
        assert_eq!((zlib.id().get(), raw.id().get()), (2, 4));
        for compressor in [&zlib as &dyn Compressor, &raw] {
            let encoded = compressor.encode(&data).unwrap();
            assert!(encoded.len() < data.len());
            assert_eq!(compressor.decode(&encoded).unwrap(), data);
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
            let res = compressor.decode(&[0xff; 11]);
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
        #[cfg(not(feature = "zstd"))]
        assert!(!list.contains(ZlibCompressor::ID));
    }

    #[test]
    fn test_snappy_decode_rejects_huge_declared_length() {
        let block = [0xff, 0xff, 0xff, 0xff, 0x0f, 0x00];
        let res = SnappyCompressor.decode(&block);
        assert_eq!(
            res.err().map(|e| e.kind()),
            Some(crate::ErrorKind::Corruption)
        );
    }

    #[test]
    fn test_snappy_decode_garbage_is_corruption() {
        let res = SnappyCompressor.decode(&[0xff; 11]);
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
        // Encoded output should differ from the input (it has a zstd frame header).
        assert_ne!(encoded, data);
        let decoded = compressor.decode(&encoded).unwrap();
        assert_eq!(decoded, data);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_compressor_empty_input() {
        let compressor = ZstdCompressor;
        let data = Vec::new();
        let encoded = compressor.encode(&data).unwrap();
        let decoded = compressor.decode(&encoded).unwrap();
        assert_eq!(decoded, data);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_registered_in_default_compressor_list() {
        let list = crate::options::CompressorList::default();
        assert!(
            list.contains(SnappyCompressor::ID),
            "SnappyCompressor should be at id 1"
        );
        assert!(
            list.contains(ZstdCompressor::ID),
            "ZstdCompressor should be at id 2"
        );
        // Verify decode dispatch resolves for id 2.
        let compressor = list.get(2).unwrap();
        let data = b"test data for compressor list dispatch".to_vec();
        let encoded = compressor.encode(&data).unwrap();
        let decoded = compressor.decode(&encoded).unwrap();
        assert_eq!(decoded, data);
    }
}
