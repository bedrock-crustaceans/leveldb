use std::num::NonZeroU8;

/// The on-disk compression type of a block stored uncompressed. It is part of the table format, so
/// no compressor can be registered under it.
pub(crate) const NO_COMPRESSION: u8 = 0;

/// Custom compression method
///
/// ```
/// # use std::num::NonZeroU8;
/// # use rusty_leveldb::{Compressor, CompressorId};
///
/// #[derive(Debug, Clone, Copy, Default)]
/// pub struct CustomCompressor;
///
/// impl CompressorId for CustomCompressor {
///     // The compression type stored with each block this compressor writes.
///     const ID: NonZeroU8 = NonZeroU8::new(42).unwrap();
/// }
///
/// impl Compressor for CustomCompressor {
///     fn encode(&self, block: &[u8]) -> rusty_leveldb::Result<Vec<u8>> {
///         // Do something
///         Ok(block.to_vec())
///     }
///
///     fn decode(&self, block: &[u8]) -> rusty_leveldb::Result<Vec<u8>> {
///         // Do something
///         Ok(block.to_vec())
///     }
/// }
/// ```
///
/// Compressors are shared by every thread using a database, hence `Send + Sync`. See
/// [`CompressorList`](crate::CompressorList) for usage.
pub trait Compressor: Send + Sync {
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
    /// for that block. The built-in compressors return `StatusCode::Corruption`.
    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>>;
}

/// The id a compressor is registered under by [`CompressorList::set`](crate::CompressorList::set)
/// and stored with every block it compresses. Id 0 marks uncompressed blocks, so it is not
/// available.
pub trait CompressorId {
    const ID: NonZeroU8;
}

/// A compressor that does **nothing**. Blocks stored uncompressed have the reserved id 0, which
/// [`CompressorList::get`](crate::CompressorList::get) always resolves to this compressor.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoneCompressor;

impl Compressor for NoneCompressor {
    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        Ok(block.to_vec())
    }

    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        Ok(block.to_vec())
    }
}

/// A compressor that compress data with Google's Snappy
///
/// Its id is `1`, as in LevelDB.
#[derive(Debug, Clone, Copy, Default)]
pub struct SnappyCompressor;

impl CompressorId for SnappyCompressor {
    const ID: NonZeroU8 = NonZeroU8::MIN;
}

impl Compressor for SnappyCompressor {
    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        Ok(snap::raw::Encoder::new().compress_vec(block)?)
    }

    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        snap::raw::Decoder::new()
            .decompress_vec(block)
            .map_err(|e| {
                crate::Status::new(
                    crate::StatusCode::Corruption,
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
impl CompressorId for ZstdCompressor {
    const ID: NonZeroU8 = NonZeroU8::new(2).unwrap();
}

#[cfg(feature = "zstd")]
impl Compressor for ZstdCompressor {
    fn encode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        zstd::bulk::compress(block, 3)
            .map_err(|e| crate::Status::new(crate::StatusCode::CompressionError, &e.to_string()))
    }

    fn decode(&self, block: &[u8]) -> crate::Result<Vec<u8>> {
        // Use a generous capacity limit; zstd embeds the original size in the
        // frame header so the decompressor knows the exact output length.
        zstd::bulk::decompress(block, 128 * 1024 * 1024)
            .map_err(|e| crate::Status::new(crate::StatusCode::Corruption, &e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snappy_decode_garbage_is_corruption() {
        let res = SnappyCompressor.decode(&[0xff; 11]);
        assert_eq!(
            res.err().map(|e| e.code),
            Some(crate::StatusCode::Corruption)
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
