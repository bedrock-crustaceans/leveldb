/// Custom compression method
///
/// ```
/// # use rusty_leveldb::{Compressor, CompressorId};
///
/// #[derive(Debug, Clone, Copy, Default)]
/// pub struct CustomCompressor;
///
/// impl CompressorId for CustomCompressor {
///     // a unique id to identify what compressor should DB use
///     const ID: u8 = 42;
/// }
///
/// impl Compressor for CustomCompressor {
///     fn encode(&self, block: Vec<u8>) -> rusty_leveldb::Result<Vec<u8>> {
///         // Do something
///         Ok(block)
///     }
///
///     fn decode(&self, block: Vec<u8>) -> rusty_leveldb::Result<Vec<u8>> {
///         // Do something
///         Ok(block)
///     }
/// }
/// ```
///
/// See [crate::CompressorList] for usage
pub trait Compressor {
    fn encode(&self, block: Vec<u8>) -> crate::Result<Vec<u8>>;

    fn decode(&self, block: Vec<u8>) -> crate::Result<Vec<u8>>;
}

/// Set default compressor id
pub trait CompressorId {
    const ID: u8;
}

/// A compressor that do **Nothing**
///
/// It default id is `0`
#[derive(Debug, Clone, Copy, Default)]
pub struct NoneCompressor;

impl CompressorId for NoneCompressor {
    const ID: u8 = 0;
}

impl Compressor for NoneCompressor {
    fn encode(&self, block: Vec<u8>) -> crate::Result<Vec<u8>> {
        Ok(block)
    }

    fn decode(&self, block: Vec<u8>) -> crate::Result<Vec<u8>> {
        Ok(block)
    }
}

/// A compressor that compress data with Google's Snappy
///
/// It default id is `1`
#[derive(Debug, Clone, Copy, Default)]
pub struct SnappyCompressor;

impl CompressorId for SnappyCompressor {
    const ID: u8 = 1;
}

impl Compressor for SnappyCompressor {
    fn encode(&self, block: Vec<u8>) -> crate::Result<Vec<u8>> {
        Ok(snap::raw::Encoder::new().compress_vec(&block)?)
    }

    fn decode(&self, block: Vec<u8>) -> crate::Result<Vec<u8>> {
        snap::raw::Decoder::new()
            .decompress_vec(&block)
            .map_err(|e| crate::Status {
                code: crate::StatusCode::Corruption,
                err: format!("corrupted compressed block contents: {}", e),
            })
    }
}

/// A compressor that compresses data with Zstandard (zstd).
///
/// Its default id is `2`, matching the on-disk compression type used by
/// canonical LevelDB for zstd. Only available when the `zstd` feature is enabled.
#[cfg(feature = "zstd")]
#[derive(Debug, Clone, Copy, Default)]
pub struct ZstdCompressor;

#[cfg(feature = "zstd")]
impl CompressorId for ZstdCompressor {
    const ID: u8 = 2;
}

#[cfg(feature = "zstd")]
impl Compressor for ZstdCompressor {
    fn encode(&self, block: Vec<u8>) -> crate::Result<Vec<u8>> {
        zstd::bulk::compress(&block, 3).map_err(|e| crate::Status {
            code: crate::StatusCode::CompressionError,
            err: e.to_string(),
        })
    }

    fn decode(&self, block: Vec<u8>) -> crate::Result<Vec<u8>> {
        // Use a generous capacity limit; zstd embeds the original size in the
        // frame header so the decompressor knows the exact output length.
        zstd::bulk::decompress(&block, 128 * 1024 * 1024).map_err(|e| crate::Status {
            code: crate::StatusCode::Corruption,
            err: e.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snappy_decode_garbage_is_corruption() {
        let res = SnappyCompressor.decode(vec![0xff; 11]);
        assert_eq!(
            res.err().map(|e| e.code),
            Some(crate::StatusCode::Corruption)
        );
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_compressor_id() {
        assert_eq!(ZstdCompressor::ID, 2);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_compressor_roundtrip() {
        let compressor = ZstdCompressor;
        let data = b"Hello, zstd compression in LevelDB! \
                     This is a test of the round-trip encode/decode path."
            .to_vec();
        let encoded = compressor.encode(data.clone()).unwrap();
        // Encoded output should differ from the input (it has a zstd frame header).
        assert_ne!(encoded, data);
        let decoded = compressor.decode(encoded).unwrap();
        assert_eq!(decoded, data);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_compressor_empty_input() {
        let compressor = ZstdCompressor;
        let data = Vec::new();
        let encoded = compressor.encode(data.clone()).unwrap();
        let decoded = compressor.decode(encoded).unwrap();
        assert_eq!(decoded, data);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_registered_in_default_compressor_list() {
        let list = crate::options::CompressorList::default();
        assert!(list.is_set(0), "NoneCompressor should be at id 0");
        assert!(list.is_set(1), "SnappyCompressor should be at id 1");
        assert!(list.is_set(2), "ZstdCompressor should be at id 2");
        // Verify decode dispatch resolves for id 2.
        let compressor = list.get(2).unwrap();
        let data = b"test data for compressor list dispatch".to_vec();
        let encoded = compressor.encode(data.clone()).unwrap();
        let decoded = compressor.decode(encoded).unwrap();
        assert_eq!(decoded, data);
    }
}
