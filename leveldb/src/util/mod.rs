pub(crate) mod cache;
pub(crate) mod cmp;
pub(crate) mod coding;
/// The compression interface and the built-in compressors.
pub mod compressor;
pub(crate) mod crc;
pub(crate) mod error;
pub(crate) mod iterator;
pub(crate) mod key_types;
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) mod types;
