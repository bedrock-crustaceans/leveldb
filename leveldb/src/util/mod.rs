//! Low-level, dependency-free utility modules shared across the table, engine and io layers.
//!
//! Everything here is intentionally leaf-level: these modules must not depend on `crate::table`,
//! `crate::engine`, or `crate::io` (dependency direction points the other way).

pub(crate) mod cache;
pub(crate) mod cmp;
/// The compression interface and the built-in compressors.
pub mod compressor;
pub(crate) mod crc;
pub(crate) mod error;
pub(crate) mod iterator;
pub(crate) mod key_types;
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) mod types;
