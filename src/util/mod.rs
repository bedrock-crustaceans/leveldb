//! Low-level, dependency-free utility modules shared across the table, db, and env layers.
//!
//! Everything here is intentionally leaf-level: these modules must not depend on `crate::table`,
//! `crate::db`, or `crate::env` (dependency direction points the other way).

// Has items that only tests use and that are not yet compiled for tests only.
#[allow(dead_code)]
pub(crate) mod cache;
// Has items that only tests use and that are not yet compiled for tests only.
#[allow(dead_code)]
pub(crate) mod cmp;
pub mod compressor;
pub(crate) mod crc;
pub(crate) mod error;
pub(crate) mod key_types;
pub(crate) mod merging_iter;
// Has items that only tests use and that are not yet compiled for tests only.
#[allow(dead_code)]
pub(crate) mod skipmap;
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) mod types;
