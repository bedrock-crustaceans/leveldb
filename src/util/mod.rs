//! Low-level, dependency-free utility modules shared across the table, db, and env layers.
//!
//! Everything here is intentionally leaf-level: these modules must not depend on `crate::table`,
//! `crate::db`, or `crate::env` (dependency direction points the other way).

pub(crate) mod cache;
// `WrappedCmp` is unused.
#[allow(dead_code)]
pub(crate) mod cmp;
pub mod compressor;
pub(crate) mod crc;
pub(crate) mod error;
pub(crate) mod key_types;
pub(crate) mod merging_iter;
// `SkipMap::get_greater_or_equal` is used only by tests.
#[allow(dead_code)]
pub(crate) mod skipmap;
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) mod types;
