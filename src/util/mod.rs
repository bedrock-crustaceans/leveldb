//! Low-level, dependency-free utility modules shared across the table, db, and env layers.
//!
//! Everything here is intentionally leaf-level: these modules must not depend on `crate::table`,
//! `crate::db`, or `crate::env` (dependency direction points the other way).

pub(crate) mod cache;
pub(crate) mod cmp;
pub mod compressor;
pub(crate) mod crc;
pub(crate) mod error;
pub(crate) mod key_types;
pub(crate) mod merging_iter;
pub(crate) mod skipmap;
pub(crate) mod test_util;
pub(crate) mod types;
