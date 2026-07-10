//! The database engine layer: the `DB` implementation, iterators, the memtable, the version set,
//! the write-ahead log reader/writer glue, and friends. Depends on `crate::table` and `crate::env`;
//! nothing outside `crate::db` should depend back into it except via the crate's public re-exports.

#[macro_use]
pub mod infolog;

pub(crate) mod db_impl;
pub(crate) mod db_iter;
pub(crate) mod memtable;
pub(crate) mod snapshot;
pub(crate) mod table_cache;
pub(crate) mod version;
pub(crate) mod version_edit;
pub(crate) mod version_set;
pub(crate) mod write_batch;
