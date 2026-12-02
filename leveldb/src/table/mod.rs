//! The SSTable (on-disk table) format layer: blocks, block builders/readers, filters, and the
//! table builder/reader themselves. Depends only on `crate::util` and `crate::options`/`crate::env`
//! (for reading/writing files); must not depend on `crate::db`.

pub(crate) mod block;
pub(crate) mod block_builder;
pub(crate) mod blockhandle;
pub(crate) mod filter;
pub(crate) mod filter_block;
pub(crate) mod format;
pub(crate) mod table_block;
pub(crate) mod table_builder;
pub(crate) mod table_open;
pub(crate) mod table_reader;
