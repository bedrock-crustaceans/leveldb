//! rusty-leveldb is a reimplementation of LevelDB in pure rust. It depends only on a few crates,
//! and is very close to the original, implementation-wise. The external API is relatively small
//! and should be easy to use.
//!
//! ```
//! use rusty_leveldb::{DB, DBIterator, LdbIterator, Options};
//!
//! let opt = rusty_leveldb::in_memory();
//! let mut db = DB::open("mydatabase", opt).unwrap();
//!
//! db.put(b"Hello", b"World").unwrap();
//! assert_eq!(b"World", &*db.get(b"Hello").unwrap());
//!
//! let mut iter = db.new_iter().unwrap();
//! // Note: For efficiency reasons, it's recommended to use advance() and current() instead of
//! // next() when iterating over many elements.
//! assert_eq!((b"Hello".to_vec(), b"World".to_vec()), iter.next().unwrap());
//!
//! db.delete(b"Hello").unwrap();
//! db.flush().unwrap();
//! ```
//!

#![allow(dead_code)]

#[cfg(feature = "fs")]
extern crate errno;

#[cfg(feature = "fs")]
extern crate fs2;

extern crate integer_encoding;
extern crate rand;
extern crate snap;

#[cfg(test)]
#[macro_use]
extern crate time_test;

// Exactly one async backend may be active at a time: the shared `asyncdb` module refers to the
// per-backend `AsyncDB` type (with its `offload`/`db_handle` primitives) by unqualified path, so
// two backends would produce conflicting definitions. Fail with a clear message rather than a
// cryptic error. Cargo unifies features across a build, so this also applies to two crates in one
// dependency graph (or workspace) that each pick a different backend.
#[cfg(any(
    all(feature = "asyncdb-tokio", feature = "asyncdb-async-std"),
    all(feature = "asyncdb-tokio", feature = "asyncdb-agnostic"),
    all(feature = "asyncdb-async-std", feature = "asyncdb-agnostic"),
))]
compile_error!(
    "Only one async backend may be enabled at a time: choose exactly one of \
     `asyncdb-tokio` (default `async`), `asyncdb-async-std`, or `asyncdb-agnostic`."
);

#[cfg(any(
    feature = "asyncdb-tokio",
    feature = "asyncdb-async-std",
    feature = "asyncdb-agnostic"
))]
mod asyncdb;
#[cfg(any(
    feature = "asyncdb-tokio",
    feature = "asyncdb-async-std",
    feature = "asyncdb-agnostic"
))]
pub use asyncdb::{AsyncIter, SnapshotRef};

mod db;
mod log;
mod options;
mod table;
mod util;

pub mod env;

pub use db::infolog;
pub use util::compressor;

#[cfg(feature = "asyncdb-agnostic")]
pub use asyncdb::agnostic::AsyncDB;
#[cfg(feature = "asyncdb-async-std")]
pub use asyncdb::async_std::AsyncDB;
#[cfg(feature = "asyncdb-tokio")]
pub use asyncdb::tokio::AsyncDB;
pub use db::db_impl::{destroy_db, repair_db, DBInner, DB};
pub use db::db_iter::DBIterator;
pub use db::snapshot::Snapshot;
pub use db::write_batch::WriteBatch;
pub use util::compressor::{Compressor, CompressorId};

#[cfg(feature = "fs")]
pub use env::disk_env::PosixDiskEnv;

pub use env::mem_env::MemEnv;
pub use options::{in_memory, CompactionMode, CompressorList, Options};
pub use table::filter::{BloomPolicy, FilterPolicy};
pub use util::cmp::{Cmp, DefaultCmp};
pub use util::error::{Result, Status, StatusCode};
pub use util::skipmap::SkipMap;
pub use util::types::LdbIterator;
