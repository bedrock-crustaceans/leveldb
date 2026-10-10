//! rusty-leveldb is a reimplementation of LevelDB in pure rust. It depends only on a few crates,
//! and is very close to the original, implementation-wise. The external API is relatively small
//! and should be easy to use.
//!
//! ```
//! use rusty_leveldb::{LdbIterator, WriteBatch, DB};
//!
//! let opt = rusty_leveldb::in_memory();
//! let db = DB::open("mydatabase", opt).unwrap();
//!
//! db.put(b"Hello", b"World").unwrap();
//! assert_eq!(b"World", &*db.get(b"Hello").unwrap());
//!
//! // A batch is applied atomically.
//! let mut batch = WriteBatch::new();
//! batch.put(b"Goodbye", b"World");
//! batch.delete(b"Hello");
//! db.write(batch, false).unwrap();
//!
//! let mut iter = db.new_iter().unwrap();
//! // Note: For efficiency reasons, it's recommended to use advance() and current() instead of
//! // next() when iterating over many elements.
//! assert_eq!((b"Goodbye".to_vec(), b"World".to_vec()), iter.next().unwrap());
//! assert!(iter.next().is_none());
//! // The iteration may also end at a read error (e.g. a corrupt block): check for one.
//! iter.status().unwrap();
//!
//! db.close().unwrap();
//! ```
//!
//! # Reads and errors
//!
//! [`DB::get`] returns `None` both for a missing key and for a failed read (e.g. a corrupt
//! block). [`DB::try_get`], [`DB::get_into`] and [`DB::get_at`] return a `Result` that tells the
//! two apart.
//! Likewise, a [`DBIterator`] that hits a read error stops as if at the end: check
//! [`LdbIterator::status`], or iterate with [`DBIterator::try_next`].
//!
//! # Closing
//!
//! [`DB::close`] flushes the memtable to a table file and releases the database lock, so the
//! database can be reopened while the handle is still alive. Dropping the handle releases the lock
//! too, but leaves the memtable's contents in the write-ahead log, to be recovered on reopen.
//!
//! # Compaction
//!
//! By default a background thread compacts the database. [`Options::compaction_mode`] can instead
//! run compactions on the writing thread ([`CompactionMode::Inline`]) or leave level compactions
//! to the caller ([`CompactionMode::Manual`]): [`DB::maybe_compact`] catches up fully,
//! [`DB::compact_step`] works for a bounded time, and [`DB::compact_range`] compacts a key range.
//!
//! [`DB::get_property`] reports LevelDB's `leveldb.*` properties, such as the number of files at
//! each level and compaction statistics:
//!
//! ```
//! use std::time::Duration;
//! use rusty_leveldb::{CompactionMode, Options, DB};
//!
//! let opt = Options {
//!     compaction_mode: CompactionMode::Manual,
//!     ..rusty_leveldb::in_memory()
//! };
//! let db = DB::open("manual", opt).unwrap();
//! db.put(b"key", b"value").unwrap();
//! db.flush().unwrap();
//!
//! let files = db.get_property("leveldb.num-files-at-level0").unwrap();
//! println!("{files} files in level 0");
//! // Spend at most about a millisecond per call, e.g. once per frame.
//! while db.compact_step(Duration::from_millis(1)).unwrap() {}
//! db.compact_range(None, None).unwrap();
//! println!("{}", db.get_property("leveldb.stats").unwrap());
//! ```
//!
//! [`DB::get`]: DBInner::get
//! [`DB::try_get`]: DBInner::try_get
//! [`DB::get_into`]: DBInner::get_into
//! [`DB::get_at`]: DBInner::get_at
//! [`DB::maybe_compact`]: DBInner::maybe_compact
//! [`DB::compact_step`]: DBInner::compact_step
//! [`DB::compact_range`]: DBInner::compact_range
//! [`DB::get_property`]: DBInner::get_property

#![allow(dead_code)]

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

/// Compiles and runs the README's examples as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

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
