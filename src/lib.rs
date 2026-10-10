//! rusty-leveldb is a reimplementation of LevelDB in pure rust. It depends only on a few crates,
//! and is very close to the original, implementation-wise. The external API is relatively small
//! and should be easy to use.
//!
//! ```
//! use rusty_leveldb::{Options, WriteBatch, DB};
//!
//! let opt = Options::in_memory();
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
//! // `entries()` makes a standard iterator; a read error (e.g. a corrupt block) ends it as its
//! // last item.
//! for entry in db.new_iter().unwrap().entries() {
//!     let (key, value) = entry.unwrap();
//!     assert_eq!((&key[..], &value[..]), (&b"Goodbye"[..], &b"World"[..]));
//! }
//!
//! // An iterator is also a cursor that can seek and move backwards.
//! let mut iter = db.new_iter().unwrap();
//! iter.seek(b"Goodbye");
//! assert_eq!(iter.key(), Some(&b"Goodbye"[..]));
//! assert_eq!(iter.value(), Some(&b"World"[..]));
//! assert!(!iter.next());
//! // The iteration may also end at a read error: check for one.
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
//! [`DBIterator::status`], or iterate with [`DBIterator::try_next`] or
//! [`DBIterator::entries`].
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

#[cfg(feature = "fs")]
extern crate fs2;

extern crate integer_encoding;
extern crate rand;
extern crate snap;

#[cfg(test)]
#[macro_use]
extern crate time_test;

// Exactly one async backend may be active at a time: the shared `asyncdb` module imports the
// per-backend `Backend` type (with its `offload` primitive) by unqualified name, so two backends
// would produce conflicting definitions. Fail with a clear message rather than a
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
pub use asyncdb::{AsyncDB, AsyncIter};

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

pub use db::db_impl::{destroy_db, repair_db, DB};
pub use db::db_iter::DBIterator;
pub use db::infolog::Logger;
pub use db::snapshot::Snapshot;
pub use db::write_batch::{BatchOp, WriteBatch};
pub use util::compressor::{Compressor, CompressorId};

#[cfg(feature = "fs")]
pub use env::disk_env::PosixDiskEnv;

pub use env::mem_env::MemEnv;
pub use options::{in_memory, CompactionMode, CompressorList, Options};
pub use table::filter::{BloomPolicy, FilterPolicy, SharedFilterPolicy};
pub use util::cmp::{Cmp, DefaultCmp};
pub use util::error::{Result, Status, StatusCode};
pub use util::types::SequenceNumber;

/// Internals exposed for the crate's benchmarks; not part of the API.
#[doc(hidden)]
pub mod __internal {
    pub use crate::util::skipmap::SkipMap;
}
