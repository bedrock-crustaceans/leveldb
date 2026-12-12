//! An async LevelDB database on tokio.
//!
//! [`Db`] is a cloneable handle with async methods. One tokio task owns a sans-io
//! [`Engine`](leveldb::engine::Engine) and the handles talk to it over a channel.
//!
//! File operations run through a [`Files`] implementation. Log and MANIFEST appends
//! run inline in the task and everything else on io threads. Flush and compaction jobs run on
//! tokio's blocking pool, so requests are still answered during a compaction.
//!
//! Requests are sent when a method is called, not when its future is polled, and run in call order.
//! Writes are held back instead of failing with `Busy` when too many bytes are waiting
//! ([`Options::max_queued_write_bytes`]), through a [`WriteGate`](leveldb::engine::WriteGate).
//!
//! Dropping the last handle closes the database in the background without flushing.
//! [`Db::close`] flushes and releases the lock first.
//!
//! ```no_run
//! # async fn run() -> leveldb_tokio::Result<()> {
//! use leveldb_tokio::{Db, Options};
//!
//! let options = Options::default().create_if_missing(true);
//! let db = Db::open("data", options).await?;
//! db.put("key", "value").await?;
//! assert_eq!(db.get("key").await?, Some(b"value".to_vec()));
//! # Ok(())
//! # }
//! ```
//!
//! `iter()`, `range(lo..hi)` and `prefix(p)` return [`Entries`], a [`futures_core::Stream`] that
//! also has `next().await`. Add `.rev()` to go backwards. [`Db::snapshot`] returns a [`Snapshot`]
//! with the same read methods, and [`Db::cursor`] returns a [`Cursor`] to seek with.
//!
//! ```no_run
//! # async fn run() -> leveldb_tokio::Result<()> {
//! use leveldb_tokio::{Db, Options};
//!
//! let db = Db::open("data", Options::default().create_if_missing(true)).await?;
//! let mut entries = db.range("a".."m").rev();
//! while let Some(entry) = entries.next().await {
//!     let (key, value) = entry?;
//! }
//! # Ok(())
//! # }
//! ```
#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::disallowed_methods))]
#![warn(missing_docs, missing_debug_implementations)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::unreachable,
        clippy::string_slice,
        clippy::todo,
        clippy::unimplemented,
        clippy::panic_in_result_fn,
        clippy::unwrap_in_result,
        clippy::get_unwrap,
        clippy::exit,
        clippy::unchecked_time_subtraction,
        clippy::fallible_impl_from,
        clippy::mem_forget,
        clippy::large_stack_arrays,
        clippy::disallowed_methods
    )
)]

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct CrateReadmeDoctests;

mod cursor;
mod db;
mod entries;
mod exec;
pub mod files;
mod host;
mod inner;
mod maintenance;
mod pending;
mod pool;
mod reads;
mod snapshot;
mod task;

pub use cursor::Cursor;
pub use db::Db;
pub use entries::Entries;
pub use files::{Files, MemFiles, StdFiles, StdHandle};
pub use host::HostOptions;
#[cfg(feature = "log-file")]
pub use leveldb_files::{LogFile, log_file};
pub use maintenance::{destroy, destroy_with, repair, repair_with};
pub use pending::Pending;
pub use pool::{Completed, IoPool};
pub use snapshot::Snapshot;

pub use leveldb;
pub use leveldb::compressor;
pub use leveldb::cursor::{Bounds, Entry, IterReply, Page};
pub use leveldb::engine::IterStep;
pub use leveldb::{
    BatchOp, BloomPolicy, BytewiseComparator, Comparator, Compressor, Durability, Error, ErrorKind,
    FileNum, FilterPolicy, Options, Property, ReadOptions, Result, SequenceNumber,
    SharedComparator, WriteBatch, WriteOptions,
};
