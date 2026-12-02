//! An async LevelDB database on tokio.
//!
//! [`Db`] is a cheap, cloneable handle whose methods are natively async. One tokio task owns a
//! sans-io [`Engine`](leveldb::engine::Engine) and the handles reach it over a channel. The task
//! waits for commands, for the completion of the file operations the engine asks for, for the
//! reports of its flush and compaction jobs and for the engine's deadline. The file operations run
//! through a [`Files`](files::Files) implementation, and the jobs, which build and compress
//! tables, run in slices, all on tokio's blocking pool, so the runtime is never blocked and the
//! database task keeps answering requests while a compaction runs. A write that fills the
//! memtable waits for the running flush, so await each write before reading what it wrote, as
//! the async methods do anyway. Requests are submitted when a method is called, not when its
//! future is first polled. Dropping the last handle closes the database in the background without
//! flushing; `close().await` or [`Db::shutdown`] flushes and releases the lock before returning.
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
//! `iter()`, `range(lo..hi)` and `prefix(p)`, with `.rev()`, return [`Entries`], a
//! [`futures_core::Stream`] that fetches a page of entries at a time (and has an inherent
//! `next().await`). [`Db::snapshot`] returns a [`Snapshot`] with the same read methods, and
//! [`Db::cursor`] a [`Cursor`] to seek with.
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
#![warn(missing_docs, missing_debug_implementations)]

/// Compiles and runs the crate README's examples as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct CrateReadmeDoctests;

mod db;
mod exec;
pub mod files;
#[cfg(feature = "log-file")]
mod log_file;
mod maintenance;
mod mem;
mod task;

pub use db::{Cursor, Db, Entries, Pending, Snapshot};
pub use leveldb::cursor::Entry;
#[cfg(feature = "log-file")]
pub use log_file::{LogFile, log_file};
pub use maintenance::{destroy, destroy_with, repair, repair_with};

pub use leveldb::{
    BatchOp, BloomPolicy, Cmp, Compressor, DefaultCmp, Durability, Error, ErrorKind, FileNum,
    FilterPolicy, Options, Property, ReadOptions, Result, SequenceNumber, WriteBatch, WriteOptions,
    compressor, engine,
};
