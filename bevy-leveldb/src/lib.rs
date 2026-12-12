//! A LevelDB database for Bevy, driven by the caller. It starts no thread.
//!
//! The [`leveldb`] engine lives in a [`LevelDb`] resource. File operations, compaction and write
//! delays run inline on the thread that calls [`LevelDb::drive`], which the [`LevelDbPlugin`] does
//! every frame.
//!
//! Requests return a [`Ticket`] and never block. A read served from the memtable is answered when the
//! method returns. A write needs a drive for its log append. [`LevelDb::wait`] drives until a ticket
//! is answered, for tools and tests:
//!
//! ```
//! use bevy_leveldb::{LevelDb, Options};
//!
//! let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
//!
//! let put = db.put("Hello", "World");
//! db.wait(put).unwrap();
//!
//! let get = db.get("Hello");
//! let value = db.wait(get).unwrap();
//! assert_eq!(value.as_deref(), Some(&b"World"[..]));
//! ```
//!
//! # Iterating
//!
//! `iter()`, `range(lo..hi)` and `prefix(p)`, each optionally followed by `.rev()`, return a
//! [`Entries`]. Poll it with the resource whenever the database may have made progress. It yields
//! ready entries and `Poll::Pending` while a page is on its way.
//!
//! ```
//! use bevy_leveldb::{LevelDb, Options};
//! use std::task::Poll;
//! use std::time::{Duration, Instant};
//!
//! let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
//! for key in ["a1", "a2", "b1"] {
//!     let put = db.put(key, "value");
//!     db.wait(put).unwrap();
//! }
//!
//! let mut scan = db.prefix("a");
//! let mut keys = Vec::new();
//! loop {
//!     match scan.poll(&mut db) {
//!         Poll::Ready(Some(entry)) => keys.push(entry.unwrap().0),
//!         Poll::Ready(None) => break,
//!         Poll::Pending => {
//!             db.drive(Instant::now() + Duration::from_millis(1));
//!         }
//!     }
//! }
//! assert_eq!(keys, [b"a1".to_vec(), b"a2".to_vec()]);
//! ```
//!
//! # Driving
//!
//! [`LevelDb::drive`] takes a deadline and returns a [`Drive`] saying when to call it again. It works
//! one item at a time (a file operation or a job step) on the calling thread and checks the clock
//! before each, so it overruns the deadline by at most one item. With the plugin:
//!
//! ```
//! use bevy_app::App;
//! use bevy_leveldb::{LevelDb, LevelDbPlugin, Options};
//!
//! let mut app = App::new();
//! app.add_plugins(LevelDbPlugin::default());
//! app.insert_resource(LevelDb::open_in_memory(Options::default()).unwrap());
//! app.update();
//! ```
//!
//! # Driving from your own scheduler
//!
//! A game with its own scheduler can skip the plugin and call the driver from its tasks. Treat
//! [`Drive::Idle`] as done, [`Drive::Busy`] as run again now and [`Drive::At`] as run again at that
//! instant. Call it again after every request.
//!
//! [`LevelDb::drive_requests`] answers requests, runs file operations and block decodes, and steps
//! the flush job when writers are about to stall. [`LevelDb::drive_jobs`] steps flushes and
//! compactions, never decodes. Register them as two tasks of different priority, or call
//! [`LevelDb::drive`] for both.
//!
//! # Background jobs elsewhere
//!
//! Flushes, compactions and slow file operations can run off the driving thread.
//! [`LevelDb::lend_job`] hands out a job as a [`JobRunner`], [`LevelDb::lend_io`] hands out a sync,
//! open, listing or disk read as an [`IoRunner`], and [`LevelDb::set_lending`] takes a [`Lending`]
//! policy that stops `drive` from doing that work itself. A host that sleeps between drives can pass
//! [`LevelDb::set_waker`] a waker, which lent work wakes when it comes back.
//!
//! [`Offload::TaskPools`] makes the plugin run jobs on Bevy's `AsyncComputeTaskPool` and file
//! operations on its `IoTaskPool`.
//!
//! # Choosing the thread
//!
//! A [`LevelDb`] is `Send`, so you can move it into a thread or task of your own and drive it there:
//!
//! ```
//! use bevy_leveldb::{LevelDb, Options};
//!
//! let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
//! let worker = std::thread::spawn(move || {
//!     let put = db.put("key", "value");
//!     db.wait(put).unwrap();
//!     let get = db.get("key");
//!     (db, get)
//! });
//! let (mut db, get) = worker.join().unwrap();
//! assert_eq!(db.wait(get).unwrap().as_deref(), Some(&b"value"[..]));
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
mod exec;
pub mod files;
mod plugin;
mod runner;
mod scan;
mod snapshot;
mod ticket;
mod waker;

pub use cursor::Cursor;
pub use db::{Drive, Lending, LevelDb};
pub use exec::IoRunner;
pub use files::{Files, MemFiles, StdFiles, StdHandle};
pub use leveldb;
pub use leveldb::compressor;
pub use leveldb::cursor::{Bounds, Entry, IterReply, Page};
pub use leveldb::engine::{IterStep, JobKind, Urgency};
#[cfg(feature = "log-file")]
pub use leveldb_files::{LogFile, log_file};
pub use leveldb_files::{
    destroy_dir as destroy, destroy_files as destroy_with, repair_dir as repair,
    repair_files as repair_with,
};
pub use plugin::{DEFAULT_BUDGET, LevelDbBudget, LevelDbPlugin, LevelDbSet, Offload};
pub use runner::JobRunner;
pub use scan::Entries;
pub use snapshot::{Snapshot, SnapshotView};
pub use ticket::{Ticket, TicketValue};

pub use leveldb::{
    BatchOp, BloomPolicy, BytewiseComparator, Comparator, Compressor, Durability, Error, ErrorKind,
    FileNum, FilterPolicy, Options, Property, ReadOptions, Result, SequenceNumber,
    SharedComparator, WriteBatch, WriteOptions,
};
