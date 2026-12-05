//! A LevelDB database for Bevy that the caller drives. It runs no thread of its own: the sans-io
//! [`leveldb`] engine lives in a [`LevelDb`] resource together with a file executor, and file
//! operations, compaction and write delays advance inline on whichever thread calls
//! [`LevelDb::drive`], which the [`LevelDbPlugin`] does every frame.
//!
//! Requests return a [`Ticket`] and never block. A read answered from the memtable is already
//! answered when the method returns; a write needs a drive for its log append. [`LevelDb::wait`]
//! drives until a ticket has its answer, for tools and tests:
//!
//! ```
//! use bevy_leveldb::LevelDb;
//! use leveldb::Options;
//!
//! let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
//!
//! let put = db.put("Hello", "World");
//! db.wait(&put).unwrap();
//!
//! let get = db.get("Hello");
//! let value = db.wait(&get).unwrap();
//! assert_eq!(value.as_deref(), Some(&b"World"[..]));
//! ```
//!
//! # Iterating
//!
//! `iter()`, `range(lo..hi)` and `prefix(p)`, with `.rev()`, return a [`PagedScan`] that fetches a
//! page of entries at a time. Poll it with the resource whenever it may have made progress: it
//! yields entries that are ready and `Poll::Pending` while a page is on its way.
//!
//! ```
//! use bevy_leveldb::LevelDb;
//! use leveldb::Options;
//! use std::task::Poll;
//! use std::time::{Duration, Instant};
//!
//! let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
//! for key in ["a1", "a2", "b1"] {
//!     let put = db.put(key, "value");
//!     db.wait(&put).unwrap();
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
//! [`LevelDb::drive`] takes a deadline and returns a [`Drive`] that says when to call it again. It
//! takes one bounded item at a time (one file operation or one job step), runs it on the calling
//! thread and checks the clock before each, so a call overruns the deadline by at most one item
//! and nothing runs once it has passed. With the plugin:
//!
//! ```
//! use bevy_app::App;
//! use bevy_leveldb::{LevelDb, LevelDbPlugin};
//! use leveldb::Options;
//!
//! let mut app = App::new();
//! app.add_plugins(LevelDbPlugin::default());
//! app.insert_resource(LevelDb::open_in_memory(Options::default()).unwrap());
//! app.update();
//! ```
//!
//! # Driving from your own scheduler
//!
//! A game with a cooperative scheduler can skip the plugin and run the driver as its tasks: map
//! [`Drive::Idle`] to "done", [`Drive::Busy`] to "run again now" and [`Drive::At`] to "run again at
//! that instant", and call it again whenever a request was made.
//! [`LevelDb::drive_requests`] answers requests, runs file operations and steps block decodes, and
//! steps the flush job when writers are about to stall; [`LevelDb::drive_jobs`] steps flushes and
//! compactions, never decodes. Register them as two tasks of different priority, or call
//! [`LevelDb::drive`] for both together.
//!
//! # Background jobs elsewhere
//!
//! Flushes, compactions and the slow file operations can run off the driving thread:
//! [`LevelDb::lend_job`] hands out a job as a [`JobRunner`] to step anywhere, [`LevelDb::lend_io`]
//! hands out a sync, open, listing or disk read as an [`IoRunner`], and [`LevelDb::set_lending`]
//! with a [`Lending`] policy keeps `drive` from doing that work itself. A host that sleeps between
//! drives gives [`LevelDb::set_waker`] a waker, which lent work wakes when it comes back. [`Offload::TaskPools`] makes the plugin spawn jobs
//! on Bevy's `AsyncComputeTaskPool` and file operations on its `IoTaskPool`.
//!
//! # Choosing the thread
//!
//! The caller of `drive` chooses where the work runs. A [`LevelDb`] is `Send`, so it can also be
//! moved into a thread or task you own and driven there, with the results read back wherever you
//! like:
//!
//! ```
//! use bevy_leveldb::LevelDb;
//! use leveldb::Options;
//!
//! let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
//! let worker = std::thread::spawn(move || {
//!     let put = db.put("key", "value");
//!     db.wait(&put).unwrap();
//!     let get = db.get("key");
//!     (db, get)
//! });
//! let (mut db, get) = worker.join().unwrap();
//! assert_eq!(db.wait(&get).unwrap().as_deref(), Some(&b"value"[..]));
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

mod db;
mod exec;
pub mod files;
mod maintenance;
mod plugin;
mod runner;
mod scan;
mod ticket;

pub use db::{At, Drive, Lending, LevelDb};
pub use exec::IoRunner;
pub use files::{Files, MemFiles, StdFiles, StdHandle};
pub use leveldb::compressor;
pub use leveldb::cursor::{Bounds, Entry, IterReply, Page};
pub use leveldb::engine::{IterStep, JobKind, Urgency};
pub use maintenance::{destroy, destroy_with, repair, repair_with};
pub use plugin::{DEFAULT_BUDGET, LevelDbBudget, LevelDbPlugin, LevelDbSet, Offload};
pub use runner::JobRunner;
pub use scan::PagedScan;
pub use ticket::{DbIterId, Snapshot, Ticket, TicketValue};

pub use leveldb::{
    Compressor, Durability, Error, ErrorKind, Options, Property, ReadOptions, Result, WriteBatch,
    WriteOptions,
};
