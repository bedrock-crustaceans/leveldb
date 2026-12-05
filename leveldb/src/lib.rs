//! A sans-io LevelDB engine in pure Rust. It reads and writes
//! the same files as the C++ implementation and follows its design closely.
//!
//! This is the core of a family of crates. It reasons about I/O but never performs it, never
//! spawns a thread and never reads the clock: the database is an [`engine::Engine`] state machine
//! that a caller feeds with requests, file results, finished jobs and the time, and that tells
//! the caller which file operations to carry out, which jobs to run, what to answer and what
//! to wait for. `leveldb-tokio` and `bevy-leveldb` drive it with file executors of their own.
//!
//! Opening a database that does not exist fails unless [`Options::create_if_missing`] is set, as
//! in LevelDB.
//!
//! ```no_run
//! use leveldb::engine::{Engine, Input, IoRequest, IoResult, OpId, Output, Request, Time};
//! use leveldb::{Options, ReadOptions};
//!
//! fn execute(request: IoRequest) -> IoResult {
//!     unimplemented!("carry out {request:?} on your files")
//! }
//!
//! let now = Time::ZERO;
//! let mut engine = Engine::open(Options::default().create_if_missing(true), now).unwrap();
//! engine.handle(now, Input::Request(OpId(1), Request::get(b"key", None, ReadOptions::default())));
//! while let Some(output) = engine.poll() {
//!     match output {
//!         Output::Io(id, request, _) => engine.handle(now, Input::Completed(id, execute(request))),
//!         Output::Work(id, job) => engine.handle(now, Input::Work(id, job.run())),
//!         Output::Abandon(_) => {}
//!         Output::Continue => engine.handle(now, Input::Continue),
//!         Output::Ready(result) => result.unwrap(),
//!         Output::Done(op, answer) => println!("{op:?}: {answer:?}"),
//!     }
//! }
//! ```
//!
//! See the [`engine`] module for the complete protocol.
//!
//! # Repair
//!
//! [`Repair`] rebuilds a database whose manifest is lost or corrupt from the files that can
//! still be read, and [`Destroy`] deletes one; both are handle/poll machines over the engine's
//! I/O requests.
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

extern crate integer_encoding;
extern crate snap;

#[cfg(test)]
extern crate rand;

pub mod cursor;
pub mod engine;
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzzing;
mod log;
mod options;
mod property;
mod repair;
mod table;
mod util;
mod versions;

pub use util::compressor;

pub use engine::snapshot::Snapshot;
pub use engine::write_batch::{BatchOp, WriteBatch};
pub use util::compressor::Compressor;

pub use options::{Durability, Options, ReadOptions, WriteOptions};
pub use property::Property;
pub use repair::{Destroy, Maintenance, MaintenanceInput, MaintenanceOutput, Repair};

pub use table::filter::{BloomPolicy, FilterPolicy};
pub use util::cmp::{Cmp, DefaultCmp, SharedCmp};
pub use util::error::{Error, ErrorKind, Result};
pub use util::types::{FileNum, SequenceNumber};
