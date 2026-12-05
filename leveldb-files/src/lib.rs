//! The file backends shared by the leveldb hosts.
//!
//! The engine asks for file operations as [`IoRequest`]s. A host carries them out through a
//! [`Files`] implementation, and keeps the open files in a [`Handles`] table that turns each
//! request into a call and its [`IoResult`]. [`StdFiles`] works on a directory and [`MemFiles`]
//! keeps everything in memory, and is the seam for tests and fault injection.
//!
//! [`run_maintenance`] drives a repair or destroy machine on a [`Files`], and [`step_job`] steps a
//! background [`Job`](leveldb::engine::Job).
//!
//! [`IoPool`] runs [`Work`] on long-lived threads of its own, for hosts that keep file operations
//! off their event loop.
//!
//! Features: `mmap` adds the unsafe [`StdFiles::new_mapped`], and `zip` adds
//! [`MemFiles::from_zip`].

#![deny(unsafe_code)]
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

mod files;
mod handles;
mod job;
mod lock;
mod maintenance;
mod mem;
mod pool;

pub use files::{Files, StdFiles, StdHandle};
pub use handles::{Gained, Handles, Prepared, Work};
pub use job::{Stepped, step_job};
pub use leveldb::engine::{Bytes, FileId, IoDone, IoRequest, IoResult};
pub use maintenance::{remove_db_dir, run_maintenance};
#[cfg(feature = "zip")]
pub use mem::ZipLimits;
pub use mem::{MemFiles, MemHandle};
pub use pool::{Completed, IoPool};
