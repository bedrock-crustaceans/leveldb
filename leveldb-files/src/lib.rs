//! The file backends shared by the leveldb hosts.
//!
//! The engine asks for file operations as [`IoRequest`]s. A host carries them out through a
//! [`Files`] implementation, with a [`Handles`] table keeping the open files and producing each
//! [`IoResult`]. [`StdFiles`] works on a directory and [`MemFiles`] keeps everything in memory.
//!
//! [`repair_files`], [`destroy_files`] and their `_dir` variants run a repair or destroy to the end on
//! the calling thread. [`run_maintenance`] drives any such machine.
//!
//! Features: `mmap` adds the unsafe [`StdFiles::new_mapped`], `zip` adds [`MemFiles::from_zip`]
//! and `log-file` adds [`log_file`], a `tracing-subscriber` layer that writes a database's `LOG`.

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

#[cfg(all(doctest, feature = "zip"))]
#[doc = include_str!("../README.md")]
struct CrateReadmeDoctests;

mod clock;
mod dynamic;
mod files;
mod handles;
mod lock;
#[cfg(feature = "log-file")]
mod log_file;
mod maintenance;
mod mem;
#[cfg(feature = "zip")]
mod zip;

pub use clock::Clock;
pub use dynamic::{DynFiles, DynHandle, DynLock};
pub use files::{Files, StdFiles, StdHandle, db_label};
pub use handles::{Dispatched, Gained, Handles, Prepared, Work};
pub use leveldb::engine::{Bytes, FileId, IoDone, IoRequest, IoResult};
pub use lock::StdLock;
#[cfg(feature = "log-file")]
pub use log_file::{LogFile, log_file};
pub use maintenance::{destroy_dir, destroy_files, repair_dir, repair_files, run_maintenance};
pub use mem::{MemFiles, MemHandle, MemLock};
#[cfg(feature = "zip")]
pub use zip::ZipLimits;
