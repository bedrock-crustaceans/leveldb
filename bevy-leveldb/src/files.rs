//! The files a database runs on, from [`leveldb_files`].
//!
//! The engine asks for file operations as [`IoRequest`]s, which are carried out through a
//! [`Files`] implementation. [`StdFiles`] works on a directory and [`MemFiles`] keeps everything
//! in memory. [`DynFiles`] hides which one is used, and a shared `Arc<F>` works too.

#[cfg(feature = "zip")]
pub use leveldb_files::ZipLimits;
pub use leveldb_files::{
    DynFiles, DynHandle, DynLock, FileId, Files, IoDone, IoRequest, IoResult, MemFiles, MemHandle,
    MemLock, StdFiles, StdHandle, StdLock,
};
