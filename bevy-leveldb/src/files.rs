//! The files a database runs on, from [`leveldb_files`].
//!
//! The engine asks for file operations as [`IoRequest`]s, which are carried out through a
//! [`Files`] implementation. [`StdFiles`] works on a directory and [`MemFiles`] keeps everything
//! in memory.

#[cfg(feature = "zip")]
pub use leveldb_files::ZipLimits;
pub use leveldb_files::{
    FileId, Files, IoDone, IoRequest, IoResult, MemFiles, MemHandle, MemLock, StdFiles, StdHandle,
    StdLock,
};
