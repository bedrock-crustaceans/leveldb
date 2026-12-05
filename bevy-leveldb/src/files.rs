//! The files a database runs on, from [`leveldb_files`].
//!
//! The engine asks for file operations as [`IoRequest`]s and the [`LevelDb`](crate::LevelDb)
//! carries them out one at a time on the thread that drives it, through a [`Files`]
//! implementation. The trait is the seam for tests and fault injection: [`StdFiles`] works on a
//! directory and [`MemFiles`] keeps everything in memory.

#[cfg(feature = "zip")]
pub use leveldb_files::ZipLimits;
pub use leveldb_files::{
    FileId, Files, IoDone, IoRequest, IoResult, MemFiles, MemHandle, StdFiles, StdHandle,
};
