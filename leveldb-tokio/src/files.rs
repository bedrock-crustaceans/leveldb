//! The files a database runs on, from [`leveldb_files`].
//!
//! The engine asks for file operations as [`IoRequest`]s and this crate carries them out through a
//! [`Files`] implementation, inline in the database task or on io threads the database owns. The
//! trait is the seam for tests and fault injection: [`StdFiles`] works on a directory and
//! [`MemFiles`] keeps everything in memory.

#[cfg(feature = "zip")]
pub use leveldb_files::ZipLimits;
pub use leveldb_files::{
    FileId, Files, IoDone, IoPool, IoRequest, IoResult, MemFiles, MemHandle, StdFiles, StdHandle,
};
