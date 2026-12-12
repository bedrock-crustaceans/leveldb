use crate::files::Files;
use leveldb::{Options, Result};

/// Repairs the database on `files`, recovering as much data as possible, and blocks until done.
///
/// # Errors
///
/// Fails as [`repair`](crate::repair) does.
#[allow(clippy::needless_pass_by_value)]
pub fn repair_with(files: impl Files, options: Options) -> Result<()> {
    leveldb_files::repair_files(&files, options)
}

/// Deletes the database on `files` and blocks until done.
///
/// # Errors
///
/// Fails as [`destroy`](crate::destroy) does.
#[allow(clippy::needless_pass_by_value)]
pub fn destroy_with(files: impl Files) -> Result<()> {
    leveldb_files::destroy_files(&files)
}
