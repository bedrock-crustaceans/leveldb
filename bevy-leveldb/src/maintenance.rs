use crate::files::Files;
use leveldb::{Options, Result};

use std::path::Path;

/// Repairs the database in the directory `path`, recovering as much data as possible, and blocks
/// until done.
///
/// If the repair is interrupted or fails, repair again before opening the database.
///
/// # Errors
///
/// Fails as [`repair_with`] does.
pub fn repair(path: impl AsRef<Path>, options: Options) -> Result<()> {
    leveldb_files::repair_dir(path, options)
}

/// Like [`repair`], on `files`.
///
/// # Errors
///
/// Fails before any file is changed with `ComparatorMismatch` if the database was created with
/// another comparator, and with `NotSupported` if a table needs a compressor that is not registered
/// or that differs from the one registered for its id.
///
/// Also fails with `InvalidArgument` if `options` names a compressor that is not registered, or with the
/// I/O error of listing, reading or archiving files or of writing the new MANIFEST. Corrupt logs
/// and tables are skipped or archived. A panic in user code such as a comparator fails with
/// `Internal`.
#[allow(clippy::needless_pass_by_value)]
pub fn repair_with(files: impl Files, options: Options) -> Result<()> {
    leveldb_files::repair_files(&files, options)
}

/// Deletes the database in the directory `path`, and the directory if it is then empty, and blocks
/// until done.
///
/// If this is interrupted or fails, the database is whole, fails to open or is gone, and destroying
/// it again finishes the job.
///
/// # Errors
///
/// Fails as [`destroy_with`] does.
pub fn destroy(path: impl AsRef<Path>) -> Result<()> {
    leveldb_files::destroy_dir(path)
}

/// Like [`destroy`], on `files`.
///
/// # Errors
///
/// Fails with the lock error if the database is open, or with the first error deleting a file.
#[allow(clippy::needless_pass_by_value)]
pub fn destroy_with(files: impl Files) -> Result<()> {
    leveldb_files::destroy_files(&files)
}
