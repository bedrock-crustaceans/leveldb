use crate::files::{Files, StdFiles};
use leveldb::{Error, ErrorKind, Options, Result};

use leveldb_files::{destroy_dir, destroy_files, repair_files};
use std::path::{Path, PathBuf};

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or_else(|_| Err(Error::new(ErrorKind::Internal, "the maintenance panicked")))
}

/// Repairs the database in the directory `path`, recovering as much data as possible. Runs on
/// tokio's blocking pool.
///
/// If the repair is interrupted or fails, repair again before opening the database.
///
/// # Errors
///
/// Fails as [`repair_with`] does.
pub async fn repair(path: impl AsRef<Path>, options: Options) -> Result<()> {
    repair_with(StdFiles::new(PathBuf::from(path.as_ref())), options).await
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
pub async fn repair_with(files: impl Files, options: Options) -> Result<()> {
    blocking(move || repair_files(&files, options)).await
}

/// Deletes the database in the directory `path`, and the directory if it is then empty. Runs on
/// tokio's blocking pool.
///
/// If this is interrupted or fails, the database is whole, fails to open or is gone, and destroying
/// it again finishes the job.
///
/// # Errors
///
/// Fails as [`destroy_with`] does.
pub async fn destroy(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref().to_path_buf();
    blocking(move || destroy_dir(path)).await
}

/// Like [`destroy`], on `files`.
///
/// # Errors
///
/// Fails with the lock error if the database is open, or with the first error deleting a file.
pub async fn destroy_with(files: impl Files) -> Result<()> {
    blocking(move || destroy_files(&files)).await
}
