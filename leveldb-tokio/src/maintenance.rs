use crate::files::{Files, StdFiles};
use leveldb::maintenance::{Destroy, Maintenance, Repair};
use leveldb::{Error, ErrorKind, Options, Result};

use leveldb_files::{remove_db_dir, run_maintenance};
use std::path::Path;

async fn run_blocking(files: impl Files, machine: impl Maintenance + Send + 'static) -> Result<()> {
    tokio::task::spawn_blocking(move || run_maintenance(&files, machine))
        .await
        .unwrap_or_else(|_| Err(Error::new(ErrorKind::Internal, "the maintenance panicked")))
}

/// Repairs the database in the directory `path`, recovering as much data as possible. Runs on
/// tokio's blocking pool.
///
/// # Errors
///
/// Fails as [`repair_with`] does.
pub async fn repair(path: impl AsRef<Path>, options: Options) -> Result<()> {
    repair_with(StdFiles::new(path.as_ref()), options).await
}

/// Like [`repair`], on `files`.
///
/// # Errors
///
/// Fails with `InvalidArgument` if `options` names a compressor missing from its
/// `compressor_list`, or with the I/O error of listing, reading or archiving files or of writing
/// the new MANIFEST. Corrupt logs and tables are skipped or archived.
pub async fn repair_with(files: impl Files, options: Options) -> Result<()> {
    run_blocking(files, Repair::new(options)?).await
}

/// Deletes the database in the directory `path`, and the directory if it is then empty. Runs on
/// tokio's blocking pool.
///
/// # Errors
///
/// Fails as [`destroy_with`] does.
pub async fn destroy(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref().to_path_buf();
    if !path.exists() {
        return Ok(());
    }
    destroy_with(StdFiles::new(path.clone())).await?;
    let _ = tokio::task::spawn_blocking(move || remove_db_dir(&path)).await;
    Ok(())
}

/// Like [`destroy`], on `files`.
///
/// # Errors
///
/// Fails with the lock error if the database is open, or with the first error deleting a file.
pub async fn destroy_with(files: impl Files) -> Result<()> {
    run_blocking(files, Destroy::new()).await
}
