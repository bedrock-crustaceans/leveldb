use crate::files::{Files, StdFiles};
use crate::handles::Handles;
use leveldb::maintenance::{Destroy, Maintenance, MaintenanceInput, MaintenanceOutput, Repair};
use leveldb::{Error, ErrorKind, Options, Result};

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;

fn caught(maintain: impl FnOnce() -> Result<()>) -> Result<()> {
    catch_unwind(AssertUnwindSafe(maintain))
        .unwrap_or_else(|_| Err(Error::new(ErrorKind::Internal, "the maintenance panicked")))
}

/// Drives a [`Repair`](leveldb::maintenance::Repair) or [`Destroy`](leveldb::maintenance::Destroy) machine to the end on the
/// calling thread, running its file requests on `files`.
///
/// # Errors
///
/// Fails with the machine's own error, with `Corruption` if it stops without finishing, and with
/// `Internal` if `files` or user code such as a comparator panics.
pub fn run_maintenance<F: Files>(files: &F, machine: impl Maintenance) -> Result<()> {
    caught(|| drive(files, machine))
}

fn drive<F: Files>(files: &F, mut machine: impl Maintenance) -> Result<()> {
    let mut handles = Handles::new();
    loop {
        match machine.poll() {
            Some(MaintenanceOutput::Io(id, request)) => {
                let result = handles.execute(files, request);
                machine.handle(MaintenanceInput::Completed(id, result));
            }
            Some(MaintenanceOutput::Working) => {}
            Some(MaintenanceOutput::Finished(result)) => return result,
            None => return Err(Error::new(ErrorKind::Corruption, "the maintenance stalled")),
        }
    }
}

/// Repairs the database on `files`, recovering as much data as possible, and blocks until done.
/// Rebuilds the MANIFEST from the tables and logs that are still readable and archives the rest.
///
/// If the repair is interrupted or fails, repair again before opening the database.
///
/// # Errors
///
/// Fails before any file is changed with `ComparatorMismatch` if the database was created with
/// another comparator, and with `NotSupported` if a table needs a compressor that is not registered
/// or that differs from the one registered for its id.
///
/// Also fails with `InvalidArgument` if `options` names a compressor that is not registered, or with the
/// error of listing, reading or archiving files or of writing and installing the new MANIFEST. Logs
/// and tables that fail with `Corruption` are skipped or archived, not fatal.
pub fn repair_files<F: Files>(files: &F, options: Options) -> Result<()> {
    caught(|| drive(files, Repair::new(options)?))
}

/// Deletes the database on `files` and blocks until done. If it is interrupted or fails, the
/// database is whole, fails to open or is gone, and destroying it again finishes the job.
///
/// # Errors
///
/// Fails with the lock error if the database is open, otherwise with the first error from
/// deleting a file.
pub fn destroy_files<F: Files>(files: &F) -> Result<()> {
    run_maintenance(files, Destroy::new())
}

/// Like [`repair_files`], on the directory `path`.
///
/// # Errors
///
/// Fails as [`repair_files`] does.
pub fn repair_dir(path: impl AsRef<Path>, options: Options) -> Result<()> {
    repair_files(&StdFiles::new(path.as_ref()), options)
}

/// Like [`destroy_files`], on the directory `path`, which is removed too if nothing else is in
/// it. A missing directory is not an error.
///
/// # Errors
///
/// Fails as [`destroy_files`] does.
pub fn destroy_dir(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(());
    }
    destroy_files(&StdFiles::new(path))?;
    let _ = std::fs::remove_file(path.join("LOG.old"));
    let _ = std::fs::remove_dir(path);
    Ok(())
}

#[cfg(test)]
mod tests;
