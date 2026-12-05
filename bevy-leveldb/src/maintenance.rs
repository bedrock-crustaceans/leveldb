use crate::files::{Files, StdFiles};
use leveldb::{
    Destroy, Error, ErrorKind, Maintenance, MaintenanceInput, MaintenanceOutput, Options, Repair,
    Result,
};
use leveldb_files::Handles;

use std::path::Path;

#[allow(clippy::needless_pass_by_value)]
fn run(files: impl Files, mut machine: impl Maintenance) -> Result<()> {
    let mut handles = Handles::new();
    loop {
        match machine.poll() {
            Some(MaintenanceOutput::Io(id, request)) => {
                machine.handle(MaintenanceInput::Completed(
                    id,
                    handles.execute(&files, request),
                ));
            }
            Some(MaintenanceOutput::Working) => {}
            Some(MaintenanceOutput::Finished(result)) => return result,
            None => return Err(Error::new(ErrorKind::Corruption, "the maintenance stalled")),
        }
    }
}

/// Repairs the database in the directory `path`, recovering as much data as possible. It blocks
/// the calling thread until the repair is done.
///
/// # Errors
///
/// Fails as [`repair_with`] does.
pub fn repair(path: impl AsRef<Path>, options: Options) -> Result<()> {
    repair_with(StdFiles::new(path.as_ref()), options)
}

/// Like [`repair`], on `files`: it drives a [`Repair`] machine, carrying out its requests with
/// `files`.
///
/// # Errors
///
/// Fails with `InvalidArgument` if `options` names a compressor missing from its
/// `compressor_list`, with the error of listing, reading or archiving the files or of writing
/// and installing the new MANIFEST. Logs and tables that fail with `Corruption` are skipped or
/// archived rather than failing the repair.
pub fn repair_with(files: impl Files, options: Options) -> Result<()> {
    run(files, Repair::new(options)?)
}

/// Deletes the database in the directory `path`, and the directory too if nothing else is in it.
/// It blocks the calling thread until the deletion is done.
///
/// # Errors
///
/// Fails as [`destroy_with`] does.
pub fn destroy(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(());
    }
    destroy_with(StdFiles::new(path))?;
    let _ = std::fs::remove_file(path.join("LOG.old"));
    let _ = std::fs::remove_dir(path);
    Ok(())
}

/// Like [`destroy`], on `files`: it drives a [`Destroy`] machine, carrying out its requests with
/// `files`.
///
/// # Errors
///
/// Fails with the lock error if the database is open, and otherwise with the first error of
/// deleting a file.
pub fn destroy_with(files: impl Files) -> Result<()> {
    run(files, Destroy::new())
}
