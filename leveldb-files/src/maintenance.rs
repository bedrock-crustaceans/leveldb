use crate::files::{Files, StdFiles};
use crate::handles::Handles;
use leveldb::maintenance::{Destroy, Maintenance, MaintenanceInput, MaintenanceOutput, Repair};
use leveldb::{Error, ErrorKind, Options, Result};

use std::path::Path;

/// Drives a [`Repair`](leveldb::maintenance::Repair) or [`Destroy`](leveldb::maintenance::Destroy) machine to the end on the
/// calling thread, running its file requests on `files`. A panic in `files` fails the request
/// with [`ErrorKind::Internal`].
///
/// # Errors
///
/// Fails with the machine's own error, and with `Corruption` if it stops without finishing.
pub fn run_maintenance<F: Files>(files: &F, mut machine: impl Maintenance) -> Result<()> {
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
/// # Errors
///
/// Fails with `InvalidArgument` if `options` names a compressor missing from its
/// `compressor_list`, or with the error of listing, reading or archiving files or of writing and
/// installing the new MANIFEST. Logs and tables that fail with `Corruption` are skipped or
/// archived, not fatal.
pub fn repair_files<F: Files>(files: &F, options: Options) -> Result<()> {
    run_maintenance(files, Repair::new(options)?)
}

/// Deletes the database on `files` and blocks until done.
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
mod tests {
    use super::*;
    use crate::handles::Panicking;
    use crate::mem::MemFiles;
    use leveldb::FileNum;
    use leveldb::engine::FileId;
    use leveldb::maintenance::Destroy;

    #[test]
    fn destroy_removes_every_file() {
        let files = MemFiles::new();
        let table = FileId::Table(FileNum::new(5).unwrap());
        let mut handles = Handles::new();
        handles
            .execute(&files, leveldb::engine::IoRequest::Create(table))
            .unwrap();
        run_maintenance(&files, Destroy::new()).unwrap();
        assert!(files.files().is_empty());
    }

    #[test]
    fn destroy_dir_removes_the_directory_and_ignores_a_missing_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        destroy_dir(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("LOG.old"), b"old").unwrap();
        destroy_dir(&path).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn a_panicking_files_fails_repair_and_destroy_with_internal() {
        let error = repair_files(&Panicking, Options::default()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
        let error = destroy_files(&Panicking).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
    }

    #[test]
    fn a_panicking_files_fails_the_maintenance_instead_of_unwinding() {
        let error = run_maintenance(&Panicking, Destroy::new()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
    }
}
