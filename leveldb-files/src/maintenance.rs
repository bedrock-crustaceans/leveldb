use crate::files::Files;
use crate::handles::Handles;
use leveldb::maintenance::{Maintenance, MaintenanceInput, MaintenanceOutput};
use leveldb::{Error, ErrorKind, Result};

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

/// Removes the leftovers of a destroyed database in the directory `path`: its `LOG.old`, and the
/// directory itself if nothing else is in it. Failures are ignored.
pub fn remove_db_dir(path: &Path) {
    let _ = std::fs::remove_file(path.join("LOG.old"));
    let _ = std::fs::remove_dir(path);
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
    fn test_destroy_removes_every_file() {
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
    fn test_a_panicking_files_fails_the_maintenance_instead_of_unwinding() {
        let error = run_maintenance(&Panicking, Destroy::new()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
    }
}
