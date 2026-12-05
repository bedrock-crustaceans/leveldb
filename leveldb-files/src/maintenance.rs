use crate::files::Files;
use crate::handles::{Handles, Prepared};
use leveldb::{Error, ErrorKind, Maintenance, MaintenanceInput, MaintenanceOutput, Result};

use std::path::Path;

/// Drives a [`Repair`](leveldb::Repair) or [`Destroy`](leveldb::Destroy) machine to the end on the
/// calling thread, carrying out its file requests on `files`. A panic in `files` fails the
/// request with [`ErrorKind::Internal`] instead of unwinding into the caller.
///
/// # Errors
///
/// Fails with the machine's own error, and with `Corruption` if it stops without finishing.
pub fn run_maintenance<F: Files>(files: &F, mut machine: impl Maintenance) -> Result<()> {
    let mut handles = Handles::new();
    loop {
        match machine.poll() {
            Some(MaintenanceOutput::Io(id, request)) => {
                let result = match handles.prepare(request) {
                    Prepared::Answered(result) => result,
                    Prepared::Run(work) => {
                        let (result, gained) = work.run_caught(files);
                        handles.absorb(gained);
                        result
                    }
                };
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
    use crate::mem::MemFiles;
    use leveldb::engine::FileId;
    use leveldb::{Destroy, FileNum};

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

    struct Panicking;

    impl Files for Panicking {
        type Handle = u8;

        fn lock(&self) -> Result<u8> {
            panic!("lock")
        }
        fn list(&self) -> Result<Vec<FileId>> {
            panic!("list")
        }
        fn open(&self, _: FileId) -> Result<u8> {
            panic!("open")
        }
        fn read_all(&self, _: FileId) -> Result<leveldb::engine::Bytes> {
            panic!("read_all")
        }
        fn open_append(&self, _: FileId) -> Result<u8> {
            panic!("open_append")
        }
        fn read(&self, _: &u8, _: u64, _: usize) -> Result<leveldb::engine::Bytes> {
            panic!("read")
        }
        fn create(&self, _: FileId) -> Result<u8> {
            panic!("create")
        }
        fn append(&self, _: &u8, _: Vec<u8>) -> Result<Option<Vec<u8>>> {
            panic!("append")
        }
        fn sync(&self, _: &u8) -> Result<()> {
            panic!("sync")
        }
        fn rename(&self, _: FileId, _: FileId) -> Result<()> {
            panic!("rename")
        }
        fn remove(&self, _: FileId) -> Result<()> {
            panic!("remove")
        }
        fn archive(&self, _: FileId) -> Result<()> {
            panic!("archive")
        }
        fn sync_dir(&self) -> Result<()> {
            panic!("sync_dir")
        }
    }

    #[test]
    fn test_a_panicking_files_fails_the_maintenance_instead_of_unwinding() {
        let error = run_maintenance(&Panicking, Destroy::new()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
    }
}
