use crate::files::{Files, StdFiles};
use leveldb::{Destroy, Options, Repair, Result};
use leveldb_files::{remove_db_dir, run_maintenance};

use std::path::Path;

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
#[allow(clippy::needless_pass_by_value)]
pub fn repair_with(files: impl Files, options: Options) -> Result<()> {
    run_maintenance(&files, Repair::new(options)?)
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
    remove_db_dir(path);
    Ok(())
}

/// Like [`destroy`], on `files`: it drives a [`Destroy`] machine, carrying out its requests with
/// `files`.
///
/// # Errors
///
/// Fails with the lock error if the database is open, and otherwise with the first error of
/// deleting a file.
#[allow(clippy::needless_pass_by_value)]
pub fn destroy_with(files: impl Files) -> Result<()> {
    run_maintenance(&files, Destroy::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::FileId;
    use leveldb::ErrorKind;
    use leveldb::engine::Bytes;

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
        fn read_all(&self, _: FileId) -> Result<Bytes> {
            panic!("read_all")
        }
        fn open_append(&self, _: FileId) -> Result<u8> {
            panic!("open_append")
        }
        fn read(&self, _: &u8, _: u64, _: usize) -> Result<Bytes> {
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
    fn test_a_panicking_files_fails_destroy_and_repair_with_internal() {
        let error = destroy_with(Panicking).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
        let error = repair_with(Panicking, Options::default()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
    }
}
