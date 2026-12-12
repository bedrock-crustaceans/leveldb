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
