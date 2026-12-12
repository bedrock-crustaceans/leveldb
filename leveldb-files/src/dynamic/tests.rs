use super::DynFiles;
use crate::files::Files;
use crate::mem::MemFiles;
use leveldb::ErrorKind;
use leveldb::engine::FileId;

#[test]
fn erased_files_behave_like_the_files_they_wrap() {
    let memory = MemFiles::new();
    let files = DynFiles::new(memory.clone());
    let _lock = files.lock().unwrap();
    assert!(files.lock().is_err());
    let handle = files.create(FileId::Current).unwrap();
    files.append(&handle, b"abc".to_vec()).unwrap();
    files.sync(&handle).unwrap();
    let reader = files.open(FileId::Current).unwrap();
    assert_eq!(&files.read(&reader, 1, 2).unwrap()[..], b"bc");
    assert_eq!(memory.read_file(FileId::Current), Some(b"abc".to_vec()));
}

#[test]
fn a_handle_of_other_files_is_an_internal_error() {
    let first = DynFiles::new(MemFiles::new());
    let second = DynFiles::new(crate::StdFiles::new(std::env::temp_dir()));
    let handle = first.create(FileId::Current).unwrap();
    let error = second.read(&handle, 0, 1).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Internal);
}
