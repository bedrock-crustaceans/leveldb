use super::*;
use crate::mem::MemFiles;
use leveldb::FileNum;

fn table() -> FileId {
    FileId::Table(FileNum::new(5).unwrap())
}

#[test]
fn operations_on_a_file_without_a_handle_fail_instead_of_opening_one() {
    let files = MemFiles::new();
    let mut handles = Handles::new();
    handles.execute(&files, IoRequest::Create(table())).unwrap();
    handles.execute(&files, IoRequest::Close(table())).unwrap();
    for request in [
        IoRequest::Append(table(), vec![1]),
        IoRequest::Sync(table()),
        IoRequest::Read {
            file: table(),
            offset: 0,
            len: 1,
        },
        IoRequest::Close(table()),
    ] {
        assert!(handles.execute(&files, request).is_err());
    }
}

#[test]
fn close_drops_a_write_handle_and_a_read_handle() {
    let files = MemFiles::new();
    let mut handles = Handles::new();
    handles.execute(&files, IoRequest::Create(table())).unwrap();
    handles
        .execute(&files, IoRequest::Append(table(), vec![1, 2]))
        .unwrap();
    handles.execute(&files, IoRequest::Close(table())).unwrap();
    handles.execute(&files, IoRequest::Open(table())).unwrap();
    assert!(handles.writers.is_empty());
    assert_eq!(handles.readers.len(), 1);
    handles.execute(&files, IoRequest::Close(table())).unwrap();
    assert!(handles.readers.is_empty());
}

#[test]
fn unlock_drops_the_lock_handle_and_a_second_lock_then_succeeds() {
    let files = MemFiles::new();
    let mut handles = Handles::new();
    handles.execute(&files, IoRequest::Lock).unwrap();
    assert!(handles.execute(&files, IoRequest::Lock).is_err());
    handles.execute(&files, IoRequest::Unlock).unwrap();
    handles.execute(&files, IoRequest::Lock).unwrap();
}

#[test]
fn a_panicking_files_fails_the_request_instead_of_unwinding() {
    let mut handles = Handles::new();
    let error = handles.execute(&Panicking, IoRequest::List).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Internal);
}

#[test]
fn dispatch_defers_file_operations_unless_inline() {
    let files = MemFiles::new();
    let mut handles = Handles::new();
    assert!(matches!(
        handles.dispatch(&files, IoRequest::List, false),
        Dispatched::Deferred(_)
    ));
    assert!(matches!(
        handles.dispatch(&files, IoRequest::List, true),
        Dispatched::Done(Ok(_))
    ));
}
