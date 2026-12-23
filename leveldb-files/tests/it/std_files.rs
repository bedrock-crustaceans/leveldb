use leveldb::engine::FileId;
use leveldb::{ErrorKind, FileNum};
use leveldb_files::{Files, StdFiles};

fn num(n: u64) -> FileNum {
    FileNum::new(n).unwrap()
}

#[test]
fn many_read_handles_stay_usable_until_dropped() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().to_path_buf();
    let files = StdFiles::new(&dir);
    let _lock = files.lock().unwrap();
    for n in 1..=12u64 {
        let file = FileId::Table(num(n));
        let writer = files.create(file).unwrap();
        files
            .append(&writer, format!("table {n}").into_bytes())
            .unwrap();
        files.sync(&writer).unwrap();
    }
    let readers: Vec<_> = (1..=12u64)
        .map(|n| files.open(FileId::Table(num(n))).unwrap())
        .collect();
    for (n, reader) in (1..=12u64).zip(&readers) {
        assert_eq!(
            files.read(reader, 0, 64).unwrap(),
            format!("table {n}").into_bytes()
        );
    }
    drop(readers);
    let again = files.open(FileId::Table(num(1))).unwrap();
    assert_eq!(files.read(&again, 0, 64).unwrap(), &b"table 1"[..]);
    drop(again);
}

#[test]
fn appending_continues_while_the_file_is_read() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().to_path_buf();
    let files = StdFiles::new(&dir);
    let _lock = files.lock().unwrap();
    let log = FileId::Log(num(1));
    let writer = files.create(log).unwrap();
    files.append(&writer, "one".as_bytes().to_vec()).unwrap();
    let reader = files.open(log).unwrap();
    files.append(&writer, "two".as_bytes().to_vec()).unwrap();
    assert_eq!(files.read(&reader, 0, 64).unwrap(), &b"onetwo"[..]);
    assert_eq!(files.read(&reader, 1, 3).unwrap(), &b"net"[..]);
    assert_eq!(files.read(&reader, 6, 4).unwrap(), &b""[..]);
    let appender = files.open_append(log).unwrap();
    files
        .append(&appender, "three".as_bytes().to_vec())
        .unwrap();
    assert_eq!(files.read_all(log).unwrap(), &b"onetwothree"[..]);
}

#[test]
fn the_lock_is_exclusive_until_its_handle_is_dropped() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().to_path_buf();
    let files = StdFiles::new(&dir);
    let lock = files.lock().unwrap();
    let error = files.lock().err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Locked);
    drop(lock);
    drop(files.lock().unwrap());
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[allow(clippy::cast_possible_truncation)]
fn another_process_could_lock(dir: &std::path::Path) -> bool {
    use std::os::fd::AsRawFd;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("LOCK"))
        .unwrap();
    let mut request: libc::flock = unsafe { std::mem::zeroed() };
    request.l_type = libc::F_WRLCK as _;
    request.l_whence = libc::SEEK_SET as _;
    unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &raw const request) != -1 }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn regression_host4_the_lock_excludes_fcntl_lockers() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().to_path_buf();
    let files = StdFiles::new(&dir);
    let lock = files.lock().unwrap();
    assert!(!another_process_could_lock(&dir));
    drop(lock);
    assert!(another_process_could_lock(&dir));
}

#[test]
fn regression_host4_a_failed_second_lock_keeps_the_first() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().to_path_buf();
    let files = StdFiles::new(&dir);
    let lock = files.lock().unwrap();
    for _ in 0..3 {
        let error = StdFiles::new(&dir).lock().err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Locked);
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    assert!(!another_process_could_lock(&dir));
    assert_eq!(files.lock().err().unwrap().kind(), ErrorKind::Locked);
    drop(lock);
    drop(files.lock().unwrap());
}

#[test]
fn list_rename_remove_and_archive_work_on_the_directory() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().to_path_buf();
    let files = StdFiles::new(&dir);
    let _lock = files.lock().unwrap();
    let temp = FileId::Temp(num(5));
    let table = FileId::Table(num(5));
    let log = FileId::Log(num(6));
    for file in [temp, log] {
        let handle = files.create(file).unwrap();
        files.append(&handle, "data".as_bytes().to_vec()).unwrap();
    }
    files.rename(temp, table).unwrap();
    let mut listed = files.list().unwrap();
    listed.sort_by_key(|file| format!("{file:?}"));
    assert!(listed.contains(&table) && listed.contains(&log) && !listed.contains(&temp));
    files.archive(log).unwrap();
    assert!(dir.join("lost").join("000006.log").exists());
    assert!(!files.list().unwrap().contains(&log));
    files.create(log).unwrap();
    files.archive(log).unwrap();
    assert_eq!(std::fs::read(dir.join("lost/000006.log")).unwrap(), b"data");
    assert_eq!(std::fs::read(dir.join("lost/000006.log.1")).unwrap(), b"");
    files.remove(table).unwrap();
    assert!(files.read_all(table).is_err());
    assert!(files.remove(table).is_err());
}

#[test]
fn legacy_sst_tables_are_found_under_the_table_id() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().to_path_buf();
    let files = StdFiles::new(&dir);
    let _lock = files.lock().unwrap();
    std::fs::write(dir.join("000007.sst"), b"legacy").unwrap();
    assert_eq!(
        files.read_all(FileId::Table(num(7))).unwrap(),
        &b"legacy"[..]
    );
    let reader = files.open(FileId::Table(num(7))).unwrap();
    assert_eq!(files.read(&reader, 0, 64).unwrap(), &b"legacy"[..]);
}
