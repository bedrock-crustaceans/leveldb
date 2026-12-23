use super::*;
use leveldb::FileNum;

#[test]
fn mem_files_append_read_and_rename() {
    let files = MemFiles::new();
    let name = FileId::Log(FileNum::new(3).unwrap());
    let handle = files.create(name).unwrap();
    files.append(&handle, b"hello ".to_vec()).unwrap();
    files.append(&handle, b"world".to_vec()).unwrap();
    assert_eq!(files.read(&handle, 6, 100).unwrap(), &b"world"[..]);
    assert_eq!(files.read(&handle, 3, 5).unwrap(), &b"lo wo"[..]);
    files.rename(name, FileId::Current).unwrap();
    assert_eq!(
        files.read_file(FileId::Current),
        Some(b"hello world".to_vec())
    );
    assert_eq!(files.read_file(name), None);
}

#[test]
fn mem_files_read_any_range_across_chunks() {
    let files = MemFiles::new();
    let name = FileId::Table(FileNum::new(4).unwrap());
    let handle = files.create(name).unwrap();
    let mut whole = Vec::new();
    for size in [1, 7, 0, 3, 64, 2, 9] {
        let chunk: Vec<u8> = (0..size)
            .map(|i| u8::try_from((whole.len() + i) % 251).unwrap())
            .collect();
        whole.extend_from_slice(&chunk);
        files.append(&handle, chunk).unwrap();
    }
    for offset in 0..=whole.len() + 2 {
        for len in [0, 1, 5, 13, 200] {
            let start = offset.min(whole.len());
            let end = (offset + len).min(whole.len());
            assert_eq!(
                files.read(&handle, offset as u64, len).unwrap(),
                &whole[start..end],
                "offset {offset} len {len}"
            );
        }
    }
    assert_eq!(files.read_file(name), Some(whole));
}

#[test]
fn mem_files_lock_is_exclusive_until_the_handle_drops() {
    let first = MemFiles::new();
    let second = first.clone();
    let lock = first.lock().unwrap();
    assert!(second.lock().is_err());
    drop(lock);
    second.lock().unwrap();
}

#[test]
fn mem_files_count_open_read_handles() {
    let files = MemFiles::new();
    let name = FileId::Table(FileNum::new(5).unwrap());
    files.write_file(name, b"abc".to_vec());
    let handle = files.open(name).unwrap();
    assert_eq!(files.open_handles(), 1);
    drop(handle);
    assert_eq!(files.open_handles(), 0);
    assert!(files.open(FileId::Table(FileNum::new(6).unwrap())).is_err());
}

#[test]
fn a_stale_lock_handle_dropping_keeps_the_new_holders_lock() {
    let files = MemFiles::new();
    let old = files.lock().unwrap();
    files.unlock();
    let new = files.lock().unwrap();
    drop(old);
    assert!(files.lock().is_err());
    drop(new);
    files.lock().unwrap();
}

#[test]
fn crash_drops_the_unsynced_tail_and_keeps_the_synced_prefix() {
    let files = MemFiles::new();
    let name = FileId::Log(FileNum::new(3).unwrap());
    let handle = files.create(name).unwrap();
    files.append(&handle, b"synced ".to_vec()).unwrap();
    files.sync(&handle).unwrap();
    files.append(&handle, b"tail".to_vec()).unwrap();
    assert_eq!(files.read_file(name), Some(b"synced tail".to_vec()));
    files.sync_dir().unwrap();
    let crashed = files.crash();
    assert_eq!(crashed.read_file(name), Some(b"synced ".to_vec()));
    assert_eq!(files.read_file(name), Some(b"synced tail".to_vec()));
    files.sync(&handle).unwrap();
    assert_eq!(files.crash().read_file(name), Some(b"synced tail".to_vec()));
}

#[test]
fn crash_keeps_a_file_created_but_never_synced_empty() {
    let files = MemFiles::new();
    let name = FileId::Table(FileNum::new(7).unwrap());
    let handle = files.create(name).unwrap();
    files.append(&handle, b"lost".to_vec()).unwrap();
    files.sync_dir().unwrap();
    assert_eq!(files.crash().read_file(name), Some(Vec::new()));
}

#[test]
fn crash_keeps_the_durable_length_across_a_rename_and_frees_the_lock() {
    let files = MemFiles::new();
    let name = FileId::Table(FileNum::new(8).unwrap());
    let _lock = files.lock().unwrap();
    let handle = files.create(name).unwrap();
    files.append(&handle, b"ab".to_vec()).unwrap();
    files.sync(&handle).unwrap();
    files.append(&handle, b"cd".to_vec()).unwrap();
    files.rename(name, FileId::Current).unwrap();
    files.sync_dir().unwrap();
    let crashed = files.crash();
    assert_eq!(crashed.read_file(FileId::Current), Some(b"ab".to_vec()));
    assert_eq!(crashed.read_file(name), None);
    crashed.lock().unwrap();
}

#[test]
fn crash_undoes_a_rename_and_a_creation_until_the_directory_is_synced() {
    let current = FileId::Current;
    let temp = FileId::Temp(FileNum::new(4).unwrap());
    let table = FileId::Table(FileNum::new(5).unwrap());
    let files = MemFiles::from_files(HashMap::from([(current, b"old".to_vec())]));
    for (file, contents) in [(temp, b"new"), (table, b"tab")] {
        let handle = files.create(file).unwrap();
        files.append(&handle, contents.to_vec()).unwrap();
        files.sync(&handle).unwrap();
    }
    assert_eq!(files.crash().read_file(temp), None);
    files.rename(temp, current).unwrap();
    let crashed = files.crash();
    assert_eq!(crashed.read_file(current), Some(b"old".to_vec()));
    assert_eq!(crashed.read_file(table), None);

    files.sync_dir().unwrap();
    assert_eq!(files.crash().files(), files.files());

    files.remove(table).unwrap();
    assert_eq!(files.crash().read_file(table), None);
}
