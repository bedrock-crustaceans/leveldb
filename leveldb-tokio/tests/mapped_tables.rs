#![cfg(feature = "mmap")]

use leveldb_tokio::files::{FileId, Files, StdFiles};
use leveldb_tokio::{Db, ErrorKind, FileNum, Options, Property};

use std::path::PathBuf;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("leveldb-mapped-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

fn value(i: usize, round: usize) -> Vec<u8> {
    format!("value-{i}-{round}-{}", "x".repeat(64)).into_bytes()
}

#[test]
fn a_mapped_table_reads_like_a_file_and_refuses_writes() {
    let dir = temp_dir("handle");
    let files = unsafe { StdFiles::new_mapped(&dir) };
    let lock = files.lock().unwrap();
    let table = FileId::Table(FileNum::new(7).unwrap());
    let writer = files.create(table).unwrap();
    files
        .append(&writer, "0123456789".as_bytes().to_vec())
        .unwrap();
    files.sync(&writer).unwrap();
    drop(writer);

    let reader = files.open(table).unwrap();
    assert_eq!(files.read(&reader, 2, 3).unwrap(), &b"234"[..]);
    assert_eq!(files.read(&reader, 8, 100).unwrap(), &b"89"[..]);
    assert_eq!(files.read(&reader, 50, 4).unwrap(), &b""[..]);
    let refused = files.append(&reader, "x".as_bytes().to_vec()).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
    drop(reader);
    files.remove(table).unwrap();
    drop(lock);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_database_on_mapped_tables_compacts_removes_and_reopens() {
    let dir = temp_dir("db");
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(16 << 10);
    for round in 0..2 {
        let db = Db::open_with(unsafe { StdFiles::new_mapped(&dir) }, options.clone())
            .await
            .unwrap();
        for i in 0..3000 {
            if round == 1 {
                assert_eq!(db.get(key(i)).await.unwrap(), Some(value(i, 0)), "{i}");
            }
            db.put(key(i), value(i, round)).await.unwrap();
        }
        db.flush().await.unwrap();
        db.compact_range(None, None).await.unwrap();
        db.wait_idle().await.unwrap();
        for i in (0..3000).step_by(7) {
            assert_eq!(db.get(key(i)).await.unwrap(), Some(value(i, round)), "{i}");
        }
        let mut live = 0;
        for level in 0..7 {
            let count = db.property(Property::NumFilesAtLevel(level)).await.unwrap();
            live += count.unwrap().parse::<usize>().unwrap();
        }
        let on_disk = std::fs::read_dir(&dir)
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|ext| ext == "ldb")
            })
            .count();
        assert_eq!(on_disk, live, "obsolete tables were removed");
        db.close().await.unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);
}
