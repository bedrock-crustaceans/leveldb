#![cfg(feature = "mmap")]

mod support;

use bevy_leveldb::{LevelDb, Property, StdFiles};
use support::{TempDir, get, open_ready, put, small_options, wait};

#[test]
fn test_a_database_on_mapped_tables_compacts_removes_and_reopens() {
    let dir = TempDir::new("mapped");
    for round in 0..2_u8 {
        let files = unsafe { StdFiles::new_mapped(dir.path()) };
        let mut db = open_ready(LevelDb::open_with(files, small_options()).unwrap());
        for i in 0..2000_u32 {
            let key = format!("key{i:06}").into_bytes();
            if round == 1 {
                assert_eq!(get(&mut db, &key), Some(vec![0; 64]), "{i}");
            }
            put(&mut db, &key, &[round; 64]);
        }
        let ticket = db.compact_range(None, None);
        wait(&mut db, &ticket).unwrap();
        let ticket = db.wait_idle();
        wait(&mut db, &ticket).unwrap();
        assert_eq!(get(&mut db, b"key000007"), Some(vec![round; 64]));
        let mut live = 0;
        for level in 0..7 {
            let ticket = db.property(Property::NumFilesAtLevel(level));
            live += wait(&mut db, &ticket)
                .unwrap()
                .unwrap()
                .parse::<usize>()
                .unwrap();
        }
        let on_disk = std::fs::read_dir(dir.path())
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
        let ticket = db.close();
        wait(&mut db, &ticket).unwrap();
    }
}
