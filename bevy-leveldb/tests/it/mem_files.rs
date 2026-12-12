use crate::support::{get, open_ready, put, wait};
use bevy_leveldb::Options;
use bevy_leveldb::files::FileId;
use bevy_leveldb::{Files, LevelDb, MemFiles, StdFiles};

fn write_db(dir: &std::path::Path) {
    let options = Options::default().create_if_missing(true);
    let mut db = open_ready(LevelDb::open_with(StdFiles::new(dir), options).unwrap());
    for i in 0..50 {
        put(
            &mut db,
            format!("key{i:03}").as_bytes(),
            format!("value{i}").as_bytes(),
        );
    }
    let ticket = db.close();
    wait(&mut db, ticket).unwrap();
}

fn assert_db(files: impl Files) {
    let mut db = open_ready(LevelDb::open_with(files, Options::default()).unwrap());
    for i in 0..50 {
        assert_eq!(
            get(&mut db, format!("key{i:03}").as_bytes()),
            Some(format!("value{i}").into_bytes())
        );
    }
}

#[test]
fn a_std_files_database_loads_into_memory_and_saves_back() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let nested = target.path().join("nested");
    write_db(source.path());
    std::fs::write(source.path().join("notes.txt"), b"foreign").unwrap();
    let files = MemFiles::load(source.path()).unwrap();
    assert!(files.files().keys().all(|file| *file != FileId::Lock));
    files.save(&nested).unwrap();
    assert_db(files);
    assert_db(StdFiles::new(&nested));
}
