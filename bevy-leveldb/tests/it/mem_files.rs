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
fn load_then_open_reads_what_std_files_wrote() {
    let dir = tempfile::tempdir().unwrap();
    write_db(dir.path());
    std::fs::write(dir.path().join("notes.txt"), b"foreign").unwrap();
    let files = MemFiles::load(dir.path()).unwrap();
    assert!(files.files().keys().all(|file| *file != FileId::Lock));
    assert_db(files);
}

#[test]
fn save_then_load_round_trips_and_std_files_opens_it() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let nested = target.path().join("nested");
    write_db(source.path());
    let files = MemFiles::load(source.path()).unwrap();
    files.save(&nested).unwrap();
    assert_eq!(MemFiles::load(&nested).unwrap().files(), files.files());
    let leftovers = std::fs::read_dir(&nested)
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().ends_with(".saving")
        })
        .count();
    assert_eq!(leftovers, 0);
    assert_db(StdFiles::new(&nested));
}
