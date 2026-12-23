use crate::support::{get, key, open_ready, put, small_options, value, wait};
use bevy_leveldb::files::FileId;
use bevy_leveldb::{Files, LevelDb, MemFiles, Options, StdFiles, WriteOptions};
use std::time::{Duration, Instant};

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

#[test]
fn a_power_loss_at_any_step_keeps_every_synced_write() {
    let files = MemFiles::new();
    let options = small_options().max_file_size(8192);
    let mut db = LevelDb::open_with(files.clone(), options.clone()).unwrap();
    let mut images = Vec::new();
    let mut durable = 0;
    for i in 0..300 {
        let sync = i % 5 == 0;
        let mut write = db.put_with(key(i), value(i), WriteOptions::default().sync(sync));
        loop {
            images.push((durable, files.crash()));
            if let Some(result) = db.take(&mut write) {
                result.unwrap();
                break;
            }
            db.drive(Instant::now() + Duration::from_micros(2));
        }
        if sync {
            durable = i + 1;
        }
    }
    assert!(files.files().len() > 5, "no table was written");
    for (step, (durable, image)) in images.into_iter().enumerate() {
        let mut db = open_ready(LevelDb::open_with(image, options.clone()).unwrap());
        for i in (0..durable).rev().step_by(9) {
            assert_eq!(get(&mut db, &key(i)), Some(value(i)), "step {step} key {i}");
        }
    }
}
