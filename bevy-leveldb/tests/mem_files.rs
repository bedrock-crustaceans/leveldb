mod support;

use bevy_leveldb::files::FileId;
use bevy_leveldb::{ErrorKind, Options};
use bevy_leveldb::{Files, LevelDb, MemFiles, StdFiles};
use support::{TempDir, get, open_ready, put, wait};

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
    wait(&mut db, &ticket).unwrap();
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
fn test_from_named_skips_lock_logs_and_foreign_names() {
    let files = MemFiles::from_named([
        ("CURRENT", b"MANIFEST-000002\n".to_vec()),
        ("LOCK", Vec::new()),
        ("LOG", b"info".to_vec()),
        ("LOG.old", b"info".to_vec()),
        ("notes.txt", b"foreign".to_vec()),
        ("MANIFEST-000002", b"m".to_vec()),
        ("000005.ldb", b"t".to_vec()),
    ])
    .unwrap();
    let mut names: Vec<String> = files.files().keys().map(|file| file.file_name()).collect();
    names.sort();
    assert_eq!(names, ["000005.ldb", "CURRENT", "MANIFEST-000002"]);
}

#[test]
fn test_from_named_rejects_two_names_for_one_file() {
    let error =
        MemFiles::from_named([("000005.ldb", vec![1]), ("000005.sst", vec![2])]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn test_load_then_open_reads_what_std_files_wrote() {
    let dir = TempDir::new("mem-load");
    write_db(dir.path());
    std::fs::write(dir.path().join("notes.txt"), b"foreign").unwrap();
    let files = MemFiles::load(dir.path()).unwrap();
    assert!(files.files().keys().all(|file| *file != FileId::Lock));
    assert_db(files);
}

#[test]
fn test_save_then_load_round_trips_and_std_files_opens_it() {
    let source = TempDir::new("mem-save-source");
    let target = TempDir::new("mem-save-target");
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

#[test]
fn test_save_refuses_a_directory_that_holds_a_database() {
    let dir = TempDir::new("mem-save-refuse");
    write_db(dir.path());
    let error = MemFiles::new().save(dir.path()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[cfg(feature = "zip")]
mod zipped {
    use super::*;
    use std::io::Write;

    fn zip_of(files: &MemFiles, prefix: &str) -> Vec<u8> {
        let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        if !prefix.is_empty() {
            writer.add_directory(prefix, options).unwrap();
        }
        writer.start_file("level.dat", options).unwrap();
        writer.write_all(b"foreign").unwrap();
        writer
            .add_directory(format!("{prefix}nested/"), options)
            .unwrap();
        writer
            .start_file(format!("{prefix}nested/000009.ldb"), options)
            .unwrap();
        writer.write_all(b"ignored").unwrap();
        for (file, contents) in files.files() {
            writer
                .start_file(format!("{prefix}{}", file.file_name()), options)
                .unwrap();
            writer.write_all(&contents).unwrap();
        }
        writer.finish().unwrap().into_inner()
    }

    #[test]
    fn test_from_zip_opens_a_database_with_and_without_a_prefix() {
        let dir = TempDir::new("mem-zip");
        write_db(dir.path());
        let files = MemFiles::load(dir.path()).unwrap();
        for prefix in ["", "db/"] {
            let loaded = MemFiles::from_zip(&zip_of(&files, prefix), prefix).unwrap();
            assert_eq!(loaded.files(), files.files());
            assert_db(loaded);
        }
    }

    #[test]
    fn test_from_zip_rejects_a_blob_that_is_not_a_zip() {
        let error = MemFiles::from_zip(b"definitely not a zip archive", "").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Corruption);
    }
}
