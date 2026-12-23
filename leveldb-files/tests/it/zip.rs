#![cfg(feature = "zip")]

use leveldb::ErrorKind;
use leveldb_files::{MemFiles, ZipLimits};
use std::io::{Cursor, Write};
use zip_writer::write::SimpleFileOptions;

fn bomb(name: &str, mib: usize) -> Vec<u8> {
    let mut writer = zip_writer::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .start_file(
            name,
            SimpleFileOptions::default()
                .compression_method(zip_writer::CompressionMethod::Deflated),
        )
        .unwrap();
    let chunk = vec![0u8; 1 << 20];
    for _ in 0..mib {
        writer.write_all(&chunk).unwrap();
    }
    writer.finish().unwrap().into_inner()
}

#[test]
fn regression_host20_zip_bomb_is_rejected_instead_of_inflated() {
    let limits = ZipLimits::new(4 << 20, 16 << 20);
    let bytes = bomb("db/000005.ldb", 8);
    assert!(MemFiles::from_zip_with(&bytes, "db/", limits).is_err());
}

#[test]
fn regression_host20_zip_limits_count_inflated_bytes_and_skip_other_names() {
    let tight = ZipLimits::new(1 << 20, 4 << 20);
    assert!(MemFiles::from_zip_with(&bomb("db/000005.ldb", 2), "db/", tight).is_err());
    let skipped = MemFiles::from_zip_with(&bomb("db/notes.txt", 8), "db/", tight).unwrap_err();
    assert_eq!(skipped.kind(), ErrorKind::NotFound);
    assert!(MemFiles::from_zip_with(&bomb("db/000005.ldb", 1), "db/", tight).is_ok());
    let total = ZipLimits::new(1 << 20, 1 << 19);
    assert!(MemFiles::from_zip_with(&bomb("db/000005.ldb", 1), "db/", total).is_err());
}

#[test]
fn zip_stored_entries_are_read_and_other_names_are_skipped() {
    let mut writer = zip_writer::ZipWriter::new(Cursor::new(Vec::new()));
    let stored =
        SimpleFileOptions::default().compression_method(zip_writer::CompressionMethod::Stored);
    writer.start_file("other/000005.ldb", stored).unwrap();
    writer.write_all(b"skipped").unwrap();
    writer.start_file("db/000007.ldb", stored).unwrap();
    writer.write_all(b"kept").unwrap();
    let bytes = writer.finish().unwrap().into_inner();
    let files = MemFiles::from_zip(&bytes, "db/").unwrap().files();
    assert_eq!(files.len(), 1);
    assert_eq!(files.values().next().unwrap(), b"kept");
}

#[test]
fn zip_unlimited_limits_keep_the_contents() {
    let mut writer = zip_writer::ZipWriter::new(Cursor::new(Vec::new()));
    let stored =
        SimpleFileOptions::default().compression_method(zip_writer::CompressionMethod::Stored);
    writer.start_file("db/000007.ldb", stored).unwrap();
    writer.write_all(b"kept").unwrap();
    let bytes = writer.finish().unwrap().into_inner();
    let unlimited = ZipLimits::new(usize::MAX, usize::MAX);
    let files = MemFiles::from_zip_with(&bytes, "db/", unlimited)
        .unwrap()
        .files();
    assert_eq!(files.values().next().unwrap(), b"kept");
}

fn zip_of(files: &MemFiles, prefix: &str) -> Vec<u8> {
    let mut writer = zip_writer::ZipWriter::new(Cursor::new(Vec::new()));
    let options =
        SimpleFileOptions::default().compression_method(zip_writer::CompressionMethod::Deflated);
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
fn from_zip_reads_a_database_with_and_without_a_prefix() {
    let files = MemFiles::from_named([
        ("CURRENT", b"MANIFEST-000002\n".to_vec()),
        ("MANIFEST-000002", b"m".to_vec()),
        ("000005.ldb", b"t".to_vec()),
    ])
    .unwrap();
    for (stored, asked) in [
        ("", ""),
        ("db/", "db/"),
        ("db/", "db"),
        ("db/", "/db/"),
        ("worlds/db/", "worlds/db"),
    ] {
        let loaded = MemFiles::from_zip(&zip_of(&files, stored), asked).unwrap();
        assert_eq!(loaded.files(), files.files(), "{asked:?}");
    }
}

#[test]
fn from_zip_without_a_database_under_the_prefix_is_not_found() {
    let files = MemFiles::from_named([("CURRENT", b"MANIFEST-000002\n".to_vec())]).unwrap();
    for prefix in ["", "d", "typo", "worlds/db"] {
        let error = MemFiles::from_zip(&zip_of(&files, "db/"), prefix).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound, "{prefix:?}");
    }
}

#[test]
fn from_zip_rejects_a_blob_that_is_not_a_zip() {
    let error = MemFiles::from_zip(b"definitely not a zip archive", "").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Corruption);
}
