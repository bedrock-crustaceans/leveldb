#![cfg(feature = "zip")]

use leveldb_files::{MemFiles, ZipLimits};
use std::io::{Cursor, Write};
use zip::write::SimpleFileOptions;

fn bomb(name: &str, mib: usize) -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .start_file(
            name,
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated),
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
    assert!(MemFiles::from_zip_with(&bomb("db/notes.txt", 8), "db/", tight).is_ok());
    assert!(MemFiles::from_zip_with(&bomb("db/000005.ldb", 1), "db/", tight).is_ok());
    let total = ZipLimits::new(1 << 20, 1 << 19);
    assert!(MemFiles::from_zip_with(&bomb("db/000005.ldb", 1), "db/", total).is_err());
}
