#![cfg(feature = "zip")]

use leveldb_tokio::files::MemFiles;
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
#[ignore = "known bug HOST-20"]
fn known_bug_host20_zip_bomb_is_rejected_instead_of_inflated() {
    let bytes = bomb("db/000005.ldb", 512);
    assert!(MemFiles::from_zip(&bytes, "db/").is_err());
}
