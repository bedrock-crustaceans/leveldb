use leveldb_tokio::files::{FileId, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options};

use std::path::PathBuf;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("leveldb-mem-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn write_db(dir: &std::path::Path) {
    let db = Db::open(dir, Options::default().create_if_missing(true))
        .await
        .unwrap();
    for i in 0..50 {
        db.put(format!("key{i:03}"), format!("value{i}"))
            .await
            .unwrap();
    }
    db.close().await.unwrap();
}

async fn assert_db(files: impl leveldb_tokio::files::Files) {
    let db = Db::open_with(files, Options::default()).await.unwrap();
    for i in 0..50 {
        assert_eq!(
            db.get(format!("key{i:03}")).await.unwrap(),
            Some(format!("value{i}").into_bytes())
        );
    }
    db.close().await.unwrap();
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
    assert!(files.read_file(FileId::Current).is_some());
}

#[test]
fn test_from_named_rejects_two_names_for_one_file() {
    let error =
        MemFiles::from_named([("000005.ldb", vec![1]), ("000005.sst", vec![2])]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[tokio::test]
async fn test_load_then_open_reads_what_std_files_wrote() {
    let dir = temp_dir("load");
    write_db(&dir).await;
    std::fs::write(dir.join("notes.txt"), b"foreign").unwrap();
    let files = MemFiles::load(&dir).unwrap();
    assert!(files.files().keys().all(|file| *file != FileId::Lock));
    assert_db(files).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_save_then_load_round_trips_and_std_files_opens_it() {
    let source = temp_dir("save-source");
    let target = temp_dir("save-target").join("nested");
    write_db(&source).await;
    let files = MemFiles::load(&source).unwrap();
    files.save(&target).unwrap();
    assert_eq!(MemFiles::load(&target).unwrap().files(), files.files());
    let leftovers = std::fs::read_dir(&target)
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().ends_with(".saving")
        })
        .count();
    assert_eq!(leftovers, 0);

    let db = Db::open(&target, Options::default()).await.unwrap();
    assert_eq!(db.get("key007").await.unwrap(), Some(b"value7".to_vec()));
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(&source);
    let _ = std::fs::remove_dir_all(target.parent().unwrap());
}

#[tokio::test]
async fn test_save_refuses_a_directory_that_holds_a_database() {
    let dir = temp_dir("save-refuse");
    write_db(&dir).await;
    let error = MemFiles::new().save(&dir).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    let _ = std::fs::remove_dir_all(&dir);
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

    #[tokio::test]
    async fn test_from_zip_opens_a_database_with_and_without_a_prefix() {
        let dir = temp_dir("zip");
        write_db(&dir).await;
        let files = MemFiles::load(&dir).unwrap();
        for prefix in ["", "db/"] {
            let loaded = MemFiles::from_zip(&zip_of(&files, prefix), prefix).unwrap();
            assert_eq!(loaded.files(), files.files());
            assert_db(loaded).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_from_zip_rejects_a_blob_that_is_not_a_zip() {
        let error = MemFiles::from_zip(b"definitely not a zip archive", "").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Corruption);
    }
}

#[tokio::test]
async fn test_databases_share_one_io_pool() {
    use leveldb_tokio::files::IoPool;
    use std::sync::Arc;

    let pool = Arc::new(IoPool::new(2).unwrap());
    let options = || Options::default().create_if_missing(true);
    let first = Db::open_with_pool(MemFiles::new(), options(), pool.clone())
        .await
        .unwrap();
    let second = Db::open_with_pool(MemFiles::new(), options(), pool.clone())
        .await
        .unwrap();
    first.put("a", "1").await.unwrap();
    second.put("a", "2").await.unwrap();
    first.close().await.unwrap();
    assert_eq!(second.get("a").await.unwrap(), Some(b"2".to_vec()));
    second.close().await.unwrap();
    assert_eq!(pool.threads(), 2);
}
