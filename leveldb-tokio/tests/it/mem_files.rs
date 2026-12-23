use leveldb_tokio::files::{FileId, MemFiles};
use leveldb_tokio::{Db, HostOptions, Options};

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

#[tokio::test]
async fn a_std_files_database_loads_into_memory_and_saves_back() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let nested = target.path().join("nested");
    write_db(source.path()).await;
    std::fs::write(source.path().join("notes.txt"), b"foreign").unwrap();
    let files = MemFiles::load(source.path()).unwrap();
    assert!(files.files().keys().all(|file| *file != FileId::Lock));
    files.save(&nested).unwrap();
    assert_db(files).await;

    let db = Db::open(&nested, Options::default()).await.unwrap();
    assert_eq!(db.get("key007").await.unwrap(), Some(b"value7".to_vec()));
    db.close().await.unwrap();
}

#[tokio::test]
async fn databases_share_one_io_pool() {
    use leveldb_tokio::IoPool;
    use std::sync::Arc;

    let pool = Arc::new(IoPool::new(2).unwrap());
    let options = || Options::default().create_if_missing(true);
    let first = HostOptions::new()
        .io_pool(pool.clone())
        .open(MemFiles::new(), options())
        .await
        .unwrap();
    let second = HostOptions::new()
        .io_pool(pool.clone())
        .open(MemFiles::new(), options())
        .await
        .unwrap();
    first.put("a", "1").await.unwrap();
    second.put("a", "2").await.unwrap();
    first.close().await.unwrap();
    assert_eq!(second.get("a").await.unwrap(), Some(b"2".to_vec()));
    second.close().await.unwrap();
    assert_eq!(pool.threads(), 2);
}

#[tokio::test]
async fn a_caller_keeps_a_share_of_the_files_it_opens() {
    use leveldb_tokio::files::DynFiles;
    use leveldb_tokio::{Files, StdFiles};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let files = Arc::new(DynFiles::new(Box::new(StdFiles::new(dir.path()))));
    let options = Options::default().create_if_missing(true);
    let db = Db::open_with(files.clone(), options).await.unwrap();
    db.put("a", "1").await.unwrap();
    assert!(files.list().unwrap().contains(&FileId::Current));
    assert!(files.lock().is_err());
    db.close().await.unwrap();
    assert!(files.lock().is_ok());
}
