use leveldb_tokio::{Db, Options, log_file};
use std::path::Path;
use tracing_subscriber::layer::SubscriberExt;

async fn run(dir: &Path, other: &Path) {
    let options = Options::default().create_if_missing(true);
    let db = Db::open(dir, options.clone()).await.unwrap();
    let elsewhere = Db::open(other, options).await.unwrap();
    db.put(b"a", b"1").await.unwrap();
    db.flush().await.unwrap();
    db.wait_idle().await.unwrap();
    elsewhere.put(b"b", b"2").await.unwrap();
    elsewhere.flush().await.unwrap();
    elsewhere.wait_idle().await.unwrap();
    db.close().await.unwrap();
    elsewhere.close().await.unwrap();
}

#[test]
fn log_file_records_only_its_database_and_keeps_the_previous_log() {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();

    let subscriber = tracing_subscriber::registry().with(log_file(dir.path()).unwrap());
    tracing::subscriber::with_default(subscriber, || {
        runtime.block_on(run(dir.path(), other.path()));
    });

    let log = std::fs::read_to_string(dir.path().join("LOG")).unwrap();
    assert!(log.contains("Opened the database"), "{log}");
    assert!(log.contains("Flushed a memtable"), "{log}");
    assert_eq!(log.matches("Opened the database").count(), 1, "{log}");
    let line = log.lines().next().unwrap();
    assert_eq!(line.as_bytes()[4], b'/', "{line}");
    assert_eq!(line.as_bytes()[10], b'-', "{line}");
    assert!(!other.path().join("LOG").exists());

    drop(log_file(dir.path()).unwrap());
    assert_eq!(
        std::fs::read_to_string(dir.path().join("LOG.old")).unwrap(),
        log
    );
}
