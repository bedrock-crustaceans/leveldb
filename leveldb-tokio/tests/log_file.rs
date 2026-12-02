use leveldb_tokio::{Db, Options, log_file};
use tracing_subscriber::layer::SubscriberExt;

struct Dir(std::path::PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let path = std::env::temp_dir().join(format!(
            "leveldb-tokio-logfile-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn run(dir: &Dir, other: &Dir) {
    let options = Options::default().create_if_missing(true);
    let db = Db::open(&dir.0, options.clone()).await.unwrap();
    let elsewhere = Db::open(&other.0, options).await.unwrap();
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
    let dir = Dir::new("a");
    let other = Dir::new("b");
    std::fs::create_dir_all(&dir.0).unwrap();
    std::fs::create_dir_all(&other.0).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();

    let subscriber = tracing_subscriber::registry().with(log_file(&dir.0).unwrap());
    tracing::subscriber::with_default(subscriber, || runtime.block_on(run(&dir, &other)));

    let log = std::fs::read_to_string(dir.0.join("LOG")).unwrap();
    assert!(log.contains("Opened the database"), "{log}");
    assert!(log.contains("Flushed a memtable"), "{log}");
    assert_eq!(log.matches("Opened the database").count(), 1, "{log}");
    let line = log.lines().next().unwrap();
    assert_eq!(line.as_bytes()[4], b'/', "{line}");
    assert_eq!(line.as_bytes()[10], b'-', "{line}");
    assert!(!other.0.join("LOG").exists());

    drop(log_file(&dir.0).unwrap());
    assert_eq!(std::fs::read_to_string(dir.0.join("LOG.old")).unwrap(), log);
}
