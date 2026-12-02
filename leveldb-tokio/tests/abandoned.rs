use std::collections::HashSet;
use std::time::Duration;

use leveldb_tokio::files::{FileId, MemFiles};
use leveldb_tokio::{Db, Options};

fn tables(io: &MemFiles) -> HashSet<FileId> {
    io.files()
        .into_keys()
        .filter(|file| matches!(file, FileId::Table(_)))
        .collect()
}

async fn rewrite_everything(db: &Db) {
    for i in 0..200 {
        db.put(format!("key{i:04}").as_bytes(), [b'x'; 64])
            .await
            .unwrap();
    }
    db.flush().await.unwrap();
    db.compact_range(None, None).await.unwrap();
    db.wait_idle().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_an_iterator_whose_future_was_dropped_is_closed() {
    let io = MemFiles::new();
    let options = Options::default().create_if_missing(true);
    let db = Db::open_with(io.clone(), options).await.unwrap();
    rewrite_everything(&db).await;
    let before = tables(&io);
    assert!(!before.is_empty());

    for _ in 0..20 {
        let _ = tokio::time::timeout(Duration::ZERO, db.cursor()).await;
    }
    rewrite_everything(&db).await;

    let after = tables(&io);
    assert!(before.is_disjoint(&after), "{before:?} {after:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_live_iterator_keeps_the_tables_it_reads() {
    let io = MemFiles::new();
    let options = Options::default().create_if_missing(true);
    let db = Db::open_with(io.clone(), options).await.unwrap();
    rewrite_everything(&db).await;
    let before = tables(&io);

    let iter = db.cursor().await.unwrap();
    rewrite_everything(&db).await;

    assert!(!before.is_disjoint(&tables(&io)));
    drop(iter);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_dropped_reads_are_cancelled_without_disturbing_later_requests() {
    let io = MemFiles::new();
    let options = Options::default().create_if_missing(true);
    let db = Db::open_with(io.clone(), options).await.unwrap();
    rewrite_everything(&db).await;

    for i in 0..200 {
        let key = format!("key{i:04}");
        let _ = tokio::time::timeout(Duration::ZERO, db.get(key.as_bytes())).await;
    }
    for i in 0..200 {
        let key = format!("key{i:04}");
        assert_eq!(db.get(key.as_bytes()).await.unwrap(), Some(vec![b'x'; 64]));
    }
}
