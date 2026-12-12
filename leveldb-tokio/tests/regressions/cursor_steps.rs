use leveldb::Options;
use leveldb_tokio::Db;
use std::time::Duration;

async fn db() -> Db {
    let db = Db::open_in_memory(Options::default()).await.unwrap();
    for i in 0..10 {
        db.put(format!("k{i}"), "v").await.unwrap();
    }
    db
}

#[tokio::test]
async fn cursor_usable_after_dropped_step() {
    let db = db().await;
    let cursor = db.cursor().await.unwrap();
    cursor.seek_to_first().await.unwrap();
    drop(cursor.advance());
    tokio::task::yield_now().await;
    let next = cursor.advance().await;
    assert!(next.is_ok(), "{next:?}");
}

#[tokio::test]
async fn cursor_usable_after_timed_out_step() {
    let db = db().await;
    let cursor = db.cursor().await.unwrap();
    cursor.seek_to_first().await.unwrap();
    let _ = tokio::time::timeout(Duration::ZERO, cursor.advance()).await;
    let next = cursor.advance().await;
    assert!(next.is_ok(), "{next:?}");
}

#[tokio::test]
async fn overlapping_steps_both_succeed() {
    let db = db().await;
    let cursor = db.cursor().await.unwrap();
    cursor.seek_to_first().await.unwrap();
    let (a, b) = tokio::join!(cursor.advance(), cursor.advance());
    assert!(a.is_ok() && b.is_ok());
}
