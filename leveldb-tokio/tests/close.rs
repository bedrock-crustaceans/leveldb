use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use leveldb_tokio::{Db, ErrorKind, Options};

const LIMIT: Duration = Duration::from_secs(60);

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("the test hung")
}

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(8192)
}

fn temp_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("leveldb-tokio-close-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn key(i: usize) -> Vec<u8> {
    format!("key-{i:06}").into_bytes()
}

fn value(i: usize) -> Vec<u8> {
    format!("value-{i:06}-{}", "v".repeat(80)).into_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_close_releases_the_lock_for_an_immediate_reopen() {
    within(async {
        let dir = temp_dir("close");
        let db = Db::open(&dir, options()).await.unwrap();
        for i in 0..400 {
            db.put(key(i), value(i)).await.unwrap();
        }
        let clone = db.clone();
        db.close().await.unwrap();
        let rejected = clone.put(b"late", b"1").await.unwrap_err();
        assert_eq!(rejected.kind(), ErrorKind::Closed);
        let again = Db::open(&dir, options()).await.unwrap();
        for i in 0..400 {
            assert_eq!(again.get(key(i)).await.unwrap(), Some(value(i)));
        }
        again.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_close_with_work_pending_answers_everything_and_keeps_acknowledged_writes() {
    within(async {
        let dir = temp_dir("pending");
        let db = Db::open(&dir, options()).await.unwrap();
        let mut writes = Vec::new();
        for i in 0..1500 {
            let db = db.clone();
            writes.push(tokio::spawn(async move { db.put(key(i), value(i)).await }));
        }
        let flush = tokio::spawn({
            let db = db.clone();
            async move { db.flush().await }
        });
        let compact = tokio::spawn({
            let db = db.clone();
            async move { db.compact_range(None, None).await }
        });
        tokio::task::yield_now().await;
        db.close().await.unwrap();
        let mut acknowledged = Vec::new();
        for (i, write) in writes.into_iter().enumerate() {
            match write.await.unwrap() {
                Ok(()) => acknowledged.push(i),
                Err(e) => assert_eq!(e.kind(), ErrorKind::Closed, "write {i}"),
            }
        }
        for result in [flush.await.unwrap(), compact.await.unwrap()] {
            if let Err(e) = result {
                assert_eq!(e.kind(), ErrorKind::Closed);
            }
        }
        let again = Db::open(&dir, options()).await.unwrap();
        for i in acknowledged {
            assert_eq!(again.get(key(i)).await.unwrap(), Some(value(i)), "key {i}");
        }
        again.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_reopen_right_after_dropping_waits_for_the_lock() {
    within(async {
        let dir = temp_dir("drop");
        let reopen = options().lock_retry(Duration::from_secs(30));
        let mut db = Db::open(&dir, reopen.clone()).await.unwrap();
        for round in 0..20 {
            for i in 0..150 {
                db.put(key(round * 150 + i), value(round * 150 + i))
                    .await
                    .unwrap();
            }
            drop(db);
            db = Db::open(&dir, reopen.clone()).await.unwrap();
        }
        let again = db;
        for i in (0..3000).step_by(7) {
            assert_eq!(again.get(key(i)).await.unwrap(), Some(value(i)));
        }
        again.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    })
    .await;
}
