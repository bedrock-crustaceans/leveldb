use crate::support::common::{key, options, value};
use std::future::Future;
use std::time::Duration;

use leveldb_tokio::{Db, ErrorKind};

const LIMIT: Duration = Duration::from_secs(60);

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("the test hung")
}

#[tokio::test(flavor = "multi_thread")]
async fn close_releases_the_lock_for_an_immediate_reopen() {
    within(async {
        let scratch = tempfile::tempdir().unwrap();
        let dir = scratch.path().join("db");
        let db = Db::open(&dir, options(8192)).await.unwrap();
        for i in 0..400 {
            db.put(key(i), value(i)).await.unwrap();
        }
        let clone = db.clone();
        db.close().await.unwrap();
        let rejected = clone.put(b"late", b"1").await.unwrap_err();
        assert_eq!(rejected.kind(), ErrorKind::Closed);
        let again = Db::open(&dir, options(8192)).await.unwrap();
        for i in 0..400 {
            assert_eq!(again.get(key(i)).await.unwrap(), Some(value(i)));
        }
        again.close().await.unwrap();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn close_with_work_pending_answers_everything_and_keeps_acknowledged_writes() {
    within(async {
        let scratch = tempfile::tempdir().unwrap();
        let dir = scratch.path().join("db");
        let db = Db::open(&dir, options(8192)).await.unwrap();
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
        let again = Db::open(&dir, options(8192)).await.unwrap();
        for i in acknowledged {
            assert_eq!(again.get(key(i)).await.unwrap(), Some(value(i)), "key {i}");
        }
        again.close().await.unwrap();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reopen_right_after_dropping_waits_for_the_lock() {
    within(async {
        let scratch = tempfile::tempdir().unwrap();
        let dir = scratch.path().join("db");
        let reopen = options(8192).lock_retry(Duration::from_secs(30));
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
    })
    .await;
}
