use crate::support::common::{key, options, scan_down, scan_up};
use std::time::Instant;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options, ReadOptions, WriteBatch, WriteOptions, destroy};

async fn open_memory() -> Db {
    Db::open_with(MemFiles::new(), options(4 << 20))
        .await
        .unwrap()
}

#[tokio::test]
async fn batches_are_atomic_and_ordered() {
    let db = open_memory().await;
    let mut batch = WriteBatch::new();
    batch.put(b"x", b"1");
    batch.put(b"y", b"2");
    batch.delete(b"x");
    batch.put(b"x", b"3");
    db.write_with(batch, WriteOptions::synced()).await.unwrap();
    assert_eq!(db.get(b"x").await.unwrap(), Some(b"3".to_vec()));
    assert_eq!(db.get(b"y").await.unwrap(), Some(b"2".to_vec()));
}

#[tokio::test]
async fn iterators_walk_both_directions() {
    let db = open_memory().await;
    for i in 0..100 {
        db.put(key(i), format!("v{i}").as_bytes()).await.unwrap();
    }
    let it = db.cursor().await.unwrap();
    let ascending = scan_up(&it).await;
    assert_eq!(ascending.len(), 100);
    assert!(ascending.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(scan_down(&it).await, ascending);
    assert_eq!(
        it.seek(key(50)).await.unwrap().map(|(k, _)| k.to_vec()),
        Some(key(50))
    );
    assert_eq!(
        it.seek(b"key000050x")
            .await
            .unwrap()
            .map(|(k, _)| k.to_vec()),
        Some(key(51))
    );
    assert_eq!(it.seek(b"zzz").await.unwrap(), None);
    assert_eq!(
        it.seek(key(10)).await.unwrap().map(|(k, _)| k.to_vec()),
        Some(key(10))
    );
    assert_eq!(
        it.prev().await.unwrap().map(|(k, _)| k.to_vec()),
        Some(key(9))
    );
}

#[tokio::test]
async fn data_persists_across_reopen_on_disk() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    {
        let db = Db::open(&dir, options(64 << 10)).await.unwrap();
        for i in 0..2000 {
            db.put(key(i), [b'x'; 100]).await.unwrap();
        }
        db.delete(key(7)).await.unwrap();
        db.close().await.unwrap();
    }
    {
        let db = Db::open(&dir, options(64 << 10)).await.unwrap();
        assert_eq!(db.get(key(0)).await.unwrap(), Some(vec![b'x'; 100]));
        assert_eq!(db.get(key(7)).await.unwrap(), None);
        assert_eq!(db.get(key(1999)).await.unwrap(), Some(vec![b'x'; 100]));
        let it = db.cursor().await.unwrap();
        assert_eq!(scan_up(&it).await.len(), 1999);
        db.close().await.unwrap();
    }
    destroy(&dir).await.unwrap();
    assert!(!dir.exists());
}

#[tokio::test]
async fn a_locked_or_destroyed_directory_cannot_be_opened() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let strict = Options::default().create_if_missing(false);
    assert!(Db::open(&dir, strict.clone()).await.is_err());
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    db.put(b"a", b"1").await.unwrap();
    assert!(Db::open(&dir, options(4 << 20)).await.is_err());
    db.close().await.unwrap();
    destroy(&dir).await.unwrap();
    assert!(Db::open(&dir, strict).await.is_err());
    destroy(&dir).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_tasks_share_one_db() {
    let db = Db::open_with(MemFiles::new(), options(32 << 10))
        .await
        .unwrap();
    let mut tasks = vec![];
    for worker in 0..8_u32 {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..250 {
                let k = format!("w{worker}-{i:04}").into_bytes();
                db.put(&k, &k).await.unwrap();
                assert_eq!(db.get(&k).await.unwrap(), Some(k));
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let it = db.cursor().await.unwrap();
    assert_eq!(scan_up(&it).await.len(), 2000);
}

#[tokio::test]
async fn interleaved_tasks_on_a_current_thread_runtime() {
    let db = Db::open_with(MemFiles::new(), options(16 << 10))
        .await
        .unwrap();
    let writers: Vec<_> = (0..4_u32)
        .map(|w| {
            let db = db.clone();
            tokio::spawn(async move {
                for i in 0..500 {
                    db.put(format!("{w}-{i:04}").as_bytes(), [b'v'; 64])
                        .await
                        .unwrap();
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
    db.wait_idle().await.unwrap();
    assert_eq!(scan_up(&db.cursor().await.unwrap()).await.len(), 2000);
}

#[tokio::test]
#[ignore = "timing sanity check; run with --release --nocapture"]
async fn timing_ten_thousand_puts_and_gets() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    let start = Instant::now();
    for i in 0..10_000 {
        db.put(key(i), [b'v'; 100]).await.unwrap();
    }
    let puts = start.elapsed();
    let start = Instant::now();
    for i in 0..10_000 {
        assert!(db.get(key(i)).await.unwrap().is_some());
    }
    let gets = start.elapsed();
    println!("10k sequential puts: {puts:?}, 10k sequential gets: {gets:?}");
    db.close().await.unwrap();
    destroy(&dir).await.unwrap();
}

#[tokio::test]
async fn a_request_is_submitted_when_the_method_is_called_not_when_it_is_polled() {
    let db = open_memory().await;
    let never_polled = db.put(b"eager", b"1");
    drop(never_polled);
    db.flush().await.unwrap();
    let wait_for_the_put = ReadOptions::default().wait_for_pending_writes(true);
    let value = db.get_with(b"eager", wait_for_the_put).await.unwrap();
    assert_eq!(value, Some(b"1".to_vec()));
}

#[tokio::test]
async fn futures_made_in_a_row_run_in_call_order() {
    let db = open_memory().await;
    let first = db.put(b"k", b"1");
    let second = db.put(b"k", b"2");
    second.await.unwrap();
    first.await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(db.get(b"k").await.unwrap(), Some(b"2".to_vec()));
}

#[tokio::test]
async fn entries_implement_stream_and_a_closed_database_is_an_error() {
    use futures_core::Stream;
    use std::pin::Pin;

    let db = open_memory().await;
    db.put(b"a", b"1").await.unwrap();
    let mut stream = db.iter();
    let first = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
    let (key, value) = first.unwrap().unwrap();
    assert_eq!((&key[..], &value[..]), (&b"a"[..], &b"1"[..]));
    let end = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
    assert!(end.is_none());

    db.close().await.unwrap();
    let mut closed = db.iter();
    assert!(closed.next().await.unwrap().is_err());
    assert!(closed.next().await.is_none());
}
