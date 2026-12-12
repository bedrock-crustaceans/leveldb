use leveldb_tokio::Property;
use std::time::{Duration, Instant};

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{
    Cursor, Db, ErrorKind, Options, ReadOptions, WriteBatch, WriteOptions, destroy, repair,
};

type Entries = Vec<(Vec<u8>, Vec<u8>)>;

fn options(write_buffer_size: usize) -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(write_buffer_size)
}

async fn open_memory() -> Db {
    Db::open_with(MemFiles::new(), options(4 << 20))
        .await
        .unwrap()
}

fn owned_pair((k, v): leveldb_tokio::Entry) -> (Vec<u8>, Vec<u8>) {
    (k.to_vec(), v.to_vec())
}

async fn forward(cursor: &Cursor) -> Entries {
    let mut found = Entries::new();
    let mut at = cursor.seek_to_first().await.unwrap();
    while let Some(pair) = at {
        found.push(owned_pair(pair));
        at = cursor.advance().await.unwrap();
    }
    found
}

async fn backward(cursor: &Cursor) -> Entries {
    let mut found = descending_raw(cursor).await;
    found.reverse();
    found
}

async fn descending_raw(cursor: &Cursor) -> Entries {
    let mut found = Entries::new();
    let mut at = cursor.seek_to_last().await.unwrap();
    while let Some(pair) = at {
        found.push(owned_pair(pair));
        at = cursor.prev().await.unwrap();
    }
    found
}

fn key(n: u32) -> Vec<u8> {
    [b"key".as_slice(), format!("{n:06}").as_bytes()].concat()
}

#[tokio::test]
async fn crud() {
    let db = open_memory().await;
    assert_eq!(db.get(b"a").await.unwrap(), None);
    db.put(b"a", b"1").await.unwrap();
    db.put(b"b", b"2").await.unwrap();
    assert_eq!(db.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    db.put(b"a", b"3").await.unwrap();
    assert_eq!(db.get(b"a").await.unwrap(), Some(b"3".to_vec()));
    db.delete(b"a").await.unwrap();
    assert_eq!(db.get(b"a").await.unwrap(), None);
    assert_eq!(db.get(b"b").await.unwrap(), Some(b"2".to_vec()));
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
async fn open_in_memory_works() {
    let db = Db::open_in_memory(options(4 << 20)).await.unwrap();
    db.put(b"k", b"v").await.unwrap();
    assert_eq!(db.get(b"k").await.unwrap(), Some(b"v".to_vec()));
}

#[tokio::test]
async fn missing_database_is_an_error_without_create_if_missing() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let strict = Options::default().create_if_missing(false);
    assert!(Db::open(&dir, strict).await.is_err());
    destroy(&dir).await.unwrap();
}

#[tokio::test]
async fn snapshots_see_a_fixed_state() {
    let db = open_memory().await;
    db.put(b"a", b"old").await.unwrap();
    let snapshot = db.snapshot().await.unwrap();
    db.put(b"a", b"new").await.unwrap();
    db.put(b"b", b"added").await.unwrap();
    assert_eq!(snapshot.get(b"a").await.unwrap(), Some(b"old".to_vec()));
    assert_eq!(snapshot.get(b"b").await.unwrap(), None);
    assert_eq!(db.get(b"a").await.unwrap(), Some(b"new".to_vec()));
    let it = snapshot.cursor().await.unwrap();
    assert_eq!(forward(&it).await, vec![(b"a".to_vec(), b"old".to_vec())]);
}

#[tokio::test]
async fn iterators_walk_both_directions() {
    let db = open_memory().await;
    for i in 0..100 {
        db.put(key(i), format!("v{i}").as_bytes()).await.unwrap();
    }
    let it = db.cursor().await.unwrap();
    let ascending = forward(&it).await;
    assert_eq!(ascending.len(), 100);
    assert!(ascending.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(backward(&it).await, ascending);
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
async fn entries_cursor_yields_everything_once() {
    let db = open_memory().await;
    for i in 0..20 {
        db.put(key(i), b"v").await.unwrap();
    }
    let mut entries = db.iter();
    let mut seen = 0;
    while let Some(entry) = entries.next().await {
        assert_eq!(entry.unwrap().0, key(seen));
        seen += 1;
    }
    assert_eq!(seen, 20);
    assert!(entries.next().await.is_none());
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
        assert_eq!(forward(&it).await.len(), 1999);
        db.close().await.unwrap();
    }
    destroy(&dir).await.unwrap();
    assert!(!dir.exists());
}

#[tokio::test]
async fn close_fails_later_requests_and_releases_the_lock() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    db.put(b"a", b"1").await.unwrap();
    db.close().await.unwrap();
    assert!(db.get(b"a").await.is_err());
    assert!(db.put(b"b", b"2").await.is_err());
    let again = Db::open(&dir, options(4 << 20)).await.unwrap();
    assert_eq!(again.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    again.close().await.unwrap();
    destroy(&dir).await.unwrap();
}

#[tokio::test]
async fn second_open_of_a_locked_directory_fails() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    assert!(Db::open(&dir, options(4 << 20)).await.is_err());
    db.close().await.unwrap();
    destroy(&dir).await.unwrap();
}

#[tokio::test]
async fn destroy_removes_the_database() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    db.put(b"a", b"1").await.unwrap();
    db.close().await.unwrap();
    destroy(&dir).await.unwrap();
    let reopened = Db::open(&dir, Options::default().create_if_missing(false)).await;
    assert!(reopened.is_err());
    destroy(&dir).await.unwrap();
}

#[tokio::test]
async fn compact_range_merges_tables_down() {
    let db = Db::open_with(MemFiles::new(), options(16 << 10))
        .await
        .unwrap();
    for round in 0..4 {
        for i in 0..300 {
            db.put(key(i), format!("round{round}-{i}").as_bytes())
                .await
                .unwrap();
        }
        db.flush().await.unwrap();
    }
    db.compact_range(None, None).await.unwrap();
    db.wait_idle().await.unwrap();
    assert_eq!(
        db.property(Property::NumFilesAtLevel(0))
            .await
            .unwrap()
            .as_deref(),
        Some("0")
    );
    for i in 0..300 {
        assert_eq!(
            db.get(key(i)).await.unwrap(),
            Some(format!("round3-{i}").into_bytes())
        );
    }
    let sizes = db
        .approximate_sizes(&[(key(0).as_slice(), key(300).as_slice())])
        .await
        .unwrap();
    assert!(sizes[0] > 0);
    assert!(db.property_raw("leveldb.nope").await.unwrap().is_none());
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
    assert_eq!(forward(&it).await.len(), 2000);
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
    assert_eq!(forward(&db.cursor().await.unwrap()).await.len(), 2000);
}

#[tokio::test]
async fn dropping_all_handles_stops_the_task_and_releases_the_lock() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    db.put(b"a", b"1").await.unwrap();
    let it = db.cursor().await.unwrap();
    let clone = db.clone();
    drop(db);
    drop(clone);
    assert!(it.seek_to_first().await.unwrap().is_some());
    drop(it);
    let deadline = Instant::now() + Duration::from_secs(10);
    let reopened = loop {
        match Db::open(&dir, options(4 << 20)).await {
            Ok(db) => break db,
            Err(e) => {
                assert!(Instant::now() < deadline, "lock never released: {e:?}");
                assert_ne!(e.kind(), ErrorKind::Corruption);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    assert_eq!(reopened.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    reopened.close().await.unwrap();
    destroy(&dir).await.unwrap();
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
async fn shutdown_flushes_and_releases_the_lock_before_returning() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    db.put(b"a", b"1").await.unwrap();
    db.shutdown().await.unwrap();
    let again = Db::open(&dir, options(4 << 20)).await.unwrap();
    assert_eq!(again.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    again.shutdown().await.unwrap();
    destroy(&dir).await.unwrap();
}

#[tokio::test]
async fn repair_recovers_a_database_without_its_manifest() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    for i in 0..50 {
        db.put(format!("key{i:03}").as_bytes(), b"value")
            .await
            .unwrap();
    }
    db.shutdown().await.unwrap();
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("MANIFEST")
        {
            std::fs::remove_file(path).unwrap();
        }
    }
    repair(&dir, options(4 << 20)).await.unwrap();
    let db = Db::open(&dir, options(4 << 20)).await.unwrap();
    assert_eq!(db.get(b"key049").await.unwrap(), Some(b"value".to_vec()));
    db.shutdown().await.unwrap();
    destroy(&dir).await.unwrap();
}

async fn collect_keys(mut entries: leveldb_tokio::Entries) -> Vec<Vec<u8>> {
    let mut found = Vec::new();
    while let Some(entry) = entries.next().await {
        found.push(entry.unwrap().0.to_vec());
    }
    found
}

#[tokio::test]
async fn range_prefix_and_rev_stream_the_matching_entries() {
    let db = open_memory().await;
    for i in 0..300 {
        db.put(key(i), b"v").await.unwrap();
    }
    db.flush().await.unwrap();
    for i in 300..320 {
        db.put(key(i), b"v").await.unwrap();
    }

    assert_eq!(collect_keys(db.iter()).await.len(), 320);
    let middle = collect_keys(db.range(key(10)..key(20))).await;
    assert_eq!(middle, (10..20).map(key).collect::<Vec<_>>());
    let inclusive = collect_keys(db.range(key(10)..=key(20))).await;
    assert_eq!(inclusive.len(), 11);
    let mut backwards = collect_keys(db.range(key(295)..key(305)).rev()).await;
    backwards.reverse();
    assert_eq!(backwards, (295..305).map(key).collect::<Vec<_>>());
    let prefixed = collect_keys(db.prefix(&key(0)[..key(0).len() - 1])).await;
    assert_eq!(prefixed.len(), 10);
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

#[tokio::test]
async fn get_many_resolves_in_key_order_and_is_submitted_when_called() {
    let db = open_memory().await;
    for i in 0..50 {
        db.put(key(i), format!("v{i}")).await.unwrap();
    }
    db.flush().await.unwrap();
    let many = db.get_many([key(7), key(1000), key(0)]);
    drop(db.put(key(7), b"changed"));
    let found = many.await.unwrap();
    assert_eq!(found, [Some(b"v7".to_vec()), None, Some(b"v0".to_vec())]);
    let none = db.get_many(Vec::<Vec<u8>>::new()).await.unwrap();
    assert_eq!(none, Vec::<Option<Vec<u8>>>::new());
    db.close().await.unwrap();
    assert!(db.get_many([key(1)]).await.is_err());
}

#[tokio::test]
async fn snapshot_views_read_the_past_through_every_method() {
    let db = open_memory().await;
    for name in ["a1", "a2", "b1"] {
        db.put(name, "old").await.unwrap();
    }
    db.flush().await.unwrap();
    let snapshot = db.snapshot().await.unwrap();
    db.put("a1", "new").await.unwrap();
    db.delete("b1").await.unwrap();

    assert_eq!(snapshot.get("a1").await.unwrap(), Some(b"old".to_vec()));
    assert_eq!(
        snapshot.get_many(["b1", "zz"]).await.unwrap(),
        [Some(b"old".to_vec()), None]
    );
    assert_eq!(collect_keys(snapshot.iter()).await.len(), 3);
    assert_eq!(collect_keys(snapshot.prefix("a")).await.len(), 2);
    let backwards = collect_keys(snapshot.range("a2"..).rev()).await;
    assert_eq!(backwards, [b"b1".to_vec(), b"a2".to_vec()]);
    assert_eq!(collect_keys(db.iter()).await.len(), 2);
    let cursor = snapshot.cursor().await.unwrap();
    assert_eq!(cursor.seek_to_last().await.unwrap().unwrap().0, &b"b1"[..]);
}
