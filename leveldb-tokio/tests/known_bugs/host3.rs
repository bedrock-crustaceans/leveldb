use leveldb::Options;
use leveldb_tokio::Db;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_host3_unawaited_puts_do_not_surface_busy() {
    let db = Db::open_in_memory(Options::default()).await.unwrap();
    let pending: Vec<_> = (0..200_000u32)
        .map(|i| db.put(i.to_be_bytes(), vec![0u8; 1024]))
        .collect();
    let mut busy = 0;
    for p in pending {
        if matches!(p.await, Err(e) if e.kind() == leveldb_tokio::ErrorKind::Busy) {
            busy += 1;
        }
    }
    assert_eq!(busy, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_host3_writes_held_back_by_the_cap_keep_call_order() {
    let options = Options::default().max_queued_write_bytes(4096);
    let db = Db::open_in_memory(options).await.unwrap();
    let filler: Vec<_> = (0..64u32)
        .map(|i| db.put(i.to_be_bytes(), vec![0u8; 1024]))
        .collect();
    let first = db.put(b"k", b"first");
    for put in filler {
        put.await.unwrap();
    }
    let second = db.put(b"k", b"second");
    second.await.unwrap();
    first.await.unwrap();
    assert_eq!(db.get(b"k").await.unwrap().as_deref(), Some(&b"second"[..]));

    let pending: Vec<_> = (0..2000u32)
        .map(|i| db.put(b"n", i.to_be_bytes()))
        .collect();
    for put in pending.into_iter().rev() {
        put.await.unwrap();
    }
    assert_eq!(
        db.get(b"n").await.unwrap().as_deref(),
        Some(&1999u32.to_be_bytes()[..])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_r5_1_close_waits_for_held_writes() {
    let options = Options::default().max_queued_write_bytes(4096);
    let db = Db::open_in_memory(options).await.unwrap();
    let puts: Vec<_> = (0..64u32)
        .map(|i| db.put(i.to_be_bytes(), vec![1u8; 1024]))
        .collect();
    let closed = db.close();
    for put in puts {
        put.await.unwrap();
    }
    closed.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_r5_1_dropped_puts_still_run_before_the_drop_close() {
    let dir = std::env::temp_dir().join(format!("leveldb-r5-1-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let options = Options::default()
        .create_if_missing(true)
        .max_queued_write_bytes(4096);
    {
        let db = Db::open(&dir, options.clone()).await.unwrap();
        for i in 0..64u32 {
            drop(db.put(i.to_be_bytes(), vec![2u8; 1024]));
        }
        db.close().await.unwrap();
    }
    let db = Db::open(&dir, options).await.unwrap();
    for i in 0..64u32 {
        assert!(db.get(i.to_be_bytes()).await.unwrap().is_some(), "key {i}");
    }
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
