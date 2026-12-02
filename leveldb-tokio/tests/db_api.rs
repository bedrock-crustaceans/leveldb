use leveldb_tokio::{Db, Options, Property, ReadOptions, WriteOptions};

fn options() -> Options {
    Options::default().create_if_missing(true)
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

#[tokio::test]
async fn test_inputs_are_anything_that_borrows_as_bytes_and_options_are_accepted() {
    let db = Db::open_in_memory(options()).await.unwrap();
    db.put("text", String::from("owned")).await.unwrap();
    db.put_with(vec![1_u8, 2], [3_u8], WriteOptions::synced())
        .await
        .unwrap();
    assert_eq!(db.get("text").await.unwrap(), Some(b"owned".to_vec()));
    let waiting = ReadOptions {
        wait_for_pending_writes: true,
        ..ReadOptions::default()
    };
    assert_eq!(
        db.get_with([1_u8, 2], waiting).await.unwrap(),
        Some(vec![3])
    );
    db.delete_with("text", WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(db.get("text").await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_background_compaction_progresses_without_an_explicit_drive() {
    let db = Db::open_in_memory(options().write_buffer_size(16 << 10))
        .await
        .unwrap();
    let value = vec![7_u8; 200];
    for i in 0..20_000 {
        db.put(key(i % 5_000), &value).await.unwrap();
    }
    for i in 0..5_000 {
        assert!(db.get(key(i)).await.unwrap().is_some());
    }
    let mut deeper = 0;
    for level in 1..7 {
        deeper += db
            .property(Property::NumFilesAtLevel(level))
            .await
            .unwrap()
            .unwrap()
            .parse::<usize>()
            .unwrap();
    }
    assert!(deeper > 0, "compaction never moved a table below level 0");
    db.wait_idle().await.unwrap();
}

#[tokio::test]
async fn test_sizes_and_properties() {
    let db = Db::open_in_memory(options()).await.unwrap();
    for i in 0..1_000 {
        db.put(key(i), [1_u8; 100]).await.unwrap();
    }
    db.flush().await.unwrap();
    db.compact_range(None, None).await.unwrap();
    let sizes = db
        .approximate_sizes(&[(&key(0), &key(1_000))])
        .await
        .unwrap();
    assert!(sizes[0] > 0);
    assert!(db.property(Property::Stats).await.unwrap().is_some());
    assert_eq!(db.property_raw("leveldb.nonsense").await.unwrap(), None);
}

#[tokio::test]
async fn test_requests_fail_after_close() {
    let db = Db::open_in_memory(options()).await.unwrap();
    db.put(b"k", b"v").await.unwrap();
    db.close().await.unwrap();
    assert!(db.put(b"k", b"w").await.is_err());
    assert!(db.get(b"k").await.is_err());
    assert!(db.cursor().await.is_err());
    assert!(db.snapshot().await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_gets_on_blocks_handed_out_for_decoding_resolve() {
    let db = Db::open_in_memory(options().write_buffer_size(4096).inline_decode_limit(0))
        .await
        .unwrap();
    for i in 0..200 {
        db.put(key(i), vec![b'x'; 64]).await.unwrap();
    }
    db.flush().await.unwrap();
    for i in [0, 77, 199] {
        assert_eq!(db.get(key(i)).await.unwrap(), Some(vec![b'x'; 64]));
    }
}
