use leveldb_tokio::{Db, Entries, Options, ReadOptions};

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(16 * 1024)
}

fn key(i: usize) -> String {
    format!("key{i:05}")
}

async fn raw(mut entries: Entries) -> Vec<Vec<u8>> {
    let mut found = Vec::new();
    while let Some(entry) = entries.next().await {
        found.push(entry.unwrap().0);
    }
    found
}

async fn keys(entries: Entries) -> Vec<String> {
    raw(entries)
        .await
        .into_iter()
        .map(|k| String::from_utf8(k).unwrap())
        .collect()
}

fn expected(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(key).collect()
}

async fn shared() -> Db {
    let db = Db::open_in_memory(options()).await.unwrap();
    for i in 0..600 {
        db.put(key(i), "v".repeat(40)).await.unwrap();
    }
    db.flush().await.unwrap();
    for i in 600..800 {
        db.put(key(i), "v".repeat(40)).await.unwrap();
    }
    db
}

#[tokio::test]
async fn db_iterates_every_entry_and_in_reverse() {
    let db = shared().await;
    assert_eq!(keys(db.iter()).await, expected(0..800));
    let mut backwards = expected(0..800);
    backwards.reverse();
    assert_eq!(keys(db.iter().rev()).await, backwards);
}

#[tokio::test]
async fn db_range_honours_inclusive_exclusive_and_open_bounds() {
    let db = shared().await;
    assert_eq!(keys(db.range(key(10)..key(20))).await, expected(10..20));
    assert_eq!(keys(db.range(key(10)..=key(20))).await, expected(10..21));
    assert_eq!(keys(db.range(key(790)..)).await, expected(790..800));
    assert_eq!(keys(db.range(..key(3))).await, expected(0..3));
    let mut crossing = expected(595..605);
    crossing.reverse();
    assert_eq!(keys(db.range(key(595)..key(605)).rev()).await, crossing);
    assert_eq!(keys(db.range(key(20)..key(10))).await, Vec::<String>::new());
}

#[tokio::test]
async fn db_prefix_yields_only_matching_keys() {
    let db = Db::open_in_memory(options()).await.unwrap();
    let names: [&[u8]; 6] = [b"a", b"a ", b"a1", &[b'a', 0xff], &[b'a', 0xff, 0xff], b"b"];
    for name in names {
        db.put(name, "v").await.unwrap();
    }
    assert_eq!(raw(db.prefix("a")).await.len(), 5);
    assert_eq!(raw(db.prefix("b")).await, [b"b".to_vec()]);
    assert_eq!(raw(db.prefix("c")).await, Vec::<Vec<u8>>::new());
    assert_eq!(raw(db.prefix([b'a', 0xff])).await.len(), 2);
    assert_eq!(
        raw(db.prefix([b'a', 0xff]).rev()).await[0],
        [b'a', 0xff, 0xff]
    );
}

#[tokio::test]
async fn db_can_be_written_to_while_iterating() {
    let db = shared().await;
    let mut entries = db.range(key(0)..key(100));
    let mut seen = 0;
    while let Some(entry) = entries.next().await {
        let (found, _) = entry.unwrap();
        db.put(&found, "rewritten").await.unwrap();
        db.put(format!("{}x", String::from_utf8_lossy(&found)), "extra")
            .await
            .unwrap();
        seen += 1;
    }
    assert_eq!(seen, 100);
    assert_eq!(
        db.get(key(7)).await.unwrap().as_deref(),
        Some(&b"rewritten"[..])
    );
    assert_eq!(keys(db.range(key(0)..key(100))).await.len(), 200);
}

#[tokio::test]
async fn db_read_options_are_accepted_by_iterators() {
    let db = shared().await;
    let options = ReadOptions {
        wait_for_pending_writes: true,
        ..ReadOptions::default()
    };
    assert_eq!(
        keys(db.range(key(0)..key(5)).read_options(options)).await,
        expected(0..5)
    );
}

#[tokio::test]
async fn db_iterates_ranges_prefixes_and_reverse() {
    let db = shared().await;
    assert_eq!(keys(db.iter()).await, expected(0..800));
    assert_eq!(keys(db.range(key(10)..=key(20))).await, expected(10..21));
    assert_eq!(keys(db.prefix("key0079")).await, expected(790..800));
    let mut backwards = expected(100..700);
    backwards.reverse();
    assert_eq!(keys(db.range(key(100)..key(700)).rev()).await, backwards);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn db_entries_move_to_another_task_and_release_their_iterator() {
    let db = shared().await;
    let entries = db.range(key(0)..key(300));
    let counted = tokio::spawn(async move { raw(entries).await.len() })
        .await
        .unwrap();
    assert_eq!(counted, 300);
    let mut partial = db.iter();
    assert!(partial.next().await.is_some());
    drop(partial);
    db.put("after", "v").await.unwrap();
    assert_eq!(db.get("after").await.unwrap().as_deref(), Some(&b"v"[..]));
}
