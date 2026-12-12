use leveldb_tokio::{Db, Entries, Options};

fn options() -> Options {
    Options::default().create_if_missing(true)
}

async fn keys(mut entries: Entries) -> Vec<String> {
    let mut found = Vec::new();
    while let Some(entry) = entries.next().await {
        found.push(String::from_utf8(entry.unwrap().0.to_vec()).unwrap());
    }
    found
}

#[tokio::test]
async fn db_snapshot_reads_the_past_through_every_method() {
    let db = Db::open_in_memory(options()).await.unwrap();
    for name in ["a1", "a2", "b1"] {
        db.put(name, "old").await.unwrap();
    }
    db.flush().await.unwrap();
    let snapshot = db.snapshot().await.unwrap();
    db.put("a1", "new").await.unwrap();
    db.put("a3", "new").await.unwrap();
    db.delete("b1").await.unwrap();

    assert_eq!(snapshot.get("a1").await.unwrap(), Some(b"old".to_vec()));
    assert_eq!(snapshot.get("a3").await.unwrap(), None);
    assert_eq!(
        snapshot.get_many(["b1", "a3", "a2"]).await.unwrap(),
        [Some(b"old".to_vec()), None, Some(b"old".to_vec())]
    );
    assert_eq!(keys(snapshot.iter()).await, ["a1", "a2", "b1"]);
    assert_eq!(keys(snapshot.prefix("a")).await, ["a1", "a2"]);
    assert_eq!(keys(snapshot.range("a2"..).rev()).await, ["b1", "a2"]);
    assert_eq!(keys(snapshot.range(.."b").rev()).await, ["a2", "a1"]);
    assert_eq!(keys(db.iter()).await, ["a1", "a2", "a3"]);
    let cursor = snapshot.cursor().await.unwrap();
    assert_eq!(cursor.seek_to_last().await.unwrap().unwrap().0, &b"b1"[..]);
}

#[tokio::test]
async fn db_snapshot_leaves_the_database_writable_and_releases_on_drop() {
    let db = Db::open_in_memory(options()).await.unwrap();
    db.put("k", "1").await.unwrap();
    let snapshot = db.snapshot().await.unwrap();
    let sequence = snapshot.sequence();
    for i in 0..200 {
        db.put("k", format!("{i}")).await.unwrap();
    }
    db.flush().await.unwrap();
    db.compact_range(None, None).await.unwrap();
    assert_eq!(snapshot.get("k").await.unwrap(), Some(b"1".to_vec()));
    assert!(db.snapshot().await.unwrap().sequence() > sequence);
    drop(snapshot);
    db.compact_range(None, None).await.unwrap();
    assert_eq!(db.get("k").await.unwrap(), Some(b"199".to_vec()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn db_snapshot_can_cross_tasks() {
    let db = Db::open_in_memory(options()).await.unwrap();
    for name in ["a1", "a2", "b1"] {
        db.put(name, "old").await.unwrap();
    }
    db.flush().await.unwrap();
    let snapshot = db.snapshot().await.unwrap();
    db.put("a1", "new").await.unwrap();
    let copy = snapshot.clone();
    drop(snapshot);
    let seen = tokio::spawn(async move { keys(copy.iter()).await })
        .await
        .unwrap();
    assert_eq!(seen, ["a1", "a2", "b1"]);
    let cursor = db.snapshot().await.unwrap().cursor().await.unwrap();
    assert_eq!(
        cursor.seek_to_first().await.unwrap().unwrap().0,
        b"a1".to_vec()
    );
}

#[tokio::test]
async fn db_snapshot_of_a_closed_database_is_an_error() {
    let db = Db::open_in_memory(options()).await.unwrap();
    let snapshot = db.snapshot().await.unwrap();
    db.close().await.unwrap();
    assert!(snapshot.get("a").await.is_err());
    assert!(db.snapshot().await.is_err());
}
