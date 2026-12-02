use leveldb_tokio::{Db, Options, ReadOptions};

fn options() -> Options {
    Options::default().create_if_missing(true)
}

fn value(i: usize) -> Vec<u8> {
    format!("value{i}").into_bytes()
}

#[tokio::test]
async fn db_returns_values_in_key_order_with_misses_as_none() {
    let db = Db::open_in_memory(options()).await.unwrap();
    for i in 0..10 {
        db.put(format!("k{i}"), value(i)).await.unwrap();
    }
    db.flush().await.unwrap();
    db.put("k3", "newer").await.unwrap();
    db.delete("k4").await.unwrap();
    let found = db
        .get_many(["k9", "k3", "missing", "k4", "k0"])
        .await
        .unwrap();
    assert_eq!(
        found,
        [
            Some(value(9)),
            Some(b"newer".to_vec()),
            None,
            None,
            Some(value(0))
        ]
    );
    assert_eq!(
        db.get_many(Vec::<&[u8]>::new()).await.unwrap(),
        Vec::<Option<Vec<u8>>>::new()
    );
}

#[tokio::test]
async fn db_pipelines_the_lookups_and_keeps_their_order() {
    let db = Db::open_in_memory(options()).await.unwrap();
    for i in 0..300 {
        db.put(format!("k{i:03}"), value(i)).await.unwrap();
    }
    db.flush().await.unwrap();
    let keys: Vec<String> = (0..300).rev().map(|i| format!("k{i:03}")).collect();
    let found = db.get_many(&keys).await.unwrap();
    let expected: Vec<_> = (0..300).rev().map(|i| Some(value(i))).collect();
    assert_eq!(found, expected);
    let none = db.get_many(Vec::<&[u8]>::new()).await.unwrap();
    assert_eq!(none, Vec::<Option<Vec<u8>>>::new());
}

#[tokio::test]
async fn db_get_many_with_options_sees_pending_writes_and_can_be_awaited() {
    let db = Db::open_in_memory(options()).await.unwrap();
    let write = db.put("a", "1");
    let options = ReadOptions {
        wait_for_pending_writes: true,
        ..ReadOptions::default()
    };
    let found = db.get_many_with(["a", "b"], options).await.unwrap();
    assert_eq!(found, [Some(b"1".to_vec()), None]);
    write.await.unwrap();
}
