#![allow(dead_code)]

use leveldb_tokio::{Cursor, Entries, Options};

pub type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

pub fn create() -> Options {
    Options::default().create_if_missing(true)
}

pub fn options(write_buffer_size: usize) -> Options {
    create().write_buffer_size(write_buffer_size)
}

pub fn key(i: usize) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

pub fn value(i: usize) -> Vec<u8> {
    format!("value-{i:06}-{}", "v".repeat(80)).into_bytes()
}

pub async fn collect_pairs(mut entries: Entries) -> Pairs {
    let mut found = Pairs::new();
    while let Some(entry) = entries.next().await {
        let (k, v) = entry.unwrap();
        found.push((k.to_vec(), v.to_vec()));
    }
    found
}

pub async fn collect_keys(entries: Entries) -> Vec<Vec<u8>> {
    collect_pairs(entries)
        .await
        .into_iter()
        .map(|(k, _)| k)
        .collect()
}

pub async fn collect_names(entries: Entries) -> Vec<String> {
    let keys = collect_keys(entries).await;
    keys.into_iter()
        .map(|k| String::from_utf8(k).unwrap())
        .collect()
}

pub async fn scan_up(cursor: &Cursor) -> Pairs {
    let mut found = Pairs::new();
    let mut at = cursor.seek_to_first().await.unwrap();
    while let Some((k, v)) = at {
        found.push((k.to_vec(), v.to_vec()));
        at = cursor.advance().await.unwrap();
    }
    found
}

pub async fn scan_down(cursor: &Cursor) -> Pairs {
    let mut found = Pairs::new();
    let mut at = cursor.seek_to_last().await.unwrap();
    while let Some((k, v)) = at {
        found.push((k.to_vec(), v.to_vec()));
        at = cursor.prev().await.unwrap();
    }
    found.reverse();
    found
}

pub async fn scan_db(db: &leveldb_tokio::Db) -> Pairs {
    scan_up(&db.cursor().await.unwrap()).await
}

pub async fn until_unlocked<T, F, Fut>(mut attempt: F) -> leveldb_tokio::Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = leveldb_tokio::Result<T>>,
{
    loop {
        match attempt().await {
            Err(e) if e.kind() == leveldb_tokio::ErrorKind::Locked => {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            done => return done,
        }
    }
}
