use leveldb_tokio::compressor::SnappyCompressor;
use leveldb_tokio::{Db, Options};

use std::env::args;
use std::io::{self, Write};
use std::iter::FromIterator;

async fn get(store: &Db, k: &str) {
    match store.get(k).await.unwrap() {
        Some(v) => match String::from_utf8(v) {
            Ok(s) => eprintln!("{k} => {s}"),
            Err(e) => eprintln!("{k} => {:?}", e.into_bytes()),
        },
        None => eprintln!("{k} => <not found>"),
    }
}

async fn put(store: &Db, k: &str, v: &str) {
    store.put(k, v).await.unwrap();
    store.flush().await.unwrap();
}

async fn delete(store: &Db, k: &str) {
    store.delete(k).await.unwrap();
    store.flush().await.unwrap();
}

async fn iter(store: &Db) {
    let mut out = io::BufWriter::new(io::stdout());
    let mut entries = store.iter();
    while let Some(entry) = entries.next().await {
        let (key, value) = entry.unwrap();
        out.write_all(&key).unwrap();
        out.write_all(b" => ").unwrap();
        out.write_all(&value).unwrap();
        out.write_all(b"\n").unwrap();
    }
}

/// Compacts [from; to]; an empty bound leaves that end of the range unbounded.
async fn compact(store: &Db, from: &str, to: &str) {
    fn bound(k: &str) -> Option<&[u8]> {
        (!k.is_empty()).then_some(k.as_bytes())
    }
    store.compact_range(bound(from), bound(to)).await.unwrap();
}

#[tokio::main]
async fn main() {
    let args = Vec::from_iter(args());

    assert!(
        args.len() >= 2,
        "Usage: {} [get|put/set|delete|iter|compact] [key|from] [val|to]",
        args[0]
    );

    let opt = Options::default()
        .create_if_missing(true)
        .compressor(SnappyCompressor);
    let store = Db::open("tooldb", opt).await.unwrap();

    match args[1].as_str() {
        "get" => {
            assert!(args.len() >= 3, "Usage: {} get key", args[0]);
            get(&store, &args[2]).await;
        }
        "put" | "set" => {
            assert!(args.len() >= 4, "Usage: {} put key val", args[0]);
            put(&store, &args[2], &args[3]).await;
        }
        "delete" => {
            assert!(args.len() >= 3, "Usage: {} delete key", args[0]);
            delete(&store, &args[2]).await;
        }
        "iter" => iter(&store).await,
        "compact" => {
            assert!(args.len() >= 4, "Usage: {} compact from to", args[0]);
            compact(&store, &args[2], &args[3]).await;
        }
        _ => unimplemented!(),
    }
    store.shutdown().await.unwrap();
}
