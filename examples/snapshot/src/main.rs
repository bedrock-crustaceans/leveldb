//! Shows that a snapshot keeps returning the data as of the moment it was taken while other tasks
//! keep writing.
//!
//! A writer task keeps incrementing a counter and adding keys. A snapshot taken earlier reads the
//! same values every time, and a plain read sees the latest ones.
//!
//! Run with `cargo run -p snapshot`.

use leveldb_tokio::{Db, Options, Result};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    let dir = std::env::temp_dir().join("leveldb-example-snapshot");
    std::fs::remove_dir_all(&dir).ok();
    let db = Db::open(&dir, Options::default().create_if_missing(true)).await?;

    for i in 0..100 {
        db.put(format!("row:{i:03}"), "v0").await?;
    }
    db.put("counter", "0").await?;

    let snapshot = db.snapshot().await?;
    println!("snapshot taken at sequence {}", snapshot.sequence());

    let writer = {
        let db = db.clone();
        tokio::spawn(async move {
            for n in 1..=500 {
                db.put("counter", n.to_string()).await?;
                db.put(format!("row:{:03}", n % 100), format!("v{n}"))
                    .await?;
                db.put(format!("late:{n:03}"), "new").await?;
            }
            Ok::<_, leveldb_tokio::Error>(())
        })
    };

    for round in 0..5 {
        let frozen = snapshot.get("counter").await?;
        let latest = db.get("counter").await?;
        println!(
            "round {round}: snapshot counter = {}, latest counter = {}",
            show(frozen),
            show(latest)
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    writer.await.expect("writer task panicked")?;

    let mut frozen_rows = 0;
    let mut frozen_changed = 0;
    let mut entries = snapshot.prefix("row:");
    while let Some(entry) = entries.next().await {
        let (_, value) = entry?;
        frozen_rows += 1;
        frozen_changed += usize::from(&value[..] != b"v0");
    }
    println!("snapshot: {frozen_rows} rows, {frozen_changed} changed");

    let mut latest_changed = 0;
    let mut entries = db.prefix("row:");
    while let Some(entry) = entries.next().await {
        let (_, value) = entry?;
        latest_changed += usize::from(&value[..] != b"v0");
    }
    println!("latest: {latest_changed} rows changed");

    let mut late_in_snapshot = 0;
    let mut entries = snapshot.prefix("late:");
    while entries.next().await.is_some() {
        late_in_snapshot += 1;
    }
    let mut late_in_db = 0;
    let mut entries = db.prefix("late:");
    while entries.next().await.is_some() {
        late_in_db += 1;
    }
    println!("late keys: snapshot sees {late_in_snapshot}, latest sees {late_in_db}");

    drop(snapshot);
    db.close().await?;
    std::fs::remove_dir_all(dir).ok();
    Ok(())
}

fn show(value: Option<Vec<u8>>) -> String {
    value.map_or_else(
        || "none".to_owned(),
        |v| String::from_utf8_lossy(&v).into_owned(),
    )
}
