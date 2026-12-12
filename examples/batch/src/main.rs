//! Applies writes atomically with a `WriteBatch`, and compares synced and unsynced writes.
//!
//! A batch is logged as one record, so after a crash either all of it is visible or none of it.
//! By default a write reaches the operating system but is not synced to disk, so it survives a
//! process crash but not a power loss. `WriteOptions::synced()` waits for the disk.
//!
//! Run with `cargo run -p batch --release`.

use leveldb_tokio::{Db, Options, Result, WriteBatch, WriteOptions};
use std::time::Instant;

#[tokio::main]
async fn main() -> Result<()> {
    let dir = std::env::temp_dir().join("leveldb-example-batch");
    std::fs::remove_dir_all(&dir).ok();
    let db = Db::open(&dir, Options::default().create_if_missing(true)).await?;

    db.put("account:alice", "100").await?;
    db.put("account:bob", "50").await?;

    let mut transfer = WriteBatch::new();
    transfer.put(b"account:alice", b"70");
    transfer.put(b"account:bob", b"80");
    transfer.put(b"transfer:1", b"alice->bob:30");
    db.write(transfer).await?;
    for key in ["account:alice", "account:bob", "transfer:1"] {
        let value = db.get(key).await?.unwrap_or_default();
        println!("{key} = {}", String::from_utf8_lossy(&value));
    }

    let mut cleanup = WriteBatch::new();
    cleanup.delete(b"transfer:1");
    cleanup.put(b"account:alice", b"70");
    db.write(cleanup).await?;
    println!(
        "transfer:1 after cleanup = {:?}",
        db.get("transfer:1").await?
    );

    let writes = 200;
    let started = Instant::now();
    for i in 0..writes {
        db.put(format!("async:{i}"), "value").await?;
    }
    report("one async write at a time", writes, started);

    let started = Instant::now();
    for i in 0..writes {
        db.put_with(format!("sync:{i}"), "value", WriteOptions::synced())
            .await?;
    }
    report("one synced write at a time", writes, started);

    let started = Instant::now();
    let mut batch = WriteBatch::new();
    for i in 0..writes {
        batch.put(format!("batched:{i}").as_bytes(), b"value");
    }
    db.write_with(batch, WriteOptions::synced()).await?;
    report("one synced batch", writes, started);

    db.close().await?;
    std::fs::remove_dir_all(dir).ok();
    Ok(())
}

fn report(label: &str, writes: usize, started: Instant) {
    println!("{label}: {writes} writes in {:?}", started.elapsed());
}
