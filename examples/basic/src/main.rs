//! Opens a database, writes, reads and deletes a key, then closes it.
//!
//! Run with `cargo run -p basic`. The database lives in a temporary directory that is removed at
//! the end.

use leveldb_tokio::{Db, Options, Result};

#[tokio::main]
async fn main() -> Result<()> {
    let dir = std::env::temp_dir().join("leveldb-example-basic");
    std::fs::remove_dir_all(&dir).ok();

    let db = Db::open(&dir, Options::default().create_if_missing(true)).await?;

    db.put("greeting", "hello").await?;
    let value = db.get("greeting").await?;
    println!(
        "greeting = {:?}",
        value.as_deref().map(String::from_utf8_lossy)
    );

    db.put("greeting", "hello again").await?;
    let value = db.get("greeting").await?;
    println!(
        "greeting = {:?}",
        value.as_deref().map(String::from_utf8_lossy)
    );

    db.delete("greeting").await?;
    println!("after delete = {:?}", db.get("greeting").await?);

    db.close().await?;

    let db = Db::open(&dir, Options::default()).await?;
    println!("reopened, missing key = {:?}", db.get("greeting").await?);
    db.close().await?;

    std::fs::remove_dir_all(dir).ok();
    Ok(())
}
