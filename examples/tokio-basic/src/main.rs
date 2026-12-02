//! Opens a database on tokio, writes, reads, iterates and takes a snapshot, then closes it.

use leveldb_tokio::{Db, Options, Result, WriteBatch};

#[tokio::main]
async fn main() -> Result<()> {
    let dir = std::env::temp_dir().join("leveldb-tokio-basic");
    std::fs::remove_dir_all(&dir).ok();
    let options = Options::default().create_if_missing(true);
    let db = Db::open(&dir, options).await?;

    db.put("greeting", "hello").await?;
    let mut batch = WriteBatch::new();
    batch.put(b"user:1", b"ada");
    batch.put(b"user:2", b"grace");
    batch.put(b"user:3", b"edsger");
    db.write(batch).await?;

    let greeting = db.get("greeting").await?;
    println!("greeting = {:?}", greeting.map(String::from_utf8));

    let snapshot = db.snapshot().await?;
    db.delete("user:2").await?;

    let mut users = db.prefix("user:");
    while let Some(entry) = users.next().await {
        let (key, value) = entry?;
        println!("now      {} = {}", show(&key), show(&value));
    }

    let mut users = snapshot.prefix("user:");
    while let Some(entry) = users.next().await {
        let (key, value) = entry?;
        println!("snapshot {} = {}", show(&key), show(&value));
    }
    drop(users);
    drop(snapshot);

    let found = db.get_many(["user:1", "user:2", "user:3"]).await?;
    println!("get_many found {} of 3", found.iter().flatten().count());

    db.close().await?;
    std::fs::remove_dir_all(dir).ok();
    Ok(())
}

fn show(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}
