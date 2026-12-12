//! Scans a database by range and prefix, forwards and backwards, and pages through a large scan
//! with a cursor.
//!
//! `range`, `prefix` and `iter` return a stream that fetches a page of entries at a time. A
//! `Cursor` gives control over the page size and the position.
//!
//! Run with `cargo run -p scan`.

use leveldb_tokio::{Db, Options, Result, WriteBatch};

#[tokio::main]
async fn main() -> Result<()> {
    let dir = std::env::temp_dir().join("leveldb-example-scan");
    std::fs::remove_dir_all(&dir).ok();
    let db = Db::open(&dir, Options::default().create_if_missing(true)).await?;

    let mut batch = WriteBatch::new();
    for i in 0..20_000 {
        batch.put(format!("item:{i:05}").as_bytes(), format!("{i}").as_bytes());
    }
    for name in ["ada", "grace", "edsger"] {
        batch.put(format!("user:{name}").as_bytes(), name.as_bytes());
    }
    db.write(batch).await?;

    println!("range item:00010..item:00013");
    let mut entries = db.range("item:00010".."item:00013");
    while let Some(entry) = entries.next().await {
        let (key, value) = entry?;
        println!("  {} = {}", text(&key), text(&value));
    }

    println!("inclusive range item:00010..=item:00013");
    let mut entries = db.range("item:00010"..="item:00013");
    let mut count = 0;
    while let Some(entry) = entries.next().await {
        entry?;
        count += 1;
    }
    println!("  {count} entries");

    println!("prefix user:");
    let mut entries = db.prefix("user:");
    while let Some(entry) = entries.next().await {
        let (key, _) = entry?;
        println!("  {}", text(&key));
    }

    println!("last three items, reversed");
    let mut entries = db.prefix("item:").rev();
    for _ in 0..3 {
        if let Some(entry) = entries.next().await {
            let (key, _) = entry?;
            println!("  {}", text(&key));
        }
    }

    println!("paging through everything, 1000 entries per page");
    let cursor = db.cursor().await?;
    let mut total = 0;
    let mut pages = 0;
    let mut last_key = Vec::new();
    cursor.seek_to_first().await?;
    loop {
        let page = cursor.advance_page(1000, 1 << 20).await?;
        if let Some((key, _)) = page.iter().last() {
            last_key = key.to_vec();
        }
        total += page.len();
        pages += 1;
        if page.exhausted {
            break;
        }
    }
    println!(
        "  {total} entries after the first, {pages} pages, last key {}",
        text(&last_key)
    );

    println!("seek to item:19998 and read forward");
    if let Some((key, _)) = cursor.seek("item:19998").await? {
        println!("  at {}", text(&key));
    }
    let page = cursor.advance_page(10, 1 << 20).await?;
    for (key, _) in page.iter() {
        println!("  then {}", text(key));
    }

    drop(cursor);
    db.close().await?;
    std::fs::remove_dir_all(dir).ok();
    Ok(())
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}
