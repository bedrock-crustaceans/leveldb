//! Loads many keys, reports the throughput, compacts, and shows the resulting level and file
//! layout.
//!
//! With no arguments it generates random 16 byte keys with 100 byte values. Given a text file it
//! stores the number of times each word occurs.
//!
//! ```text
//! cargo run -p bulk-load --release -- [--keys N] [--file TEXT]
//! ```

use leveldb_tokio::{Db, Options, Property, Result, WriteBatch};
use std::collections::HashMap;
use std::time::Instant;

const BATCH_ENTRIES: usize = 5_000;

type Entry = (Vec<u8>, Vec<u8>);

#[tokio::main]
async fn main() -> Result<()> {
    let (keys, file) = parse_args();
    let dir = std::env::temp_dir().join("leveldb-example-bulk-load");
    std::fs::remove_dir_all(&dir).ok();
    let db = Db::open(&dir, Options::default().create_if_missing(true)).await?;

    let entries = match file {
        Some(path) => word_counts(&path),
        None => generated(keys),
    };

    let started = Instant::now();
    let mut batch = WriteBatch::new();
    let (mut count, mut bytes) = (0_u64, 0_u64);
    for (key, value) in entries {
        bytes += (key.len() + value.len()) as u64;
        batch.put(&key, &value);
        count += 1;
        if count % BATCH_ENTRIES as u64 == 0 {
            db.write(std::mem::take(&mut batch)).await?;
        }
    }
    db.write(batch).await?;
    let loaded = started.elapsed();
    println!(
        "loaded {count} entries ({}) in {loaded:.2?}: {:.0} entries/s, {:.1} MiB/s",
        mib(bytes),
        approx(count) / loaded.as_secs_f64(),
        approx(bytes) / (1024.0 * 1024.0) / loaded.as_secs_f64(),
    );
    println!("layout before compaction");
    layout(&db).await?;

    let started = Instant::now();
    db.flush().await?;
    db.compact_range(None, None).await?;
    db.wait_idle().await?;
    println!("flushed and compacted in {:.2?}", started.elapsed());
    println!("layout after compaction");
    layout(&db).await?;

    let size = db
        .approximate_sizes(&[(b"".as_slice(), b"\xff\xff\xff\xff".as_slice())])
        .await?;
    println!(
        "approximate size on disk: {}",
        mib(size.first().copied().unwrap_or(0))
    );

    db.close().await?;
    std::fs::remove_dir_all(dir).ok();
    Ok(())
}

fn parse_args() -> (u64, Option<String>) {
    let mut keys = 1_000_000;
    let mut file = None;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match (flag.as_str(), args.next()) {
            ("--keys", Some(value)) => keys = value.parse().unwrap_or(keys),
            ("--file", Some(value)) => file = Some(value),
            _ => {
                eprintln!("usage: bulk-load [--keys N] [--file TEXT]");
                std::process::exit(2);
            }
        }
    }
    (keys, file)
}

fn generated(keys: u64) -> Box<dyn Iterator<Item = Entry>> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    Box::new((0..keys).map(move |_| {
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut key = next().to_be_bytes().to_vec();
        key.extend_from_slice(&next().to_be_bytes());
        let value = (0..13)
            .flat_map(|_| next().to_le_bytes())
            .take(100)
            .collect();
        (key, value)
    }))
}

fn word_counts(path: &str) -> Box<dyn Iterator<Item = Entry>> {
    let text = std::fs::read_to_string(path).unwrap_or_else(|error| {
        eprintln!("cannot read {path}: {error}");
        std::process::exit(1);
    });
    let mut counts: HashMap<String, u64> = HashMap::new();
    for word in text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
    {
        *counts.entry(word.to_lowercase()).or_default() += 1;
    }
    Box::new(
        counts
            .into_iter()
            .map(|(word, count)| (word.into_bytes(), count.to_le_bytes().to_vec())),
    )
}

async fn layout(db: &Db) -> Result<()> {
    for level in 0..7 {
        let files = db.property(Property::NumFilesAtLevel(level)).await?;
        if let Some(files) = files.filter(|files| files != "0") {
            println!("  level {level}: {files} files");
        }
    }
    let stats = db.property(Property::Stats).await?.unwrap_or_default();
    println!("{}", stats.trim_end());
    Ok(())
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", approx(bytes) / (1024.0 * 1024.0))
}

#[allow(clippy::cast_precision_loss)]
fn approx(n: u64) -> f64 {
    n as f64
}
