//! Runs concurrent writers and readers against one database and verifies every read.
//!
//! Each writer owns a set of keys and stores a version number inside every value, together with
//! a checksum of the key and version. Versions only grow, so a reader must never see a version go
//! backwards for a key it already saw, and every value it reads must carry a valid checksum. Scan
//! readers also check that keys arrive in order. Any violation stops the run with an error.
//!
//! ```text
//! cargo run -p stress --release -- [SECONDS]
//! ```

use leveldb_tokio::{Db, Options, Result};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const WRITERS: u64 = 4;
const READERS: u64 = 4;
const KEYS_PER_WRITER: u64 = 2_000;

#[derive(Default)]
struct Totals {
    writes: AtomicU64,
    point_reads: AtomicU64,
    scanned: AtomicU64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let seconds = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(5);
    let dir = std::env::temp_dir().join("leveldb-example-stress");
    std::fs::remove_dir_all(&dir).ok();
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(256 * 1024);
    let db = Db::open(&dir, options).await?;

    let stop = Arc::new(AtomicBool::new(false));
    let totals = Arc::new(Totals::default());
    let mut tasks = Vec::new();
    for writer in 0..WRITERS {
        tasks.push(tokio::spawn(write_loop(
            db.clone(),
            writer,
            stop.clone(),
            totals.clone(),
        )));
    }
    for reader in 0..READERS {
        tasks.push(tokio::spawn(read_loop(
            db.clone(),
            reader,
            stop.clone(),
            totals.clone(),
        )));
    }

    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(seconds) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        println!(
            "{:>3}s: {} writes, {} point reads, {} scanned entries",
            started.elapsed().as_secs(),
            totals.writes.load(Ordering::Relaxed),
            totals.point_reads.load(Ordering::Relaxed),
            totals.scanned.load(Ordering::Relaxed),
        );
        if tasks.iter().any(|task| task.is_finished()) {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);

    let mut failure = None;
    for task in tasks {
        match task.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failure = Some(error),
            Err(error) => panic!("task panicked: {error}"),
        }
    }

    db.close().await?;
    std::fs::remove_dir_all(dir).ok();
    match failure {
        Some(error) => Err(error),
        None => {
            println!("ok: all reads verified");
            Ok(())
        }
    }
}

fn key(writer: u64, index: u64) -> Vec<u8> {
    format!("w{writer}:{index:06}").into_bytes()
}

fn checksum(key: &[u8], version: u64) -> u64 {
    key.iter()
        .fold(version ^ 0xcbf2_9ce4_8422_2325, |hash, &byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
}

fn encode(key: &[u8], version: u64) -> Vec<u8> {
    let mut value = version.to_le_bytes().to_vec();
    value.extend_from_slice(&checksum(key, version).to_le_bytes());
    value.resize(16 + (version % 200) as usize, b'x');
    value
}

fn decode(key: &[u8], value: &[u8]) -> Result<u64> {
    let corrupt = || {
        leveldb_tokio::Error::new(
            leveldb_tokio::ErrorKind::Corruption,
            &format!("bad value for {}", String::from_utf8_lossy(key)),
        )
    };
    let version = value
        .get(..8)
        .and_then(|b| b.try_into().ok())
        .map(u64::from_le_bytes);
    let sum = value
        .get(8..16)
        .and_then(|b| b.try_into().ok())
        .map(u64::from_le_bytes);
    match (version, sum) {
        (Some(version), Some(sum)) if sum == checksum(key, version) => Ok(version),
        _ => Err(corrupt()),
    }
}

fn violation(message: String) -> leveldb_tokio::Error {
    leveldb_tokio::Error::new(leveldb_tokio::ErrorKind::Corruption, &message)
}

async fn write_loop(db: Db, writer: u64, stop: Arc<AtomicBool>, totals: Arc<Totals>) -> Result<()> {
    let mut version = 0;
    while !stop.load(Ordering::Relaxed) {
        version += 1;
        for index in 0..KEYS_PER_WRITER {
            let key = key(writer, index);
            if (index + version) % 11 == 0 {
                db.delete(&key).await?;
            } else {
                db.put(&key, encode(&key, version)).await?;
            }
            totals.writes.fetch_add(1, Ordering::Relaxed);
            if stop.load(Ordering::Relaxed) {
                break;
            }
        }
    }
    Ok(())
}

async fn read_loop(db: Db, reader: u64, stop: Arc<AtomicBool>, totals: Arc<Totals>) -> Result<()> {
    let mut seen: HashMap<Vec<u8>, u64> = HashMap::new();
    let mut state = reader + 1;
    while !stop.load(Ordering::Relaxed) {
        for _ in 0..200 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let key = key((state >> 33) % WRITERS, (state >> 20) % KEYS_PER_WRITER);
            if let Some(value) = db.get(&key).await? {
                let version = decode(&key, &value)?;
                let latest = seen.entry(key.clone()).or_insert(version);
                if version < *latest {
                    return Err(violation(format!(
                        "{} went back from version {latest} to {version}",
                        String::from_utf8_lossy(&key)
                    )));
                }
                *latest = version;
            }
            totals.point_reads.fetch_add(1, Ordering::Relaxed);
        }

        let snapshot = db.snapshot().await?;
        let mut entries = snapshot.prefix(format!("w{}:", reader % WRITERS));
        let mut previous: Option<Vec<u8>> = None;
        while let Some(entry) = entries.next().await {
            let (key, value) = entry?;
            decode(&key, &value)?;
            if previous.as_deref().is_some_and(|p| p >= &key[..]) {
                return Err(violation("scan returned keys out of order".to_owned()));
            }
            previous = Some(key.to_vec());
            totals.scanned.fetch_add(1, Ordering::Relaxed);
        }
    }
    Ok(())
}
