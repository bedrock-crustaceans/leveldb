#![allow(clippy::disallowed_methods)]

use leveldb_tokio::{Db, Options, WriteBatch};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const KEYS: u64 = 3_000_000;
const VALUE: usize = 200;
const READERS: usize = 16;
const RUN: Duration = Duration::from_secs(5);

fn key(i: u64) -> [u8; 16] {
    let mut key = [0; 16];
    key[8..].copy_from_slice(&i.to_be_bytes());
    key
}

fn options() -> Options {
    Options::default().create_if_missing(true).no_compression()
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn evict(dir: &Path) -> bool {
    use std::os::fd::AsRawFd;
    for entry in std::fs::read_dir(dir).unwrap() {
        let file = std::fs::File::open(entry.unwrap().path()).unwrap();
        unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }
    true
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn evict(_dir: &Path) -> bool {
    false
}

fn percentile(samples: &mut [Duration], percent: usize) -> Duration {
    samples.sort();
    samples
        .get(samples.len().saturating_sub(1) * percent / 100)
        .copied()
        .unwrap_or_default()
}

async fn fill(dir: &Path) {
    let db = Db::open(dir, options()).await.unwrap();
    let value = [b'v'; VALUE];
    for start in (0..KEYS).step_by(1000) {
        let mut batch = WriteBatch::new();
        for i in start..start + 1000 {
            batch.put(&key(i), &value);
        }
        db.write(batch).await.unwrap();
    }
    db.compact_range(None, None).await.unwrap();
    db.shutdown().await.unwrap();
}

async fn measure(dir: &Path, inline_reads: bool, cold: bool) {
    let evicted = cold && evict(dir);
    let db = Db::open(dir, options().inline_reads(inline_reads))
        .await
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..READERS)
        .map(|reader| {
            let db = db.clone();
            let stop = stop.clone();
            tokio::spawn(async move {
                let mut state = 0x9E37_79B9_7F4A_7C15_u64 ^ reader as u64;
                let mut latencies = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let started = Instant::now();
                    db.get(key(state % KEYS)).await.unwrap();
                    latencies.push(started.elapsed());
                }
                latencies
            })
        })
        .collect();
    let writer = {
        let db = db.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            let mut latencies = Vec::new();
            let mut i = KEYS;
            while !stop.load(Ordering::Relaxed) {
                let started = Instant::now();
                db.put(key(i), [b'w'; VALUE]).await.unwrap();
                latencies.push(started.elapsed());
                i += 1;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            latencies
        })
    };
    tokio::time::sleep(RUN).await;
    stop.store(true, Ordering::Relaxed);
    let mut reads = Vec::new();
    for reader in readers {
        reads.extend(reader.await.unwrap());
    }
    let mut puts = writer.await.unwrap();
    println!(
        "inline_reads={inline_reads:<5} cache={:<4}: {:>8.0} reads/s, read p50 {:>9.1?} p99 {:>9.1?}, put p50 {:>9.1?} p99 {:>9.1?}",
        if evicted { "cold" } else { "warm" },
        u32::try_from(reads.len()).map_or(f64::MAX, f64::from) / RUN.as_secs_f64(),
        percentile(&mut reads, 50),
        percentile(&mut reads, 99),
        percentile(&mut puts, 50),
        percentile(&mut puts, 99),
    );
    db.shutdown().await.unwrap();
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let dir = std::env::args()
        .nth(1)
        .map_or_else(|| std::env::temp_dir().join("cold-reads"), Into::into);
    let _ = std::fs::remove_dir_all(&dir);
    fill(&dir).await;
    for cold in [true, false] {
        for inline_reads in [false, true, false, true] {
            measure(&dir, inline_reads, cold).await;
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
