use leveldb_tokio::{Db, Options};
use std::time::Instant;

const KEYS: u32 = 20_000;
const ROUNDS: u32 = 30;
const FANOUT: u32 = 64;

fn key(i: u32) -> [u8; 4] {
    i.to_be_bytes()
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let dir = std::env::temp_dir().join(format!("io-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Db::open(&dir, Options::default().create_if_missing(true))
        .await
        .unwrap();
    let start = Instant::now();
    for i in 0..KEYS {
        db.put(key(i), [7u8; 100]).await.unwrap();
    }
    let fill = start.elapsed();
    db.flush().await.unwrap();
    db.wait_idle().await.unwrap();
    let mut state = 12345u64;
    let start = Instant::now();
    for _ in 0..ROUNDS {
        let batch: Vec<_> = (0..FANOUT)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                db.get(key((state >> 33) as u32 % KEYS))
            })
            .collect();
        for read in batch {
            read.await.unwrap();
        }
    }
    let reads = start.elapsed();
    println!(
        "fill: {:.1} us/put, read: {:.1} us/get",
        fill.as_secs_f64() * 1e6 / f64::from(KEYS),
        reads.as_secs_f64() * 1e6 / f64::from(ROUNDS * FANOUT)
    );
    db.shutdown().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
