#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]

use bevy_leveldb::Property;
use std::time::{Duration, Instant};

use bevy_leveldb::{DbIterId, Drive, LevelDb, Options, Ticket, TicketValue, WriteBatch};

const KEYS: usize = 100_000;
const VALUE: usize = 100;
const CLUSTERS: usize = 200;
const CLUSTER_KEYS: usize = KEYS / 50 / CLUSTERS;
const BURSTS: usize = 40;
const HOT_READS_PER_BURST: usize = 2000;
const SCAN_ENTRIES_PER_BURST: usize = 30000;
const COMPACT_EVERY: usize = 10;
const OVERWRITES_PER_COMPACT: usize = 5000;

fn key(i: usize) -> Vec<u8> {
    format!("{i:010}").into_bytes()
}

fn finish<T: TicketValue>(db: &mut LevelDb, ticket: &Ticket<T>) -> T {
    loop {
        if let Some(result) = db.take(ticket) {
            return result.unwrap();
        }
        match db.drive(Instant::now() + Duration::from_millis(2)) {
            Drive::Idle => assert!(db.is_done(ticket)),
            Drive::At(due) => std::thread::sleep(due.saturating_duration_since(Instant::now())),
            Drive::Busy => {}
        }
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn counter(text: &str, name: &str) -> u64 {
    let mut words = text.split_whitespace();
    while let Some(word) = words.next() {
        if word == name {
            return words.next().unwrap().parse().unwrap();
        }
    }
    panic!("no {name} in {text}");
}

fn lookups(db: &mut LevelDb) -> (u64, u64) {
    let ticket = db.property(Property::BlockCache);
    let text = finish(db, &ticket).unwrap();
    (counter(&text, "hits"), counter(&text, "misses"))
}

fn scan_step(db: &mut LevelDb, iter: &DbIterId, valid: &mut bool, entries: usize) {
    for _ in 0..entries {
        let ticket = if *valid {
            db.iter_advance(iter)
        } else {
            db.iter_seek_to_first(iter)
        };
        *valid = finish(db, &ticket).is_some();
    }
}

fn main() {
    let capacity = KEYS * (VALUE + 20) / 10;
    let options = Options::default()
        .create_if_missing(true)
        .block_cache_capacity(capacity);
    let mut db = LevelDb::open_in_memory(options).unwrap();
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);

    let mut value = vec![0u8; VALUE];
    for chunk in 0..KEYS / 100 {
        let mut batch = WriteBatch::new();
        for i in chunk * 100..(chunk + 1) * 100 {
            for byte in &mut value {
                *byte = rng.next() as u8;
            }
            batch.put(&key(i), &value);
        }
        let ticket = db.write(batch);
        finish(&mut db, &ticket);
    }
    let ticket = db.flush();
    finish(&mut db, &ticket);
    let ticket = db.wait_idle();
    finish(&mut db, &ticket);

    let stride = KEYS / CLUSTERS;
    let hot: Vec<usize> = (0..CLUSTERS)
        .flat_map(|c| (0..CLUSTER_KEYS).map(move |k| c * stride + k))
        .collect();

    let ticket = db.cursor();
    let iter = finish(&mut db, &ticket);
    let mut valid = false;

    let (mut hot_hits, mut hot_misses) = (0, 0);
    let mut hot_time = Duration::ZERO;
    let started = Instant::now();
    for burst in 0..BURSTS {
        let (h0, m0) = lookups(&mut db);
        let t = Instant::now();
        for _ in 0..HOT_READS_PER_BURST {
            let skew = rng.unit().powi(2);
            let i = hot[(skew * hot.len() as f64) as usize];
            let ticket = db.get(key(i));
            assert!(finish(&mut db, &ticket).is_some());
        }
        hot_time += t.elapsed();
        let (h1, m1) = lookups(&mut db);
        hot_hits += h1 - h0;
        hot_misses += m1 - m0;

        scan_step(&mut db, &iter, &mut valid, SCAN_ENTRIES_PER_BURST);

        if (burst + 1) % COMPACT_EVERY == 0 {
            for _ in 0..OVERWRITES_PER_COMPACT {
                let ticket = db.put(key(rng.below(KEYS)), &value);
                finish(&mut db, &ticket);
            }
            let ticket = db.compact_range(None, None);
            finish(&mut db, &ticket);
        }
    }
    let total = started.elapsed();

    let ticket = db.close_iter(iter);
    finish(&mut db, &ticket);

    let ticket = db.property(Property::BlockCache);
    let overall = finish(&mut db, &ticket).unwrap();
    println!("cache capacity {capacity} bytes, {KEYS} keys");
    println!(
        "hot reads: {} lookups, hit rate {:.1}%, {:.2} us/read",
        hot_hits + hot_misses,
        hot_hits as f64 * 100.0 / (hot_hits + hot_misses) as f64,
        hot_time.as_secs_f64() * 1e6 / (BURSTS * HOT_READS_PER_BURST) as f64
    );
    println!("total {:.1} ms", total.as_secs_f64() * 1e3);
    println!("overall: {overall}");
}
