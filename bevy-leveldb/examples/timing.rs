#![allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]

use std::time::{Duration, Instant};

use bevy_leveldb::{Drive, LevelDb, Options, Ticket, TicketValue, WriteBatch};

const KEYS: usize = 200_000;
const VALUE: usize = 300;

fn key(i: usize) -> Vec<u8> {
    format!("{:08}:{:04}", i / 16, i % 16).into_bytes()
}

fn lap(name: &str, started: &mut Instant, ops: usize) {
    let elapsed = started.elapsed();
    println!(
        "{name:<14} {:>8.1} ms  {:>8.2} us/op",
        elapsed.as_secs_f64() * 1e3,
        elapsed.as_secs_f64() * 1e6 / ops as f64
    );
    *started = Instant::now();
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

fn main() {
    let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
    let value = vec![7u8; VALUE];
    let mut t = Instant::now();

    for chunk in 0..KEYS / 100 {
        let mut batch = WriteBatch::new();
        for i in chunk * 100..(chunk + 1) * 100 {
            batch.put(&key(i), &value);
        }
        let ticket = db.write(batch);
        finish(&mut db, &ticket);
    }
    lap("write batch", &mut t, KEYS);

    let ticket = db.flush();
    finish(&mut db, &ticket);
    let ticket = db.wait_idle();
    finish(&mut db, &ticket);
    lap("flush+idle", &mut t, 1);

    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut hits = 0;
    for _ in 0..KEYS {
        let i = (next() % KEYS as u64) as usize;
        let ticket = db.get(key(i));
        hits += usize::from(finish(&mut db, &ticket).is_some());
    }
    assert_eq!(hits, KEYS);
    lap("get random", &mut t, KEYS);

    let ticket = db.cursor();
    let iter = finish(&mut db, &ticket);
    let mut seen = 0;
    let ticket = db.iter_seek_to_first(&iter);
    let mut entry = finish(&mut db, &ticket);
    while entry.is_some() {
        seen += 1;
        let ticket = db.iter_advance(&iter);
        entry = finish(&mut db, &ticket);
    }
    assert_eq!(seen, KEYS);
    let ticket = db.close_iter(iter);
    finish(&mut db, &ticket);
    lap("scan", &mut t, KEYS);

    for _ in 0..KEYS / 16 {
        let i = (next() % (KEYS / 16) as u64) as usize * 16;
        let ticket = db.cursor();
        let iter = finish(&mut db, &ticket);
        let ticket = db.iter_seek(&iter, &key(i));
        let mut entry = finish(&mut db, &ticket);
        for _ in 0..16 {
            if entry.is_none() {
                break;
            }
            let ticket = db.iter_advance(&iter);
            entry = finish(&mut db, &ticket);
        }
        let ticket = db.close_iter(iter);
        finish(&mut db, &ticket);
    }
    lap("prefix scans", &mut t, KEYS / 16);

    for i in 0..KEYS {
        let ticket = db.put(key(i), &value);
        finish(&mut db, &ticket);
    }
    lap("put single", &mut t, KEYS);

    let ticket = db.compact_range(None, None);
    finish(&mut db, &ticket);
    lap("compact", &mut t, 1);
}
