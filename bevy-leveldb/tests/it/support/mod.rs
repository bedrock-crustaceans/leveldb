use bevy_leveldb::{DbIterId, Drive, LevelDb, Options, Result, Ticket, TicketValue};
use std::time::{Duration, Instant};

pub fn small_options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(4096)
}

pub fn pump(db: &mut LevelDb) -> Drive {
    db.drive(Instant::now() + Duration::from_millis(5))
}

pub fn wait<T: TicketValue>(db: &mut LevelDb, ticket: Ticket<T>) -> Result<T> {
    db.wait(ticket)
}

pub fn open_ready(mut db: LevelDb) -> LevelDb {
    let started = Instant::now();
    while !db.is_ready() {
        assert!(db.open_error().is_none(), "{:?}", db.open_error());
        pump(&mut db);
        assert!(started.elapsed() < Duration::from_secs(60));
    }
    db
}

pub fn put(db: &mut LevelDb, key: &[u8], value: &[u8]) {
    let ticket = db.put(key, value);
    wait(db, ticket).unwrap();
}

pub fn get(db: &mut LevelDb, key: &[u8]) -> Option<Vec<u8>> {
    let ticket = db.get(key);
    wait(db, ticket).unwrap()
}

pub fn forward(db: &mut LevelDb, iter: &DbIterId) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out = Vec::new();
    let ticket = iter.seek_to_first(db);
    let mut entry = wait(db, ticket).unwrap();
    while let Some(e) = entry {
        out.push((e.0.to_vec(), e.1.to_vec()));
        let ticket = iter.advance(db);
        entry = wait(db, ticket).unwrap();
    }
    out
}

pub fn backward(db: &mut LevelDb, iter: &DbIterId) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out = Vec::new();
    let ticket = iter.seek_to_last(db);
    let mut entry = wait(db, ticket).unwrap();
    while let Some(e) = entry {
        out.push((e.0.to_vec(), e.1.to_vec()));
        let ticket = iter.prev(db);
        entry = wait(db, ticket).unwrap();
    }
    out
}

pub fn key(i: usize) -> Vec<u8> {
    format!("key-{i:06}").into_bytes()
}

pub fn value(i: usize) -> Vec<u8> {
    format!("value-{i:06}-{}", "x".repeat(40)).into_bytes()
}

pub fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}
