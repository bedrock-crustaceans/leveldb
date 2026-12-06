#![allow(dead_code)]

use bevy_leveldb::{DbIterId, Drive, LevelDb, Options, Result, Ticket, TicketValue};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(name: &str) -> TempDir {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "bevy-leveldb-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        TempDir(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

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

pub fn run_model_workload(db: &mut LevelDb, rounds: usize) {
    use std::collections::BTreeMap;
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for round in 0..rounds {
        let random = xorshift(&mut state);
        let k = key(usize::try_from(random % 3000).unwrap());
        if (random >> 40).is_multiple_of(5) {
            let ticket = db.delete(&k);
            wait(db, ticket).unwrap();
            model.remove(&k);
        } else {
            let v = format!("v{round}-{}", "y".repeat(80)).into_bytes();
            let ticket = db.put(&k, &v);
            wait(db, ticket).unwrap();
            model.insert(k, v);
        }
        if round % 97 == 0 {
            let probe = key(usize::try_from(xorshift(&mut state) % 3000).unwrap());
            assert_eq!(get(db, &probe).as_ref(), model.get(&probe));
        }
    }
    let idle = db.wait_idle();
    wait(db, idle).unwrap();
    let ticket = db.cursor();
    let iter = wait(db, ticket).unwrap();
    let entries = forward(db, &iter);
    let expected: Vec<(Vec<u8>, Vec<u8>)> = model.into_iter().collect();
    assert_eq!(entries, expected);
}
