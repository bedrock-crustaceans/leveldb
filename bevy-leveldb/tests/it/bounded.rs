use bevy_leveldb::{Compressor, Drive, LevelDb, MemFiles, Options, Result};
use std::num::NonZeroU8;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const BUDGET: Duration = Duration::from_micros(100);
const PAST_THE_BUDGET: Duration = Duration::from_micros(150);
const VALUE: usize = 48 * 1024;
const JOB_STEP: usize = 64 * 1024;
const KEYS: usize = 600;

#[derive(Clone, Default)]
struct SlowEncode(Arc<AtomicUsize>);

impl Compressor for SlowEncode {
    fn id(&self) -> NonZeroU8 {
        NonZeroU8::new(9).unwrap()
    }

    fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
        std::thread::sleep(PAST_THE_BUDGET);
        self.0.fetch_add(block.len(), Ordering::Relaxed);
        Ok(block.to_vec())
    }

    fn decode(&self, block: &[u8], _: usize) -> Result<Vec<u8>> {
        Ok(block.to_vec())
    }
}

#[test]
fn a_drive_past_its_deadline_starts_no_other_item() {
    let encode = SlowEncode::default();
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(256 * 1024)
        .sync_each_chunk(true)
        .compressor(encode.clone());
    let mut db = LevelDb::open_with(MemFiles::new(), options).unwrap();
    let drive = |db: &mut LevelDb| {
        let before = encode.0.load(Ordering::Relaxed);
        db.drive(Instant::now() + BUDGET);
        let encoded = encode.0.load(Ordering::Relaxed) - before;
        assert!(encoded <= JOB_STEP + 2 * VALUE + 4096, "{encoded}");
    };
    let mut writes = Vec::new();
    for i in 0..KEYS {
        writes.push(db.put(format!("key-{:06}", (i * 7919) % KEYS), vec![7; VALUE]));
        for _ in 0..4 {
            drive(&mut db);
        }
    }
    let idle = db.wait_idle();
    while !db.is_done(&idle) {
        drive(&mut db);
    }
    assert!(encode.0.load(Ordering::Relaxed) > 0);
    for write in writes {
        db.wait(write).unwrap();
    }
}

#[test]
fn dropped_tickets_are_released_one_at_a_time() {
    let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
    let idle = db.wait_idle();
    db.wait(idle).unwrap();
    let tickets: Vec<_> = (0..100_000).map(|_| db.get(b"a")).collect();
    drop(tickets);
    assert_eq!(db.drive(Instant::now() + BUDGET), Drive::Busy);
    while db.drive(Instant::now() + Duration::from_millis(5)) != Drive::Idle {}
}

#[test]
fn regression_a_completion_left_by_an_expired_drive_keeps_wants_drive_true() {
    let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
    let put = db.put(b"k", b"v");
    let started = Instant::now();
    while !db.is_done(&put) {
        assert!(db.wants_drive(), "work is left but wants_drive is false");
        let _ = db.drive(Instant::now() + Duration::from_micros(20));
        assert!(started.elapsed() < Duration::from_secs(30));
    }
}
