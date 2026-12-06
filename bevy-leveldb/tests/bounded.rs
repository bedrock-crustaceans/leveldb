use bevy_leveldb::{Drive, LevelDb, MemFiles, Options};
use std::time::{Duration, Instant};

const BUDGET: Duration = Duration::from_micros(100);
const BOUND: Duration = Duration::from_millis(5);
const VALUE: usize = 48 * 1024;
const KEYS: usize = 600;

fn percentile(sorted: &[Duration], per_cent: usize) -> Duration {
    sorted[(sorted.len() * per_cent / 100).min(sorted.len() - 1)]
}

const ATTEMPTS: usize = 3;

fn measure_p99_overrun() -> Duration {
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(256 * 1024)
        .sync_each_chunk(true);
    let mut db = LevelDb::open_with(MemFiles::new(), options).unwrap();
    let mut overruns = Vec::new();
    let mut measure = |db: &mut LevelDb| -> Drive {
        let deadline = Instant::now() + BUDGET;
        let state = db.drive(deadline);
        overruns.push(Instant::now().saturating_duration_since(deadline));
        state
    };
    while !db.is_ready() {
        assert!(db.open_error().is_none());
        measure(&mut db);
    }

    let mut tickets = Vec::new();
    for i in 0..KEYS {
        let key = format!("key-{:06}", (i * 7919) % KEYS);
        let value = vec![u8::try_from(i % 251).unwrap(); VALUE];
        tickets.push(db.put(key.as_bytes(), &value));
        for _ in 0..4 {
            measure(&mut db);
        }
    }
    let started = Instant::now();
    loop {
        let state = measure(&mut db);
        let idle = db.wait_idle();
        if state == Drive::Idle && db.is_done(&idle) {
            break;
        }
        drop(idle);
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "the database never went idle"
        );
    }
    for mut ticket in tickets {
        assert!(db.take(&mut ticket).expect("answered").is_ok());
    }

    overruns.sort();
    let p50 = percentile(&overruns, 50);
    let p99 = percentile(&overruns, 99);
    let max = *overruns.last().unwrap();
    println!(
        "{} drive calls, overrun p50 {p50:?} p99 {p99:?} max {max:?}",
        overruns.len()
    );
    p99
}

#[test]
fn test_drive_overruns_a_100_microsecond_budget_by_little() {
    let mut p99s = Vec::new();
    for _ in 0..ATTEMPTS {
        let p99 = measure_p99_overrun();
        if p99 < BOUND {
            return;
        }
        p99s.push(p99);
    }
    panic!("p99 overrun was not under {BOUND:?} in {ATTEMPTS} attempts: {p99s:?}");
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
