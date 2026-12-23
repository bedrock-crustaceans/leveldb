use bevy_leveldb::{Drive, Lending, LevelDb, Options};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant};

struct Count(AtomicUsize);
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn regression_io_submitted_before_set_waker_still_wakes() {
    let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
    db.set_lending(Lending::JobsAndIo);
    let deadline = Instant::now() + Duration::from_millis(50);
    let _ = db.drive(deadline);
    let count = Arc::new(Count(AtomicUsize::new(0)));
    db.set_waker(Waker::from(count.clone()));
    let runner = db.lend_io().expect("the lock request is held for lending");
    let status = db.drive(Instant::now() + Duration::from_millis(5));
    assert_eq!(
        status,
        Drive::Idle,
        "drive says idle and relies on the waker"
    );
    std::thread::spawn(move || runner.run()).join().unwrap();
    assert!(
        count.0.load(Ordering::SeqCst) > 0,
        "an IoRunner lent after set_waker finished without waking it"
    );
}

struct Panics;
impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        panic!("the waker panics");
    }
}

#[test]
fn a_panicking_waker_does_not_lose_a_lent_job() {
    let options = Options::default().max_file_size(64 << 10);
    let mut db = LevelDb::open_in_memory(options).unwrap();
    db.set_lending(Lending::Jobs);
    db.set_waker(Waker::from(Arc::new(Panics)));
    for round in 0..2 {
        for key in 0..500u32 {
            let put = db.put(key.to_be_bytes(), [round; 1000]);
            db.wait(put).unwrap();
        }
        let flush = db.flush();
        db.wait(flush).unwrap();
    }
    let compact = db.compact_all();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !db.is_done(&compact) {
        assert!(Instant::now() < deadline, "the compaction was lost");
        db.drive(Instant::now() + Duration::from_millis(1));
        if let Some(runner) = db.lend_job() {
            let _ = std::thread::spawn(move || runner.run()).join();
        }
    }
    db.wait(compact).unwrap();
}
