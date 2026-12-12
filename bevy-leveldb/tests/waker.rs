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
