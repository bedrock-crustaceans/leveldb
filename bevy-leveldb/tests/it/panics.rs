use bevy_leveldb::{
    BytewiseComparator, Comparator, ErrorKind, FilterPolicy, Lending, LevelDb, MemFiles, Options,
    repair_with,
};
use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as Atomic};
use std::time::{Duration, Instant};

#[derive(Clone, Default)]
struct Bomb(Arc<AtomicBool>);

impl Bomb {
    fn arm(&self) {
        self.0.store(true, Atomic::Release);
    }

    fn check(&self) {
        assert!(!self.0.load(Atomic::Acquire), "armed");
    }
}

impl Comparator for Bomb {
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.check();
        a.cmp(b)
    }

    fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        BytewiseComparator.separator(from, to)
    }

    fn successor(&self, key: &[u8]) -> Vec<u8> {
        BytewiseComparator.successor(key)
    }

    fn name(&self) -> &'static str {
        BytewiseComparator.name()
    }
}

impl FilterPolicy for Bomb {
    fn name(&self) -> &'static str {
        "bomb"
    }

    fn build_filter(&self, _: &[&[u8]], _: &mut Vec<u8>) {
        self.check();
    }

    fn may_contain(&self, _: &[u8], _: &[u8]) -> bool {
        true
    }
}

fn within(test: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    assert!(
        finished.recv_timeout(Duration::from_secs(20)).is_ok(),
        "the test hung or panicked"
    );
    handle.join().unwrap();
}

fn create() -> Options {
    Options::default().create_if_missing(true)
}

fn reopened(files: MemFiles) {
    let mut db = LevelDb::open_with(files, create()).unwrap();
    let get = db.get(b"a");
    assert_eq!(db.wait(get).unwrap(), Some(b"1".to_vec()));
}

#[test]
fn a_panicking_job_step_fails_the_close_and_releases_the_lock() {
    within(|| {
        for lent in [false, true] {
            let bomb = Bomb::default();
            let files = MemFiles::new();
            let options = create().filter_policy(bomb.clone());
            let mut db = LevelDb::open_with(files.clone(), options).unwrap();
            let put = db.put(b"a", b"1");
            db.wait(put).unwrap();
            bomb.arm();
            if lent {
                db.set_lending(Lending::Jobs);
            }
            let close = db.close();
            while lent && !db.is_done(&close) {
                db.drive(Instant::now() + Duration::from_millis(1));
                if let Some(runner) = db.lend_job() {
                    std::thread::spawn(move || runner.run());
                }
            }
            let error = db.wait(close).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Internal, "{error}");
            drop(db);
            reopened(files);
        }
    });
}

#[test]
fn a_panicking_comparator_fails_the_database_and_releases_the_lock() {
    within(|| {
        let bomb = Bomb::default();
        let files = MemFiles::new();
        let options = create().comparator(bomb.clone());
        let mut db = LevelDb::open_with(files.clone(), options).unwrap();
        let put = db.put(b"a", b"1");
        db.wait(put).unwrap();
        bomb.arm();
        let requests = [db.put(b"b", b"2"), db.put(b"c", b"3"), db.close()];
        while !requests.iter().all(|request| db.is_done(request)) {
            db.drive(Instant::now() + Duration::from_millis(1));
        }
        for request in requests {
            let error = db.wait(request).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Internal, "{error}");
        }
        drop(db);
        reopened(files);
    });
}

#[test]
fn a_panicking_comparator_fails_a_repair() {
    let bomb = Bomb::default();
    let files = MemFiles::new();
    let options = create().comparator(bomb.clone());
    let mut db = LevelDb::open_with(files.clone(), options.clone()).unwrap();
    for key in [b"a", b"b"] {
        let put = db.put(key, b"1");
        db.wait(put).unwrap();
    }
    drop(db);
    bomb.arm();
    let error = repair_with(files.clone(), options).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Internal, "{error}");
    repair_with(files.clone(), create()).unwrap();
    reopened(files);
}
