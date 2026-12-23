use crate::support::*;
use bevy_leveldb::{Compressor, ErrorKind, Lending, LevelDb, Options, Result};
use std::num::NonZeroU8;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(60);

fn within(test: impl FnOnce() + Send + 'static) {
    let (done, finished) = channel();
    let handle = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    assert!(
        finished.recv_timeout(LIMIT).is_ok(),
        "the test hung or panicked"
    );
    handle.join().unwrap();
}

fn inline(path: &Path) -> LevelDb {
    open_ready(LevelDb::open(path, small_options()).unwrap())
}

fn check(db: &mut LevelDb, keys: impl Iterator<Item = usize>) {
    for i in keys {
        assert_eq!(get(db, &key(i)), Some(value(i)), "key {i}");
    }
}

#[test]
fn close_releases_the_lock_for_an_immediate_reopen() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let mut db = inline(dir.path());
        for i in 0..400 {
            put(&mut db, &key(i), &value(i));
        }
        let close = db.close();
        wait(&mut db, close).unwrap();
        let rejected = db.put(b"late", b"1");
        assert_eq!(
            wait(&mut db, rejected).unwrap_err().kind(),
            ErrorKind::Closed
        );
        drop(db);
        let mut again = inline(dir.path());
        check(&mut again, 0..400);
    });
}

#[test]
fn drop_releases_the_lock_for_an_immediate_reopen() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let mut db = inline(dir.path());
        for i in 0..3000 {
            put(&mut db, &key(i), &value(i));
        }
        drop(db);
        let mut again = inline(dir.path());
        check(&mut again, (0..3000).step_by(7));
    });
}

#[test]
fn close_with_work_pending_answers_everything_and_keeps_acknowledged_writes() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let mut db = inline(dir.path());
        let writes: Vec<_> = (0..1500).map(|i| db.put(key(i), value(i))).collect();
        let flush = db.flush();
        let compact = db.compact_range(None, None);
        let idle = db.wait_idle();
        let close = db.close();
        wait(&mut db, close).unwrap();
        let mut acknowledged = Vec::new();
        for (i, write) in writes.into_iter().enumerate() {
            match wait(&mut db, write) {
                Ok(()) => acknowledged.push(i),
                Err(e) => assert_eq!(e.kind(), ErrorKind::Closed, "write {i}"),
            }
        }
        for result in [wait(&mut db, flush), wait(&mut db, compact)] {
            if let Err(e) = result {
                assert_eq!(e.kind(), ErrorKind::Closed);
            }
        }
        if let Err(e) = wait(&mut db, idle) {
            assert_eq!(e.kind(), ErrorKind::Closed);
        }
        drop(db);
        let mut again = inline(dir.path());
        check(&mut again, acknowledged.into_iter());
    });
}

#[test]
fn drop_with_requests_and_jobs_in_flight_releases_the_lock_for_an_immediate_reopen() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let mut db = inline(dir.path());
        let mut acknowledged = 0;
        while acknowledged < 3000 || (!db.wants_drive() && acknowledged < 20_000) {
            put(&mut db, &key(acknowledged), &value(acknowledged));
            acknowledged += 1;
        }
        let pending: Vec<_> = (acknowledged..acknowledged + 100)
            .map(|i| db.put(key(i), value(i)))
            .collect();
        drop(pending);
        drop(db);
        let mut again = inline(dir.path());
        check(&mut again, (0..acknowledged).step_by(7));
    });
}

#[derive(Clone, Default)]
struct Stalling {
    blocks: Arc<AtomicUsize>,
    released: Arc<AtomicBool>,
}

impl Compressor for Stalling {
    fn id(&self) -> NonZeroU8 {
        NonZeroU8::new(78).unwrap()
    }

    fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
        self.blocks.fetch_add(1, Ordering::AcqRel);
        while !self.released.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(block.to_vec())
    }

    fn decode(&self, block: &[u8], _: usize) -> Result<Vec<u8>> {
        Ok(block.to_vec())
    }
}

#[test]
fn a_lent_job_stops_after_the_step_in_which_the_database_abandoned_it() {
    within(|| {
        let stalling = Stalling::default();
        let options = Options::default()
            .compressor(stalling.clone())
            .flush_parts(1);
        let mut db = open_ready(LevelDb::open_in_memory(options).unwrap());
        for i in 0..1000 {
            put(&mut db, &key(i), &[b'v'; 1024]);
        }
        db.set_lending(Lending::Jobs);
        let _flush = db.flush();
        let runner = loop {
            pump(&mut db);
            if let Some(runner) = db.lend_job() {
                break runner;
            }
        };
        let running = std::thread::spawn(move || runner.run());
        while stalling.blocks.load(Ordering::Acquire) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(db);
        stalling.released.store(true, Ordering::Release);
        running.join().unwrap();
        let blocks = stalling.blocks.load(Ordering::Acquire);
        assert!(blocks < 64, "{blocks} blocks were built");
    });
}
