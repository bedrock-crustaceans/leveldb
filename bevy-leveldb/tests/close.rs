mod support;

use bevy_leveldb::{ErrorKind, LevelDb};
use std::path::Path;
use std::sync::mpsc::channel;
use std::time::Duration;
use support::*;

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
fn test_close_releases_the_lock_for_an_immediate_reopen() {
    within(|| {
        let dir = TempDir::new("close");
        let mut db = inline(dir.path());
        for i in 0..400 {
            put(&mut db, &key(i), &value(i));
        }
        let close = db.close();
        wait(&mut db, &close).unwrap();
        let rejected = db.put(b"late", b"1");
        assert_eq!(
            wait(&mut db, &rejected).unwrap_err().kind(),
            ErrorKind::Closed
        );
        drop(db);
        let mut again = inline(dir.path());
        check(&mut again, 0..400);
    });
}

#[test]
fn test_drop_releases_the_lock_for_an_immediate_reopen() {
    within(|| {
        let dir = TempDir::new("drop");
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
fn test_close_with_work_pending_answers_everything_and_keeps_acknowledged_writes() {
    within(|| {
        let dir = TempDir::new("pending");
        let mut db = inline(dir.path());
        let writes: Vec<_> = (0..1500).map(|i| db.put(key(i), value(i))).collect();
        let flush = db.flush();
        let compact = db.compact_range(None, None);
        let idle = db.wait_idle();
        let close = db.close();
        wait(&mut db, &close).unwrap();
        let mut acknowledged = Vec::new();
        for (i, write) in writes.iter().enumerate() {
            match wait(&mut db, write) {
                Ok(()) => acknowledged.push(i),
                Err(e) => assert_eq!(e.kind(), ErrorKind::Closed, "write {i}"),
            }
        }
        for result in [wait(&mut db, &flush), wait(&mut db, &compact)] {
            if let Err(e) = result {
                assert_eq!(e.kind(), ErrorKind::Closed);
            }
        }
        if let Err(e) = wait(&mut db, &idle) {
            assert_eq!(e.kind(), ErrorKind::Closed);
        }
        drop(db);
        let mut again = inline(dir.path());
        check(&mut again, acknowledged.into_iter());
    });
}

#[test]
fn test_drop_with_requests_and_jobs_in_flight_releases_the_lock_for_an_immediate_reopen() {
    within(|| {
        let dir = TempDir::new("inflight");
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
