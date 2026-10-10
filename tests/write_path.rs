//! Regression tests for the `DB::write` path: batch validation, sequence numbering, WAL hand-off
//! and the closed state.

use std::sync::{mpsc, Arc};
use std::time::Duration;

use rusty_leveldb::{MemEnv, Options, StatusCode, WriteBatch, DB};

fn options(env: Arc<MemEnv>) -> Options {
    Options {
        env,
        create_if_missing: true,
        ..Options::default()
    }
}

/// Runs `f` on another thread and returns its result, or `None` if it does not finish within
/// five seconds, so a wedged writer queue fails the test instead of hanging it.
fn with_timeout<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(Duration::from_secs(5)).ok()
}

/// A batch holding a single `key => value` put whose header claims `count` entries.
fn batch_with_count(key: &[u8], value: &[u8], count: u32) -> WriteBatch {
    let mut good = WriteBatch::default();
    good.put(key, value);
    let mut bytes = good.encode(0);
    bytes[8..12].copy_from_slice(&count.to_le_bytes());
    let mut bad = WriteBatch::default();
    bad.set_contents(&bytes).unwrap();
    bad
}

#[test]
fn test_write_rejects_batch_with_wrong_count_without_logging_it() {
    let env = Arc::new(MemEnv::new());
    let db = DB::open("wrong_count", options(env.clone())).unwrap();
    db.put(b"a", b"1").unwrap();

    let r = db.write(batch_with_count(b"x", b"y", 5), true);
    assert_eq!(r.unwrap_err().code, StatusCode::Corruption);

    db.put(b"b", b"2").unwrap();
    drop(db);

    let db = DB::open("wrong_count", options(env)).unwrap();
    assert_eq!(db.get(b"a"), Some(b"1".to_vec()));
    assert_eq!(db.get(b"x"), None);
    assert_eq!(db.get(b"b"), Some(b"2".to_vec()));
}

#[test]
fn test_write_after_rejected_batch_does_not_reuse_its_entries() {
    let db = Arc::new(DB::open("rejected_batch", options(Arc::new(MemEnv::new()))).unwrap());

    assert!(db
        .write(batch_with_count(b"dup", b"bad", 2), false)
        .is_err());
    assert_eq!(db.get(b"dup"), None);

    let db2 = db.clone();
    let r = with_timeout(move || db2.put(b"dup", b"good"));
    assert!(r
        .expect("put after a rejected batch hung or panicked")
        .is_ok());
    assert_eq!(db.get(b"dup"), Some(b"good".to_vec()));
}
