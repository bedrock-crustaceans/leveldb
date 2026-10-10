//! A table read stuck in the Env must stall only the call that issued it, not unrelated reads,
//! writes or flushes. Each scenario parks one thread inside `RandomAccess::read_at` and then checks,
//! under a time limit, that another thread can still make progress.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use rusty_leveldb::Logger;
use rusty_leveldb::env::{Env, FileLock, RandomAccess, WritableFile};
use rusty_leveldb::{CompactionMode, DB, MemEnv, Options, Result};

/// Name of the thread whose table reads block.
const SLOW_THREAD: &str = "slow-reader";
const LIMIT: Duration = Duration::from_secs(5);

/// Parks every `read_at` issued by the `SLOW_THREAD` thread until `release` is set.
#[derive(Default)]
struct Gate {
    entered: AtomicBool,
    release: AtomicBool,
}

impl Gate {
    fn wait_until_entered(&self) {
        let start = Instant::now();
        while !self.entered.load(Ordering::SeqCst) {
            assert!(start.elapsed() < LIMIT, "slow thread never reached read_at");
            thread::sleep(Duration::from_millis(1));
        }
    }
}

struct GatedFile {
    inner: Box<dyn RandomAccess + Send + Sync>,
    gate: Arc<Gate>,
}

impl RandomAccess for GatedFile {
    fn read_at(&self, off: u64, dst: &mut [u8]) -> Result<usize> {
        if thread::current().name() == Some(SLOW_THREAD) {
            self.gate.entered.store(true, Ordering::SeqCst);
            while !self.gate.release.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
        }
        self.inner.read_at(off, dst)
    }
}

struct GatedEnv {
    inner: MemEnv,
    gate: Arc<Gate>,
}

impl Env for GatedEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        self.inner.open_sequential_file(p)
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        Ok(Box::new(GatedFile {
            inner: self.inner.open_random_access_file(p)?,
            gate: self.gate.clone(),
        }))
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        self.inner.open_writable_file(p)
    }
    fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        self.inner.open_appendable_file(p)
    }
    fn exists(&self, p: &Path) -> Result<bool> {
        self.inner.exists(p)
    }
    fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
        self.inner.children(p)
    }
    fn size_of(&self, p: &Path) -> Result<usize> {
        self.inner.size_of(p)
    }
    fn delete(&self, p: &Path) -> Result<()> {
        self.inner.delete(p)
    }
    fn mkdir(&self, p: &Path) -> Result<()> {
        self.inner.mkdir(p)
    }
    fn rmdir(&self, p: &Path) -> Result<()> {
        self.inner.rmdir(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> Result<()> {
        self.inner.rename(a, b)
    }
    fn lock(&self, p: &Path) -> Result<FileLock> {
        self.inner.lock(p)
    }
    fn unlock(&self, l: FileLock) -> Result<()> {
        self.inner.unlock(l)
    }
    fn new_logger(&self, p: &Path) -> Result<Logger> {
        self.inner.new_logger(p)
    }
    fn micros(&self) -> u64 {
        self.inner.micros()
    }
    fn sleep_for(&self, d: std::time::Duration) {
        self.inner.sleep_for(d);
    }
    fn sync_directory(&self, p: &Path) -> Result<()> {
        self.inner.sync_directory(p)
    }
}

fn gated_env() -> (Arc<GatedEnv>, Arc<Gate>) {
    let gate = Arc::new(Gate::default());
    let env = GatedEnv {
        inner: MemEnv::new(),
        gate: gate.clone(),
    };
    (Arc::new(env), gate)
}

fn open(env: &Arc<GatedEnv>) -> Arc<DB> {
    let mut o = Options {
        env: env.clone(),
        ..Options::default()
    };
    o.compaction_mode = CompactionMode::Manual;
    // Every data block read goes to the Env instead of being served from the block cache.
    o.block_cache_capacity_bytes = 1;
    Arc::new(DB::open("db", o).unwrap())
}

/// Starts `slow` on the `SLOW_THREAD` thread, waits until it is parked in `read_at`, then runs
/// `other` on another thread. Returns `other`'s result, or `None` if it did not finish within
/// `LIMIT`. The slow thread is released and joined before returning either way.
fn while_slow_read_blocked<T: Send + 'static>(
    gate: &Gate,
    slow: impl FnOnce() + Send + 'static,
    other: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let slow = thread::Builder::new()
        .name(SLOW_THREAD.into())
        .spawn(slow)
        .unwrap();
    gate.wait_until_entered();

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(other());
    });
    let result = rx.recv_timeout(LIMIT).ok();

    gate.release.store(true, Ordering::SeqCst);
    slow.join().unwrap();
    result
}

/// Writes "aaa" and "zzz" into two tables with disjoint key ranges.
fn two_tables(db: &DB) {
    db.put(b"aaa", b"1").unwrap();
    db.flush().unwrap();
    db.put(b"zzz", b"2").unwrap();
    db.flush().unwrap();
}

#[test]
fn slow_read_does_not_block_reads_of_other_tables() {
    let (env, gate) = gated_env();
    let db = open(&env);
    two_tables(&db);

    let (slow_db, other_db) = (db.clone(), db.clone());
    let got = while_slow_read_blocked(
        &gate,
        move || assert_eq!(slow_db.get(b"aaa"), Some(b"1".to_vec())),
        move || other_db.get(b"zzz"),
    );
    assert_eq!(
        got,
        Some(Some(b"2".to_vec())),
        "get(zzz) waited for a read of another table"
    );
}

#[test]
fn slow_table_open_does_not_block_reads_of_other_tables() {
    let (env, gate) = gated_env();
    two_tables(&open(&env));
    // Reopen so that neither table is in the table cache: the slow read parks while opening it.
    let db = open(&env);

    let (slow_db, other_db) = (db.clone(), db.clone());
    let got = while_slow_read_blocked(
        &gate,
        move || assert_eq!(slow_db.get(b"aaa"), Some(b"1".to_vec())),
        move || other_db.get(b"zzz"),
    );
    assert_eq!(
        got,
        Some(Some(b"2".to_vec())),
        "get(zzz) waited for another table's open"
    );
}

/// A flush installs a new version, which must not wait for a reader of the current one.
#[test]
fn slow_read_does_not_block_flush() {
    let (env, gate) = gated_env();
    let db = open(&env);
    two_tables(&db);

    let (slow_db, other_db) = (db.clone(), db.clone());
    let flushed = while_slow_read_blocked(
        &gate,
        move || assert_eq!(slow_db.get(b"aaa"), Some(b"1".to_vec())),
        move || {
            other_db.put(b"mmm", b"3").unwrap();
            other_db.flush()
        },
    );
    assert!(flushed.is_some(), "flush waited for a table read");
    flushed.unwrap().unwrap();
}

/// Marking a seek-compaction candidate write-locks the current version, which must not wait for a
/// reader of it (and, while waiting, hold up every later reader).
#[test]
fn slow_read_does_not_block_seek_compaction() {
    let (env, gate) = gated_env();
    let db = open(&env);
    // The newer table spans "b" without holding it, so every get(b) reads it first, misses, and
    // charges it a seek.
    db.put(b"b", b"old").unwrap();
    db.flush().unwrap();
    db.put(b"a", b"new").unwrap();
    db.put(b"c", b"new").unwrap();
    db.flush().unwrap();

    let (slow_db, other_db) = (db.clone(), db.clone());
    let done = while_slow_read_blocked(
        &gate,
        move || assert_eq!(slow_db.get(b"b"), Some(b"old".to_vec())),
        move || {
            // A table's seek budget is at least 100, so this exhausts it.
            for _ in 0..200 {
                assert_eq!(other_db.get(b"b"), Some(b"old".to_vec()));
            }
        },
    );
    assert!(done.is_some(), "seek charging waited for a table read");
}

/// Leaves the database with a table in level 0 that overlaps the deeper levels, then reopens it so
/// that no table is in the table cache.
fn reopen_with_level0_table(env: &Arc<GatedEnv>) -> Arc<DB> {
    {
        let db = open(env);
        // A flush goes below level 0 unless it overlaps a table there, so repeating the same key
        // eventually leaves a table in level 0.
        while db.get_property("leveldb.num-files-at-level0").as_deref() == Some("0") {
            db.put(b"k", b"v").unwrap();
            db.flush().unwrap();
        }
    }
    open(env)
}

/// `new_iter` opens every level-0 table up front; that must not hold up snapshots or writes.
#[test]
fn slow_table_open_in_new_iter_does_not_block_writes() {
    let (env, gate) = gated_env();
    let db = reopen_with_level0_table(&env);

    let (slow_db, other_db) = (db.clone(), db.clone());
    let wrote = while_slow_read_blocked(
        &gate,
        move || drop(slow_db.new_iter().unwrap()),
        move || {
            drop(other_db.get_snapshot());
            other_db.put(b"x", b"y")
        },
    );
    assert!(
        wrote.is_some(),
        "a write waited for new_iter to open a table"
    );
    wrote.unwrap().unwrap();
}

/// A compaction opens its level-0 inputs up front; a write (which bumps the last sequence number
/// under the version-set lock) must not wait for that.
#[test]
fn slow_compaction_input_open_does_not_block_writes() {
    let (env, gate) = gated_env();
    let db = reopen_with_level0_table(&env);

    let (slow_db, other_db) = (db.clone(), db.clone());
    let wrote = while_slow_read_blocked(
        &gate,
        move || slow_db.compact_range(None, None).unwrap(),
        move || other_db.put(b"x", b"y"),
    );
    assert!(
        wrote.is_some(),
        "a write waited for a compaction to open its inputs"
    );
    wrote.unwrap().unwrap();
}

/// `get_approximate_sizes` opens the tables a range boundary falls into; a write must not wait for
/// that.
#[test]
fn slow_table_open_in_approximate_sizes_does_not_block_writes() {
    let (env, gate) = gated_env();
    {
        let db = open(&env);
        db.put(b"aaa", b"1").unwrap();
        db.put(b"zzz", b"2").unwrap();
        db.flush().unwrap();
    }
    // Reopen so that the table is not cached.
    let db = open(&env);

    let (slow_db, other_db) = (db.clone(), db.clone());
    let wrote = while_slow_read_blocked(
        &gate,
        // "mmm" falls inside the table, so its offset has to be looked up in the table's index.
        move || drop(slow_db.get_approximate_sizes(&[(b"mmm", b"zzz")])),
        move || other_db.put(b"x", b"y"),
    );
    assert!(
        wrote.is_some(),
        "a write waited for get_approximate_sizes to open a table"
    );
    wrote.unwrap().unwrap();
}
