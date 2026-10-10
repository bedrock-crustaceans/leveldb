//! Regression tests for the `DB::write` path: batch validation, sequence numbering, WAL hand-off
//! and the closed state.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use rusty_leveldb::env::{Env, FileLock, Logger, RandomAccess, WritableFile};
use rusty_leveldb::{CompactionMode, MemEnv, Options, Result, StatusCode, WriteBatch, DB};

fn options(env: Arc<dyn Env + Send + Sync>) -> Options {
    Options {
        env,
        create_if_missing: true,
        ..Options::default()
    }
}

/// A `MemEnv` whose WAL (`.log`) files can be made to fail their next write or sync, or to tear
/// their next write.
#[derive(Default)]
struct FaultyEnv {
    inner: MemEnv,
    fail_next_wal_write: Arc<AtomicBool>,
    fail_next_wal_sync: Arc<AtomicBool>,
    tear_next_wal_write: Arc<AtomicBool>,
}

struct FaultyFile {
    inner: Box<dyn WritableFile + Send + Sync>,
    fail_next_write: Option<Arc<AtomicBool>>,
    fail_next_sync: Option<Arc<AtomicBool>>,
    tear_next_write: Option<Arc<AtomicBool>>,
}

/// Consumes a pending one-shot fault.
fn take_fault(fault: &Option<Arc<AtomicBool>>) -> bool {
    fault
        .as_ref()
        .is_some_and(|f| f.swap(false, Ordering::SeqCst))
}

impl Write for FaultyFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if take_fault(&self.fail_next_write) {
            return Err(io::Error::other("injected WAL write failure"));
        }
        if take_fault(&self.tear_next_write) {
            // A short write that reaches the file, then a failing retry, as when the disk fills.
            if let Some(fail) = &self.fail_next_write {
                fail.store(true, Ordering::SeqCst);
            }
            return self.inner.write(&buf[..buf.len() / 2]);
        }
        self.inner.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl WritableFile for FaultyFile {
    fn sync(&mut self) -> Result<()> {
        if take_fault(&self.fail_next_sync) {
            return Err(io::Error::other("injected WAL sync failure").into());
        }
        self.inner.sync()
    }
}

impl FaultyEnv {
    fn wrap(
        &self,
        p: &Path,
        inner: Box<dyn WritableFile + Send + Sync>,
    ) -> Box<dyn WritableFile + Send + Sync> {
        let is_wal = p.extension().is_some_and(|e| e == "log");
        Box::new(FaultyFile {
            inner,
            fail_next_write: is_wal.then(|| self.fail_next_wal_write.clone()),
            fail_next_sync: is_wal.then(|| self.fail_next_wal_sync.clone()),
            tear_next_write: is_wal.then(|| self.tear_next_wal_write.clone()),
        })
    }
}

impl Env for FaultyEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        self.inner.open_sequential_file(p)
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        self.inner.open_random_access_file(p)
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        Ok(self.wrap(p, self.inner.open_writable_file(p)?))
    }
    fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        Ok(self.wrap(p, self.inner.open_appendable_file(p)?))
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
    fn sync_directory(&self, p: &Path) -> Result<()> {
        self.inner.sync_directory(p)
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
        self.inner.sleep_for(d)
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
fn test_appended_batch_writes_both_batches_in_order() {
    let mut a = WriteBatch::new();
    a.put(b"k", b"from a");
    a.put(b"only_a", b"1");
    let mut b = WriteBatch::new();
    b.put(b"k", b"from b");
    b.delete(b"only_a");
    b.put(b"only_b", b"2");

    let expected_size =
        a.approximate_size() + b.approximate_size() - WriteBatch::new().approximate_size();
    a.append(&b);
    assert_eq!(a.count(), 5);
    assert_eq!(a.approximate_size(), expected_size);
    assert_eq!(b.count(), 3, "the appended batch is left unchanged");

    let db = DB::open("append", options(Arc::new(MemEnv::new()))).unwrap();
    db.write(a, false).unwrap();
    assert_eq!(db.get(b"k"), Some(b"from b".to_vec()));
    assert_eq!(db.get(b"only_a"), None);
    assert_eq!(db.get(b"only_b"), Some(b"2".to_vec()));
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

/// A non-sync write must reach the WAL file itself, not just a user-space buffer, so that it
/// survives the process being killed.
#[test]
fn test_non_sync_write_reaches_the_wal_file() {
    let env = Arc::new(MemEnv::new());
    let db = DB::open("non_sync", options(env.clone())).unwrap();
    let wal_size = || {
        env.children(Path::new("non_sync"))
            .unwrap()
            .iter()
            .filter(|p| p.extension().is_some_and(|e| e == "log"))
            .map(|p| env.size_of(&Path::new("non_sync").join(p)).unwrap())
            .sum::<usize>()
    };

    let before = wal_size();
    db.put(b"k", b"v").unwrap();
    assert!(wal_size() > before);
}

/// Once closed, a handle must not modify the database's files: its lock is gone, so another handle
/// may already own them.
#[test]
fn test_closed_handle_rejects_modifications() {
    for mode in [CompactionMode::Background, CompactionMode::Inline] {
        let env = Arc::new(MemEnv::new());
        let opts = Options {
            compaction_mode: mode,
            ..options(env.clone())
        };
        let db = DB::open("closed", opts.clone()).unwrap();
        db.put(b"a", b"1").unwrap();
        db.close().unwrap();

        assert!(db.put(b"b", b"2").is_err(), "{mode:?}: put");
        assert!(
            db.write(WriteBatch::default(), true).is_err(),
            "{mode:?}: write"
        );
        assert!(db.flush().is_err(), "{mode:?}: flush");
        assert!(
            db.compact_range(Some(&b"a"[..]), Some(&b"z"[..])).is_err(),
            "{mode:?}: compact_range"
        );
        assert!(db.maybe_compact().is_err(), "{mode:?}: maybe_compact");
        assert!(
            db.compact_step(Duration::from_millis(10)).is_err(),
            "{mode:?}: compact_step"
        );
        db.close().unwrap();

        let reopened = DB::open("closed", opts).unwrap();
        assert_eq!(reopened.get(b"a"), Some(b"1".to_vec()));
        assert_eq!(reopened.get(b"b"), None);
    }
}

/// A database poisoned by a failed WAL sync cannot flush, but `close` must still release the lock
/// so it can be reopened while the old handle is alive.
#[test]
fn test_close_releases_lock_when_flush_fails() {
    let env = Arc::new(FaultyEnv::default());
    let db = DB::open("poisoned", options(env.clone())).unwrap();
    db.put(b"a", b"1").unwrap();
    env.fail_next_wal_sync.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::default();
    batch.put(b"b", b"2");
    assert!(db.write(batch, true).is_err());

    assert!(db.close().is_err());
    assert!(db.put(b"c", b"3").is_err());
    db.close().unwrap();

    let reopened = DB::open("poisoned", options(env.clone())).unwrap();
    assert_eq!(reopened.get(b"a"), Some(b"1".to_vec()));
    assert_eq!(reopened.get(b"c"), None);
}

/// `close` racing writers on other threads neither hangs nor loses an acknowledged write.
#[test]
fn test_close_racing_writers_keeps_acknowledged_writes() {
    for mode in [CompactionMode::Background, CompactionMode::Inline] {
        for round in 0..20 {
            let env = Arc::new(MemEnv::new());
            let opts = Options {
                compaction_mode: mode,
                write_buffer_size: 2048,
                ..options(env.clone())
            };
            let db = Arc::new(DB::open("close_race", opts.clone()).unwrap());
            let writers: Vec<_> = (0..4)
                .map(|t| {
                    let db = db.clone();
                    std::thread::spawn(move || {
                        let mut acked = vec![];
                        for i in 0..400 {
                            let k = format!("t{t}-{i:05}");
                            if db.put(k.as_bytes(), &[b'v'; 100]).is_err() {
                                break;
                            }
                            acked.push(k);
                        }
                        acked
                    })
                })
                .collect();

            std::thread::sleep(Duration::from_micros(200 * round));
            let closer = db.clone();
            let closed = with_timeout(move || closer.close());
            closed
                .unwrap_or_else(|| panic!("{mode:?}: close hung or panicked"))
                .unwrap();
            let acked: Vec<String> = writers
                .into_iter()
                .flat_map(|w| w.join().unwrap())
                .collect();

            let reopened = DB::open("close_race", opts).unwrap();
            for k in &acked {
                assert!(reopened.get(k.as_bytes()).is_some(), "{mode:?}: lost {k}");
            }
        }
    }
}

/// Concurrent `close` calls all succeed once the database is closed.
#[test]
fn test_concurrent_closes_all_succeed() {
    for _ in 0..20 {
        let db = Arc::new(DB::open("close_twice", options(Arc::new(MemEnv::new()))).unwrap());
        db.put(b"a", b"1").unwrap();
        let closers: Vec<_> = (0..4)
            .map(|_| {
                let db = db.clone();
                std::thread::spawn(move || db.close())
            })
            .collect();
        for c in closers {
            let closed = with_timeout(move || c.join().unwrap());
            closed.expect("close hung or panicked").unwrap();
        }
    }
}

/// A failed write may still have left its record in the WAL, so its sequence numbers must never
/// be handed to a later write.
#[test]
fn test_failed_write_still_consumes_its_sequence_numbers() {
    let env = Arc::new(FaultyEnv::default());
    let db = DB::open("failed_write", options(env.clone())).unwrap();
    db.put(b"a", b"1").unwrap();
    let before = db.get_snapshot().sequence();

    // The value exceeds the WAL's 8 KiB BufWriter, so the write goes straight to the file and the
    // injected failure surfaces from this call.
    let mut batch = WriteBatch::default();
    batch.put(b"big", &[b'v'; 20_000]);
    batch.put(b"b", b"2");
    env.fail_next_wal_write.store(true, Ordering::SeqCst);
    assert!(db.write(batch, false).is_err());

    assert_eq!(db.get_snapshot().sequence(), before + 2);
}

/// A failed WAL append can leave part of its record in the log or its buffer, so anything
/// appended behind it could be lost. The DB must refuse further writes, and the log must stay
/// recoverable, including when a reopen appends to it.
#[test]
fn test_failed_wal_append_poisons_db_and_keeps_log_recoverable() {
    for reuse_logs in [false, true] {
        let env = Arc::new(FaultyEnv::default());
        let opts = Options {
            reuse_logs,
            ..options(env.clone())
        };
        let db = DB::open("failed_append", opts.clone()).unwrap();
        db.put(b"a", b"1").unwrap();

        // Larger than the WAL's 8 KiB BufWriter, so the payload goes straight to the file while
        // the record header is still buffered.
        let mut batch = WriteBatch::default();
        batch.put(b"big", &[b'v'; 20_000]);
        env.fail_next_wal_write.store(true, Ordering::SeqCst);
        assert!(db.write(batch, false).is_err());
        assert!(db.put(b"after_failure", b"1").is_err());
        drop(db);

        // Reopen twice: with `reuse_logs` the first reopen appends to the damaged log.
        let db = DB::open("failed_append", opts.clone()).unwrap();
        db.put(b"after_reopen", b"1").unwrap();
        drop(db);
        let db = DB::open("failed_append", opts).unwrap();

        assert_eq!(db.get(b"a"), Some(b"1".to_vec()), "reuse_logs={reuse_logs}");
        assert_eq!(
            db.get(b"after_reopen"),
            Some(b"1".to_vec()),
            "reuse_logs={reuse_logs}"
        );
        assert_eq!(db.get(b"after_failure"), None, "reuse_logs={reuse_logs}");
    }
}

/// A write torn by a full disk leaves half a record at the end of the WAL. Reopening must not
/// append to that log, or the torn record's header would swallow every write made afterwards.
#[test]
fn test_writes_after_reopening_a_torn_wal_survive() {
    for reuse_logs in [false, true] {
        let env = Arc::new(FaultyEnv::default());
        let opts = Options {
            reuse_logs,
            ..options(env.clone())
        };
        let db = DB::open("torn_wal", opts.clone()).unwrap();
        db.put(b"a", b"1").unwrap();
        env.tear_next_wal_write.store(true, Ordering::SeqCst);
        assert!(db.put(b"torn", &[b'y'; 1000]).is_err());
        drop(db);

        let db = DB::open("torn_wal", opts.clone()).unwrap();
        let keys: Vec<String> = (0..50).map(|i| format!("k{i:04}")).collect();
        for k in &keys {
            db.put(k.as_bytes(), &[b'x'; 100]).unwrap();
        }
        drop(db);

        let db = DB::open("torn_wal", opts).unwrap();
        assert_eq!(db.get(b"a"), Some(b"1".to_vec()), "reuse_logs={reuse_logs}");
        assert_eq!(db.get(b"torn"), None, "reuse_logs={reuse_logs}");
        for k in &keys {
            assert!(
                db.get(k.as_bytes()).is_some(),
                "reuse_logs={reuse_logs}: lost {k}"
            );
        }
    }
}
