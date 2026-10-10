//! Regression tests for the `DB::write` path: batch validation, sequence numbering, WAL hand-off
//! and the closed state.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use rusty_leveldb::env::{Env, FileLock, Logger, RandomAccess, WritableFile};
use rusty_leveldb::{MemEnv, Options, Result, StatusCode, WriteBatch, DB};

fn options(env: Arc<dyn Env + Send + Sync>) -> Options {
    Options {
        env,
        create_if_missing: true,
        ..Options::default()
    }
}

/// A `MemEnv` whose WAL (`.log`) files can be made to fail their next write.
#[derive(Default)]
struct FaultyEnv {
    inner: MemEnv,
    fail_next_wal_write: Arc<AtomicBool>,
}

struct FaultyFile {
    inner: Box<dyn WritableFile + Send + Sync>,
    fail_next_write: Option<Arc<AtomicBool>>,
}

impl Write for FaultyFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(fail) = &self.fail_next_write {
            if fail.swap(false, Ordering::SeqCst) {
                return Err(io::Error::other("injected WAL write failure"));
            }
        }
        self.inner.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl WritableFile for FaultyFile {
    fn sync(&mut self) -> Result<()> {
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
    fn sleep_for(&self, micros: u32) {
        self.inner.sleep_for(micros)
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
