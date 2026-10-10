//! Concurrency regressions: lock-order deadlocks and background-thread failures. Every scenario
//! runs under `within`, so a hang fails the test instead of blocking the suite.

use std::io::Read;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use rusty_leveldb::env::{Env, FileLock, Logger, RandomAccess, WritableFile};
use rusty_leveldb::{in_memory, CompactionMode, LdbIterator, MemEnv, Options, Result, DB};

/// Runs `f` on its own thread and returns its result, failing the test if it takes longer than
/// `limit`. A hung `f` is abandoned rather than joined.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(limit) {
        Ok(v) => v,
        Err(RecvTimeoutError::Timeout) => panic!("hung for {:?}", limit),
        Err(RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(handle.join().unwrap_err())
        }
    }
}

fn opts(mode: CompactionMode, write_buffer_size: usize) -> Options {
    let mut o = in_memory();
    o.compaction_mode = mode;
    o.write_buffer_size = write_buffer_size;
    o
}

/// Iterators sample reads (which may mark a seek-compaction candidate on the current version)
/// while another thread repeatedly flushes the memtable to L0. Both paths touch the VersionSet and
/// the current Version's locks, so acquiring them in opposite orders wedges the whole DB.
fn read_sampling_vs_memtable_flush(mode: CompactionMode) {
    within(Duration::from_secs(30), move || {
        let db = Arc::new(DB::open("sample-vs-flush", opts(mode, 1 << 20)).unwrap());
        // Large values make each iterator pass cross its ~1 MiB read-sample period.
        let big = vec![b'v'; 256 * 1024];
        for i in 0..8 {
            db.put(format!("big{:02}", i).as_bytes(), &big).unwrap();
        }
        db.flush().unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (db, stop) = (db.clone(), stop.clone());
                thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        let mut it = db.new_iter().unwrap();
                        while it.advance() {}
                    }
                })
            })
            .collect();

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut i = 0u32;
        while Instant::now() < deadline {
            db.put(format!("k{:06}", i).as_bytes(), b"x").unwrap();
            db.flush().unwrap();
            i += 1;
        }
        stop.store(true, Ordering::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
    });
}

#[test]
fn read_sampling_does_not_deadlock_memtable_flush_inline() {
    read_sampling_vs_memtable_flush(CompactionMode::Inline);
}

#[test]
fn read_sampling_does_not_deadlock_memtable_flush_background() {
    read_sampling_vs_memtable_flush(CompactionMode::Background);
}

/// A MemEnv that panics when asked to create a table file once `armed` is set.
struct PanicOnTableEnv {
    inner: MemEnv,
    armed: Arc<AtomicBool>,
}

impl Env for PanicOnTableEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        self.inner.open_sequential_file(p)
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        self.inner.open_random_access_file(p)
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        if self.armed.load(Ordering::SeqCst) && p.extension().is_some_and(|e| e == "ldb") {
            panic!("injected panic creating {}", p.display());
        }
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
    fn sleep_for(&self, micros: u32) {
        self.inner.sleep_for(micros)
    }
}

/// A panic on the background compaction thread must surface as an error to writers and to
/// `flush`/`compact_range`/`close`, rather than leaving them waiting for a thread that is gone.
#[test]
fn compaction_thread_panic_fails_writers_instead_of_hanging() {
    within(Duration::from_secs(30), || {
        let armed = Arc::new(AtomicBool::new(false));
        let mut o = opts(CompactionMode::Background, 8 * 1024);
        o.env = Arc::new(PanicOnTableEnv {
            inner: MemEnv::new(),
            armed: armed.clone(),
        });
        let db = DB::open("bg-panic", o.clone()).unwrap();
        db.put(b"before", b"panic").unwrap();
        armed.store(true, Ordering::SeqCst);

        // The memtable fills after ~70 puts; the second rotation has to wait for the first flush.
        let key = |i: usize| format!("k{:06}", i).into_bytes();
        let (acked, err) = (0..5000)
            .find_map(|i| db.put(&key(i), &[b'v'; 100]).err().map(|e| (i, e)))
            .expect("writes kept succeeding after the compaction thread panicked");
        assert!(
            err.err.contains("compaction thread panicked"),
            "unexpected error: {}",
            err
        );
        assert!(
            err.err.contains("injected panic"),
            "unexpected error: {}",
            err
        );

        assert!(db.put(b"after", b"panic").is_err());
        assert!(db.flush().is_err());
        assert!(db.compact_range(Some(b"a"), Some(b"z")).is_err());
        // Reads are unaffected: the memtable whose flush panicked is still served.
        assert_eq!(db.get(b"before"), Some(b"panic".to_vec()));
        assert!(db.close().is_err());
        drop(db);

        // Nothing acknowledged was lost: the unflushed memtables are replayed from their WALs.
        armed.store(false, Ordering::SeqCst);
        let db = DB::open("bg-panic", o).unwrap();
        assert_eq!(db.get(b"before"), Some(b"panic".to_vec()));
        for i in 0..acked {
            assert!(db.get(&key(i)).is_some(), "acknowledged put {} lost", i);
        }
    });
}

/// In Inline/Manual mode compaction runs on the writing thread, so a panic there reaches the
/// caller. It must not leave the driver lease taken or the panicking writer at the front of the
/// queue: later writes have to fail, and `close` has to return.
fn foreground_compaction_panic(mode: CompactionMode) {
    within(Duration::from_secs(30), move || {
        let armed = Arc::new(AtomicBool::new(false));
        let mut o = opts(mode, 8 * 1024);
        o.env = Arc::new(PanicOnTableEnv {
            inner: MemEnv::new(),
            armed: armed.clone(),
        });
        let db = DB::open("fg-panic", o).unwrap();
        db.put(b"before", b"panic").unwrap();
        armed.store(true, Ordering::SeqCst);

        let panicked = (0..5000).any(|i| {
            let put = || db.put(format!("k{:06}", i).as_bytes(), &[b'v'; 100]);
            std::panic::catch_unwind(AssertUnwindSafe(put)).is_err()
        });
        assert!(panicked, "no write ran into the injected panic");

        let err = db.put(b"after", b"panic").unwrap_err();
        assert!(
            err.err.contains("injected panic"),
            "unexpected error: {}",
            err
        );
        assert!(db.flush().is_err());
        assert!(db.compact_range(Some(b"a"), Some(b"z")).is_err());
        assert_eq!(db.get(b"before"), Some(b"panic".to_vec()));
        assert!(db.close().is_err());
    });
}

#[test]
fn foreground_compaction_panic_releases_writers_inline() {
    foreground_compaction_panic(CompactionMode::Inline);
}

#[test]
fn foreground_compaction_panic_releases_writers_manual() {
    foreground_compaction_panic(CompactionMode::Manual);
}
