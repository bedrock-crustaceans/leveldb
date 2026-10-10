//! Concurrency tests: lock-order deadlocks, background-thread failures, the `db_test.cc`
//! `MultiThreaded` port and bounded stress runs of writers, readers, snapshots and compactions.
//! Every scenario runs under `within`, so a hang fails the test instead of blocking the suite.

use std::io::Read;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use rusty_leveldb::env::{Env, FileLock, RandomAccess, WritableFile};
use rusty_leveldb::Logger;
use rusty_leveldb::{in_memory, CompactionMode, MemEnv, Options, Result, WriteBatch, DB};

/// Runs `f` on its own thread and returns its result, failing the test if it takes longer than
/// `limit`. A hung `f` is abandoned rather than joined.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(limit) {
        Ok(v) => v,
        Err(RecvTimeoutError::Timeout) => panic!("hung for {limit:?}"),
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
/// while another thread repeatedly flushes the memtable to L0. Both paths touch the `VersionSet` and
/// the current Version's locks, so acquiring them in opposite orders wedges the whole DB.
fn read_sampling_vs_memtable_flush(mode: CompactionMode) {
    within(Duration::from_secs(30), move || {
        let db = Arc::new(DB::open("sample-vs-flush", opts(mode, 1 << 20)).unwrap());
        // Large values make each iterator pass cross its ~1 MiB read-sample period.
        let big = vec![b'v'; 256 * 1024];
        for i in 0..8 {
            db.put(format!("big{i:02}").as_bytes(), &big).unwrap();
        }
        db.flush().unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (db, stop) = (db.clone(), stop.clone());
                thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        let mut it = db.new_iter().unwrap();
                        while it.next() {}
                    }
                })
            })
            .collect();

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut i = 0u32;
        while Instant::now() < deadline {
            db.put(format!("k{i:06}").as_bytes(), b"x").unwrap();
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

/// A `MemEnv` that panics when asked to create a table file once `armed` is set.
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
        assert!(
            !(self.armed.load(Ordering::SeqCst) && p.extension().is_some_and(|e| e == "ldb")),
            "injected panic creating {}",
            p.display()
        );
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
        let key = |i: usize| format!("k{i:06}").into_bytes();
        let (acked, err) = (0..5000)
            .find_map(|i| db.put(&key(i), &[b'v'; 100]).err().map(|e| (i, e)))
            .expect("writes kept succeeding after the compaction thread panicked");
        assert!(
            err.err.contains("compaction thread panicked"),
            "unexpected error: {err}"
        );
        assert!(
            err.err.contains("injected panic"),
            "unexpected error: {err}"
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
            assert!(db.get(&key(i)).is_some(), "acknowledged put {i} lost");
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
            let put = || db.put(format!("k{i:06}").as_bytes(), &[b'v'; 100]);
            std::panic::catch_unwind(AssertUnwindSafe(put)).is_err()
        });
        assert!(panicked, "no write ran into the injected panic");

        let err = db.put(b"after", b"panic").unwrap_err();
        assert!(
            err.err.contains("injected panic"),
            "unexpected error: {err}"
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

// --- db_test.cc MultiThreaded and bounded stress runs -----------------------------------------

const ALL_MODES: [CompactionMode; 3] = [
    CompactionMode::Background,
    CompactionMode::Inline,
    CompactionMode::Manual,
];

/// Port of `db_test.cc` `MultiThreaded`, run for half a second per mode instead of ten. Each thread
/// writes "key.thread.counter" values and checks that any value it reads names a counter the
/// writing thread has already reached.
#[test]
fn multi_threaded() {
    const NUM_THREADS: usize = 4;
    const NUM_KEYS: u64 = 1000;
    for mode in [CompactionMode::Background, CompactionMode::Inline] {
        within(Duration::from_secs(30), move || {
            let db = Arc::new(DB::open("multi_threaded", opts(mode, 100_000)).unwrap());
            let stop = Arc::new(AtomicBool::new(false));
            let counters: Arc<Vec<AtomicU64>> =
                Arc::new((0..NUM_THREADS).map(|_| AtomicU64::new(0)).collect());
            let threads: Vec<_> = (0..NUM_THREADS)
                .map(|id| {
                    let (db, stop, counters) = (db.clone(), stop.clone(), counters.clone());
                    thread::spawn(move || {
                        let mut rnd = 1000 + id as u64;
                        let mut counter = 0u64;
                        while !stop.load(Ordering::Acquire) {
                            counters[id].store(counter, Ordering::Release);
                            rnd = rnd
                                .wrapping_mul(6_364_136_223_846_793_005)
                                .wrapping_add(1_442_695_040_888_963_407);
                            let key = (rnd >> 33) % NUM_KEYS;
                            let kb = format!("{key:016}");
                            if (rnd >> 20) & 1 == 0 {
                                let value = format!("{key}.{id}.{counter:<1000}");
                                db.put(kb.as_bytes(), value.as_bytes()).unwrap();
                            } else if let Some(value) = db.get(kb.as_bytes()) {
                                let value = String::from_utf8(value).unwrap();
                                let mut parts = value.split('.');
                                let k: u64 = parts.next().unwrap().parse().unwrap();
                                let w: usize = parts.next().unwrap().parse().unwrap();
                                let c: u64 = parts.next().unwrap().trim().parse().unwrap();
                                assert_eq!(k, key);
                                assert!(w < NUM_THREADS);
                                assert!(c <= counters[w].load(Ordering::Acquire));
                            }
                            counter += 1;
                        }
                    })
                })
                .collect();
            thread::sleep(Duration::from_millis(500));
            stop.store(true, Ordering::Release);
            for t in threads {
                t.join().unwrap();
            }
        });
    }
}

/// Writers read their own writes back while readers check snapshot repeatability and iterator
/// order, and a maintenance thread flushes, compacts ranges and steps compactions.
fn stress(mode: CompactionMode) {
    const WRITERS: usize = 4;
    const READERS: usize = 4;
    const ITERS: usize = 1000;
    let db = Arc::new(DB::open("stress", opts(mode, 16 * 1024)).unwrap());
    let stop = Arc::new(AtomicBool::new(false));

    let writers: Vec<_> = (0..WRITERS)
        .map(|w| {
            let db = db.clone();
            thread::spawn(move || {
                for i in 1..=ITERS {
                    // Every key belongs to one writer, so a read must return its latest write.
                    let key = format!("w{:02}-k{:03}", w, i % 50);
                    let value = format!("{i:08}");
                    if i % 3 == 0 {
                        let mut batch = WriteBatch::default();
                        batch.put(key.as_bytes(), value.as_bytes());
                        batch.put(format!("w{w:02}-b").as_bytes(), value.as_bytes());
                        db.write(batch, i % 7 == 0).unwrap();
                    } else {
                        db.put(key.as_bytes(), value.as_bytes()).unwrap();
                    }
                    assert_eq!(db.get(key.as_bytes()), Some(value.into_bytes()));
                }
            })
        })
        .collect();

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let (db, stop) = (db.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    if r % 2 == 0 {
                        let snapshot = db.get_snapshot();
                        let key = format!("w{:02}-b", r % WRITERS);
                        let first = db.get_at(&snapshot, key.as_bytes()).unwrap();
                        thread::yield_now();
                        let second = db.get_at(&snapshot, key.as_bytes()).unwrap();
                        assert_eq!(first, second, "snapshot read not repeatable");
                    } else {
                        let mut it = db.new_iter().unwrap();
                        let mut prev: Option<Vec<u8>> = None;
                        while it.next() {
                            let (k, _) = it.current().unwrap();
                            assert!(prev.as_ref().is_none_or(|p| *p < k), "unsorted at {k:?}");
                            prev = Some(k);
                        }
                    }
                }
            })
        })
        .collect();

    let maintenance = {
        let (db, stop) = (db.clone(), stop.clone());
        thread::spawn(move || {
            let mut n = 0;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                match n % 3 {
                    0 => db.flush().unwrap(),
                    1 => db.compact_range(Some(&b"w"[..]), Some(&b"x"[..])).unwrap(),
                    _ => {
                        db.compact_step(Duration::from_millis(1)).unwrap();
                    }
                }
                thread::sleep(Duration::from_millis(2));
            }
        })
    };

    for w in writers {
        w.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.join().unwrap();
    }
    maintenance.join().unwrap();

    for w in 0..WRITERS {
        for k in 0..50 {
            let last = (1..=ITERS).rev().find(|i| i % 50 == k).unwrap();
            let key = format!("w{w:02}-k{k:03}");
            assert_eq!(
                db.get(key.as_bytes()),
                Some(format!("{last:08}").into_bytes()),
                "{key}"
            );
        }
    }
    Arc::try_unwrap(db).ok().unwrap().close().unwrap();
}

#[test]
fn stress_writers_readers_and_maintenance() {
    for mode in ALL_MODES {
        within(Duration::from_secs(60), move || stress(mode));
    }
}

/// Writers commit two-key batches and ordered pairs of puts; under any snapshot both keys of a
/// batch agree, and the later put of a pair is never newer than the earlier one.
fn visibility(mode: CompactionMode) {
    const WRITERS: usize = 4;
    const ITERS: u32 = 400;
    let db = Arc::new(DB::open("visibility", opts(mode, 8 * 1024)).unwrap());
    let stop = Arc::new(AtomicBool::new(false));

    let writers: Vec<_> = (0..WRITERS)
        .map(|w| {
            let db = db.clone();
            thread::spawn(move || {
                for i in 1..=ITERS {
                    let value = format!("{i:08}");
                    let mut batch = WriteBatch::default();
                    batch.put(format!("pair{w}x").as_bytes(), value.as_bytes());
                    batch.put(format!("pair{w}y").as_bytes(), value.as_bytes());
                    db.write(batch, false).unwrap();
                    db.put(format!("ord{w}a").as_bytes(), value.as_bytes())
                        .unwrap();
                    db.put(format!("ord{w}b").as_bytes(), value.as_bytes())
                        .unwrap();
                    // Padding to churn memtables.
                    db.put(format!("pad{}-{:04}", w, i % 200).as_bytes(), &[b'p'; 64])
                        .unwrap();
                }
            })
        })
        .collect();

    let readers: Vec<_> = (0..4)
        .map(|r| {
            let (db, stop) = (db.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let snapshot = db.get_snapshot();
                    let get = |key: String| db.get_at(&snapshot, key.as_bytes()).unwrap();
                    for w in 0..WRITERS {
                        assert_eq!(get(format!("pair{w}x")), get(format!("pair{w}y")));
                        let (ord_a, ord_b) = (get(format!("ord{w}a")), get(format!("ord{w}b")));
                        if ord_b.is_some() {
                            assert!(
                                ord_b <= ord_a,
                                "saw ord{w}b = {ord_b:?} after ord{w}a = {ord_a:?}"
                            );
                        }
                    }
                    if r % 2 == 0 {
                        let mut it = db.new_iter_at(&snapshot).unwrap();
                        let (mut xs, mut ys) = (vec![None; WRITERS], vec![None; WRITERS]);
                        while it.next() {
                            let (k, v) = it.current().unwrap();
                            if let Some(rest) = k.strip_prefix(b"pair") {
                                let w = usize::from(rest[0] - b'0');
                                match rest[1] {
                                    b'x' => xs[w] = Some(v),
                                    _ => ys[w] = Some(v),
                                }
                            }
                        }
                        assert_eq!(xs, ys, "iterator saw a torn batch");
                    }
                }
            })
        })
        .collect();

    let maintenance = {
        let (db, stop) = (db.clone(), stop.clone());
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                db.compact_range(Some(&b"a"[..]), Some(&b"z"[..])).unwrap();
                db.flush().unwrap();
                thread::sleep(Duration::from_millis(2));
            }
        })
    };

    for w in writers {
        w.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.join().unwrap();
    }
    maintenance.join().unwrap();
}

#[test]
fn snapshots_see_atomic_batches_and_ordered_writes() {
    for mode in ALL_MODES {
        within(Duration::from_secs(60), move || visibility(mode));
    }
}
