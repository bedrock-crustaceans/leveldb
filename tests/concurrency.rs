//! Concurrency regressions: lock-order deadlocks and background-thread failures. Every scenario
//! runs under `within`, so a hang fails the test instead of blocking the suite.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use rusty_leveldb::{in_memory, CompactionMode, LdbIterator, Options, DB};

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
