//! Concurrency tests: flush and iterator interplay, panics in file operations, the `db_test.cc`
//! `MultiThreaded` port and bounded stress runs of writers, readers, snapshots and compactions.
//! Every scenario runs under `within`, so a hang fails the test instead of blocking the suite.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, Result, WriteBatch, WriteOptions};
use tokio::task::JoinSet;

async fn within<T>(limit: Duration, future: impl Future<Output = T>) -> T {
    tokio::time::timeout(limit, future)
        .await
        .unwrap_or_else(|_| panic!("hung for {limit:?}"))
}

async fn join_all(tasks: &mut JoinSet<()>) {
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }
}

fn options(write_buffer_size: usize) -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(write_buffer_size)
}

async fn open(write_buffer_size: usize) -> Db {
    Db::open_with(MemFiles::new(), options(write_buffer_size))
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn iterators_do_not_deadlock_memtable_flush() {
    within(Duration::from_secs(30), async {
        let store = open(1 << 20).await;
        let big = vec![b'v'; 256 * 1024];
        for i in 0..8 {
            store
                .put(format!("big{i:02}").as_bytes(), &big)
                .await
                .unwrap();
        }
        store.flush().await.unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let mut readers = JoinSet::new();
        for _ in 0..4 {
            let (store, stop) = (store.clone(), stop.clone());
            readers.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    let it = store.cursor().await.unwrap();
                    let mut entry = it.seek_to_first().await.unwrap();
                    while entry.is_some() {
                        entry = it.advance().await.unwrap();
                    }
                }
            });
        }

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut i = 0u32;
        while Instant::now() < deadline {
            store
                .put(format!("k{i:06}").as_bytes(), b"x")
                .await
                .unwrap();
            store.flush().await.unwrap();
            i += 1;
        }
        stop.store(true, Ordering::Relaxed);
        join_all(&mut readers).await;
    })
    .await;
}

struct PanicOnTableFiles {
    inner: MemFiles,
    armed: Arc<AtomicBool>,
}

impl Files for PanicOnTableFiles {
    type Handle = <MemFiles as Files>::Handle;

    fn lock(&self) -> Result<Self::Handle> {
        self.inner.lock()
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.inner.list()
    }

    fn open(&self, file: FileId) -> Result<Self::Handle> {
        self.inner.open(file)
    }

    fn create(&self, file: FileId) -> Result<Self::Handle> {
        if matches!(file, FileId::Table(_)) {
            assert!(
                !self.armed.load(Ordering::SeqCst),
                "injected panic creating {file:?}"
            );
        }
        self.inner.create(file)
    }

    fn open_append(&self, file: FileId) -> Result<Self::Handle> {
        self.inner.open_append(file)
    }

    fn read_all(&self, file: FileId) -> Result<Vec<u8>> {
        self.inner.read_all(file)
    }

    fn read(&self, handle: &Self::Handle, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.inner.read(handle, offset, len)
    }

    fn append(&self, handle: &Self::Handle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.inner.append(handle, data)
    }

    fn sync(&self, handle: &Self::Handle) -> Result<()> {
        self.inner.sync(handle)
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.inner.remove(file)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.inner.archive(file)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn store_thread_panic_fails_callers_instead_of_hanging() {
    within(Duration::from_secs(30), async {
        let armed = Arc::new(AtomicBool::new(false));
        let io = MemFiles::new();
        let store = Db::open_with(
            PanicOnTableFiles {
                inner: io.clone(),
                armed: armed.clone(),
            },
            options(8 * 1024),
        )
        .await
        .unwrap();
        store.put(b"before", b"panic").await.unwrap();
        armed.store(true, Ordering::SeqCst);

        let key = |i: usize| format!("k{i:06}").into_bytes();
        let mut acked = None;
        for i in 0..5000 {
            if store.put(key(i), [b'v'; 100]).await.is_err() {
                acked = Some(i);
                break;
            }
        }
        let acked = acked.expect("writes kept succeeding after the store panicked");

        assert!(store.put(b"after", b"panic").await.is_err());
        assert!(store.flush().await.is_err());
        assert!(store.compact_range(Some(b"a"), Some(b"z")).await.is_err());
        drop(store);

        armed.store(false, Ordering::SeqCst);
        let store = loop {
            match Db::open_with(io.clone(), options(8 * 1024)).await {
                Err(e) if e.kind() == ErrorKind::Locked => {
                    io.unlock();
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                other => break other.unwrap(),
            }
        };
        assert_eq!(store.get(b"before").await.unwrap(), Some(b"panic".to_vec()));
        for i in 0..acked {
            assert!(
                store.get(key(i)).await.unwrap().is_some(),
                "acknowledged put {i} lost"
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_threaded() {
    const NUM_THREADS: usize = 4;
    const NUM_KEYS: u64 = 1000;
    within(Duration::from_secs(30), async {
        let store = open(100_000).await;
        let stop = Arc::new(AtomicBool::new(false));
        let counters: Arc<Vec<AtomicU64>> =
            Arc::new((0..NUM_THREADS).map(|_| AtomicU64::new(0)).collect());
        let mut tasks = JoinSet::new();
        for id in 0..NUM_THREADS {
            let (store, stop, counters) = (store.clone(), stop.clone(), counters.clone());
            tasks.spawn(async move {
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
                        store.put(kb.as_bytes(), value.as_bytes()).await.unwrap();
                    } else if let Some(value) = store.get(kb.as_bytes()).await.unwrap() {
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
            });
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        stop.store(true, Ordering::Release);
        join_all(&mut tasks).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stress_writers_readers_and_maintenance() {
    const WRITERS: usize = 4;
    const READERS: usize = 4;
    const ITERS: usize = 1000;
    within(Duration::from_secs(60), async {
        let store = open(16 * 1024).await;
        let stop = Arc::new(AtomicBool::new(false));

        let mut writers = JoinSet::new();
        for w in 0..WRITERS {
            let store = store.clone();
            writers.spawn(async move {
                for i in 1..=ITERS {
                    let key = format!("w{:02}-k{:03}", w, i % 50);
                    let value = format!("{i:08}");
                    if i % 3 == 0 {
                        let mut batch = WriteBatch::default();
                        batch.put(key.as_bytes(), value.as_bytes());
                        batch.put(format!("w{w:02}-b").as_bytes(), value.as_bytes());
                        let sync = WriteOptions { sync: i % 7 == 0 };
                        store.write_with(batch, sync).await.unwrap();
                    } else {
                        store.put(key.as_bytes(), value.as_bytes()).await.unwrap();
                    }
                    assert_eq!(
                        store.get(key.as_bytes()).await.unwrap(),
                        Some(value.into_bytes())
                    );
                }
            });
        }

        let mut background = JoinSet::new();
        for r in 0..READERS {
            let (store, stop) = (store.clone(), stop.clone());
            background.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    if r % 2 == 0 {
                        let snapshot = store.snapshot().await.unwrap();
                        let key = format!("w{:02}-b", r % WRITERS);
                        let first = snapshot.get(key.as_bytes()).await.unwrap();
                        tokio::task::yield_now().await;
                        let second = snapshot.get(key.as_bytes()).await.unwrap();
                        assert_eq!(first, second, "snapshot read not repeatable");
                    } else {
                        let it = store.cursor().await.unwrap();
                        let mut prev: Option<Vec<u8>> = None;
                        let mut entry = it.seek_to_first().await.unwrap();
                        while let Some((k, _)) = entry {
                            assert!(prev.as_ref().is_none_or(|p| *p < k), "unsorted at {k:?}");
                            prev = Some(k);
                            entry = it.advance().await.unwrap();
                        }
                    }
                }
            });
        }

        {
            let (store, stop) = (store.clone(), stop.clone());
            background.spawn(async move {
                let mut n = 0;
                while !stop.load(Ordering::Relaxed) {
                    n += 1;
                    match n % 3 {
                        0 => store.flush().await.unwrap(),
                        1 => store
                            .compact_range(Some(&b"w"[..]), Some(&b"x"[..]))
                            .await
                            .unwrap(),
                        _ => store.wait_idle().await.unwrap(),
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            });
        }

        join_all(&mut writers).await;
        stop.store(true, Ordering::Relaxed);
        join_all(&mut background).await;

        for w in 0..WRITERS {
            for k in 0..50 {
                let last = (1..=ITERS).rev().find(|i| i % 50 == k).unwrap();
                let key = format!("w{w:02}-k{k:03}");
                assert_eq!(
                    store.get(key.as_bytes()).await.unwrap(),
                    Some(format!("{last:08}").into_bytes()),
                    "{key}"
                );
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshots_see_atomic_batches_and_ordered_writes() {
    const WRITERS: usize = 4;
    const ITERS: u32 = 400;
    within(Duration::from_secs(60), async {
        let store = open(8 * 1024).await;
        let stop = Arc::new(AtomicBool::new(false));

        let mut writers = JoinSet::new();
        for w in 0..WRITERS {
            let store = store.clone();
            writers.spawn(async move {
                for i in 1..=ITERS {
                    let value = format!("{i:08}");
                    let mut batch = WriteBatch::default();
                    batch.put(format!("pair{w}x").as_bytes(), value.as_bytes());
                    batch.put(format!("pair{w}y").as_bytes(), value.as_bytes());
                    store.write(batch).await.unwrap();
                    store
                        .put(format!("ord{w}a").as_bytes(), value.as_bytes())
                        .await
                        .unwrap();
                    store
                        .put(format!("ord{w}b").as_bytes(), value.as_bytes())
                        .await
                        .unwrap();
                    store
                        .put(format!("pad{}-{:04}", w, i % 200).as_bytes(), [b'p'; 64])
                        .await
                        .unwrap();
                }
            });
        }

        let mut background = JoinSet::new();
        for r in 0..4 {
            let (store, stop) = (store.clone(), stop.clone());
            background.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    let snapshot = store.snapshot().await.unwrap();
                    for w in 0..WRITERS {
                        let pair_x = snapshot.get(format!("pair{w}x")).await.unwrap();
                        let pair_y = snapshot.get(format!("pair{w}y")).await.unwrap();
                        assert_eq!(pair_x, pair_y);
                        let ord_a = snapshot.get(format!("ord{w}a")).await.unwrap();
                        let ord_b = snapshot.get(format!("ord{w}b")).await.unwrap();
                        if ord_b.is_some() {
                            assert!(
                                ord_b <= ord_a,
                                "saw ord{w}b = {ord_b:?} after ord{w}a = {ord_a:?}"
                            );
                        }
                    }
                    if r % 2 == 0 {
                        let it = snapshot.cursor().await.unwrap();
                        let (mut xs, mut ys) = (vec![None; WRITERS], vec![None; WRITERS]);
                        let mut entry = it.seek_to_first().await.unwrap();
                        while let Some((k, v)) = entry {
                            if let Some(rest) = k.strip_prefix(b"pair") {
                                let w = usize::from(rest[0] - b'0');
                                match rest[1] {
                                    b'x' => xs[w] = Some(v),
                                    _ => ys[w] = Some(v),
                                }
                            }
                            entry = it.advance().await.unwrap();
                        }
                        assert_eq!(xs, ys, "iterator saw a torn batch");
                    }
                }
            });
        }

        {
            let (store, stop) = (store.clone(), stop.clone());
            background.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    store
                        .compact_range(Some(&b"a"[..]), Some(&b"z"[..]))
                        .await
                        .unwrap();
                    store.flush().await.unwrap();
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            });
        }

        join_all(&mut writers).await;
        stop.store(true, Ordering::Relaxed);
        join_all(&mut background).await;
    })
    .await;
}
