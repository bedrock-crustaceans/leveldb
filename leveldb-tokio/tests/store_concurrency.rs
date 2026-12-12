mod support;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::time::{Duration, Instant};

use leveldb::engine::Bytes;
use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, Result, WriteBatch, WriteOptions};
use support::scratch::SplitMix;
use tokio::task::JoinSet;

type MemHandle = <MemFiles as Files>::Handle;

async fn bounded<T>(secs: u64, fut: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(secs), fut)
        .await
        .unwrap_or_else(|_| panic!("test exceeded {secs}s"))
}

async fn reap(set: &mut JoinSet<()>) {
    while let Some(res) = set.join_next().await {
        res.unwrap();
    }
}

#[derive(Clone, Default)]
struct Flag(Arc<AtomicBool>);

impl Flag {
    fn raise(&self) {
        self.0.store(true, SeqCst);
    }

    fn lower(&self) {
        self.0.store(false, SeqCst);
    }

    fn is_up(&self) -> bool {
        self.0.load(SeqCst)
    }
}

fn buffered(bytes: usize) -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(bytes)
}

async fn fresh_db(bytes: usize) -> Db {
    Db::open_with(MemFiles::new(), buffered(bytes))
        .await
        .unwrap()
}

async fn drain_cursor(db: &Db) {
    let cursor = db.cursor().await.unwrap();
    let mut at = cursor.seek_to_first().await.unwrap();
    while at.is_some() {
        at = cursor.advance().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn open_cursors_never_block_memtable_flushes() {
    bounded(30, async {
        let db = fresh_db(1 << 20).await;
        for n in 0..8 {
            db.put(format!("big{n:02}"), vec![b'v'; 256 * 1024])
                .await
                .unwrap();
        }
        db.flush().await.unwrap();

        let done = Flag::default();
        let mut scanners = JoinSet::new();
        for _ in 0..4 {
            let (db, done) = (db.clone(), done.clone());
            scanners.spawn(async move {
                while !done.is_up() {
                    drain_cursor(&db).await;
                }
            });
        }

        let until = Instant::now() + Duration::from_secs(3);
        let mut n = 0u32;
        while Instant::now() < until {
            db.put(format!("k{n:06}"), b"x").await.unwrap();
            db.flush().await.unwrap();
            n += 1;
        }
        done.raise();
        reap(&mut scanners).await;
    })
    .await;
}

struct TablePanicFiles {
    mem: MemFiles,
    trip: Flag,
}

impl Files for TablePanicFiles {
    type Handle = MemHandle;

    fn lock(&self) -> Result<MemHandle> {
        self.mem.lock()
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.mem.list()
    }

    fn open(&self, file: FileId) -> Result<MemHandle> {
        self.mem.open(file)
    }

    fn create(&self, file: FileId) -> Result<MemHandle> {
        assert!(
            !(matches!(file, FileId::Table(_)) && self.trip.is_up()),
            "injected panic creating {file:?}"
        );
        self.mem.create(file)
    }

    fn open_append(&self, file: FileId) -> Result<MemHandle> {
        self.mem.open_append(file)
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.mem.read_all(file)
    }

    fn read(&self, h: &MemHandle, offset: u64, len: usize) -> Result<Bytes> {
        self.mem.read(h, offset, len)
    }

    fn append(&self, h: &MemHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.mem.append(h, data)
    }

    fn sync(&self, h: &MemHandle) -> Result<()> {
        self.mem.sync(h)
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.mem.rename(from, to)
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.mem.remove(file)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.mem.archive(file)
    }

    fn sync_dir(&self) -> Result<()> {
        self.mem.sync_dir()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_panic_errors_out_callers_and_keeps_acked_writes() {
    bounded(30, async {
        let trip = Flag::default();
        let mem = MemFiles::new();
        let files = TablePanicFiles {
            mem: mem.clone(),
            trip: trip.clone(),
        };
        let db = Db::open_with(files, buffered(8 * 1024)).await.unwrap();
        db.put(b"before", b"panic").await.unwrap();
        trip.raise();

        let name = |n: usize| format!("k{n:06}").into_bytes();
        let mut acked = 0;
        loop {
            assert!(
                acked < 5000,
                "writes kept succeeding after the engine panicked"
            );
            if db.put(name(acked), [b'v'; 100]).await.is_err() {
                break;
            }
            acked += 1;
        }

        assert!(db.put(b"after", b"panic").await.is_err());
        assert!(db.flush().await.is_err());
        assert!(db.compact_range(Some(b"a"), Some(b"z")).await.is_err());
        drop(db);

        trip.lower();
        let db = loop {
            match Db::open_with(mem.clone(), buffered(8 * 1024)).await {
                Err(e) if e.kind() == ErrorKind::Locked => {
                    mem.unlock();
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                res => break res.unwrap(),
            }
        };
        assert_eq!(db.get(b"before").await.unwrap(), Some(b"panic".to_vec()));
        for n in 0..acked {
            assert!(
                db.get(name(n)).await.unwrap().is_some(),
                "acked put {n} lost"
            );
        }
    })
    .await;
}

fn parse_tagged(raw: Vec<u8>) -> (u64, usize, u64) {
    let text = String::from_utf8(raw).unwrap();
    let mut fields = text.split('.');
    let key = fields.next().unwrap().parse().unwrap();
    let worker = fields.next().unwrap().parse().unwrap();
    let seq = fields.next().unwrap().trim().parse().unwrap();
    (key, worker, seq)
}

#[tokio::test(flavor = "multi_thread")]
async fn mixed_readers_and_writers_only_observe_published_values() {
    const WORKERS: usize = 4;
    const KEYSPACE: usize = 1000;
    bounded(30, async {
        let db = fresh_db(100_000).await;
        let done = Flag::default();
        let published: Arc<Vec<AtomicU64>> =
            Arc::new((0..WORKERS).map(|_| AtomicU64::new(0)).collect());
        let mut pool = JoinSet::new();
        for worker in 0..WORKERS {
            let (db, done, published) = (db.clone(), done.clone(), published.clone());
            pool.spawn(async move {
                let mut rng = SplitMix::new(1000 + worker as u64);
                let mut seq = 0u64;
                while !done.is_up() {
                    published[worker].store(seq, Release);
                    let key = rng.below(KEYSPACE);
                    let key_bytes = format!("{key:016}");
                    if rng.below(2) == 0 {
                        let value = format!("{key}.{worker}.{seq:<1000}");
                        db.put(key_bytes.as_bytes(), value.as_bytes())
                            .await
                            .unwrap();
                    } else if let Some(raw) = db.get(key_bytes.as_bytes()).await.unwrap() {
                        let (k, w, s) = parse_tagged(raw);
                        assert_eq!(k, key as u64);
                        assert!(w < WORKERS);
                        assert!(s <= published[w].load(Acquire));
                    }
                    seq += 1;
                }
            });
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        done.raise();
        reap(&mut pool).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn writers_readers_and_maintenance_run_together() {
    const WRITERS: usize = 4;
    const READERS: usize = 4;
    const ROUNDS: usize = 1000;
    const SLOTS: usize = 50;
    bounded(60, async {
        let db = fresh_db(16 * 1024).await;
        let done = Flag::default();

        let mut writers = JoinSet::new();
        for w in 0..WRITERS {
            let db = db.clone();
            writers.spawn(async move {
                let marker = format!("w{w:02}-b");
                for round in 1..=ROUNDS {
                    let key = format!("w{w:02}-k{:03}", round % SLOTS);
                    let value = format!("{round:08}");
                    if round % 3 == 0 {
                        let mut wb = WriteBatch::default();
                        wb.put(key.as_bytes(), value.as_bytes());
                        wb.put(marker.as_bytes(), value.as_bytes());
                        let opts = WriteOptions::default().sync(round % 7 == 0);
                        db.write_with(wb, opts).await.unwrap();
                    } else {
                        db.put(key.as_bytes(), value.as_bytes()).await.unwrap();
                    }
                    let read_back = db.get(key.as_bytes()).await.unwrap();
                    assert_eq!(read_back, Some(value.into_bytes()));
                }
            });
        }

        let mut others = JoinSet::new();
        for r in 0..READERS {
            let (db, done) = (db.clone(), done.clone());
            others.spawn(async move {
                while !done.is_up() {
                    if r % 2 == 0 {
                        let snap = db.snapshot().await.unwrap();
                        let marker = format!("w{:02}-b", r % WRITERS);
                        let first = snap.get(marker.as_bytes()).await.unwrap();
                        tokio::task::yield_now().await;
                        let second = snap.get(marker.as_bytes()).await.unwrap();
                        assert_eq!(first, second, "snapshot read changed");
                    } else {
                        let cursor = db.cursor().await.unwrap();
                        let mut last: Option<Vec<u8>> = None;
                        let mut at = cursor.seek_to_first().await.unwrap();
                        while let Some((k, _)) = at {
                            assert!(
                                last.as_deref().is_none_or(|p| p < &k[..]),
                                "unsorted at {k:?}"
                            );
                            last = Some(k.to_vec());
                            at = cursor.advance().await.unwrap();
                        }
                    }
                }
            });
        }

        let (maint_db, maint_done) = (db.clone(), done.clone());
        others.spawn(async move {
            let mut tick = 0;
            while !maint_done.is_up() {
                tick += 1;
                match tick % 3 {
                    0 => maint_db.flush().await.unwrap(),
                    1 => maint_db
                        .compact_range(Some(b"w"), Some(b"x"))
                        .await
                        .unwrap(),
                    _ => maint_db.wait_idle().await.unwrap(),
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        });

        reap(&mut writers).await;
        done.raise();
        reap(&mut others).await;

        for w in 0..WRITERS {
            for slot in 0..SLOTS {
                let last_round = (1..=ROUNDS).rev().find(|r| r % SLOTS == slot).unwrap();
                let key = format!("w{w:02}-k{slot:03}");
                let expected = format!("{last_round:08}").into_bytes();
                assert_eq!(
                    db.get(key.as_bytes()).await.unwrap(),
                    Some(expected),
                    "{key}"
                );
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshots_observe_batches_atomically_and_writes_in_order() {
    const WRITERS: usize = 4;
    const ROUNDS: u32 = 400;
    bounded(60, async {
        let db = fresh_db(8 * 1024).await;
        let done = Flag::default();

        let mut writers = JoinSet::new();
        for w in 0..WRITERS {
            let db = db.clone();
            writers.spawn(async move {
                for round in 1..=ROUNDS {
                    let value = format!("{round:08}");
                    let mut pair = WriteBatch::default();
                    pair.put(format!("pair{w}x").as_bytes(), value.as_bytes());
                    pair.put(format!("pair{w}y").as_bytes(), value.as_bytes());
                    db.write(pair).await.unwrap();
                    for suffix in ["a", "b"] {
                        db.put(format!("ord{w}{suffix}"), value.as_bytes())
                            .await
                            .unwrap();
                    }
                    db.put(format!("pad{w}-{:04}", round % 200), [b'p'; 64])
                        .await
                        .unwrap();
                }
            });
        }

        let mut watchers = JoinSet::new();
        for r in 0..4 {
            let (db, done) = (db.clone(), done.clone());
            watchers.spawn(async move {
                while !done.is_up() {
                    let snap = db.snapshot().await.unwrap();
                    for w in 0..WRITERS {
                        let x = snap.get(format!("pair{w}x")).await.unwrap();
                        let y = snap.get(format!("pair{w}y")).await.unwrap();
                        assert_eq!(x, y);
                        let first = snap.get(format!("ord{w}a")).await.unwrap();
                        let second = snap.get(format!("ord{w}b")).await.unwrap();
                        if second.is_some() {
                            assert!(
                                second <= first,
                                "ord{w}b {second:?} ran ahead of ord{w}a {first:?}"
                            );
                        }
                    }
                    if r % 2 == 0 {
                        let cursor = snap.cursor().await.unwrap();
                        let mut xs = vec![None; WRITERS];
                        let mut ys = vec![None; WRITERS];
                        let mut at = cursor.seek_to_first().await.unwrap();
                        while let Some((k, v)) = at {
                            if let Some(rest) = k.strip_prefix(b"pair") {
                                let w = usize::from(rest[0] - b'0');
                                let side = if rest[1] == b'x' { &mut xs } else { &mut ys };
                                side[w] = Some(v);
                            }
                            at = cursor.advance().await.unwrap();
                        }
                        assert_eq!(xs, ys, "scan observed half of a batch");
                    }
                }
            });
        }

        let (churn_db, churn_done) = (db.clone(), done.clone());
        watchers.spawn(async move {
            while !churn_done.is_up() {
                churn_db
                    .compact_range(Some(b"a"), Some(b"z"))
                    .await
                    .unwrap();
                churn_db.flush().await.unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        });

        reap(&mut writers).await;
        done.raise();
        reap(&mut watchers).await;
    })
    .await;
}
