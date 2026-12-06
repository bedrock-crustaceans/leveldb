use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(16 * 1024)
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

fn value(i: usize) -> Vec<u8> {
    format!("value{i:08}-{}", "v".repeat(120)).into_bytes()
}

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

async fn contents(db: &Db) -> Vec<(Vec<u8>, Vec<u8>)> {
    let iter = db.cursor().await.unwrap();
    let mut out = Vec::new();
    let mut entry = iter.seek_to_first().await.unwrap();
    while let Some(e) = entry {
        out.push((e.0.to_vec(), e.1.to_vec()));
        entry = iter.advance().await.unwrap();
    }
    out
}

async fn run_workload(db: &Db, rounds: usize) -> Model {
    let mut model = Model::new();
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for round in 0..rounds {
        let random = xorshift(&mut state);
        let k = key(usize::try_from(random % 4000).unwrap());
        if (random >> 40).is_multiple_of(5) {
            db.delete(&k).await.unwrap();
            model.remove(&k);
        } else {
            let v = value(round);
            db.put(&k, &v).await.unwrap();
            model.insert(k, v);
        }
        if round % 211 == 0 {
            let probe = key(usize::try_from(xorshift(&mut state) % 4000).unwrap());
            assert_eq!(db.get(&probe).await.unwrap().as_ref(), model.get(&probe));
        }
    }
    db.wait_idle().await.unwrap();
    model
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_write_heavy_workload_gives_the_contents_of_a_model() {
    let db = Db::open_with(MemFiles::new(), options()).await.unwrap();
    let model = run_workload(&db, 20_000).await;
    let entries = contents(&db).await;
    assert_eq!(entries, model.into_iter().collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_requests_stay_answerable_while_blocking_jobs_run() {
    const KEYS: usize = 30_000;
    let db = Db::open_with(MemFiles::new(), options()).await.unwrap();
    let published = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let mut readers = Vec::new();
    for reader in 0..2_u64 {
        let (db, published, finished, reads) = (
            db.clone(),
            published.clone(),
            finished.clone(),
            reads.clone(),
        );
        readers.push(tokio::spawn(async move {
            let mut state = 0xDEAD_BEEF_u64 + reader;
            while !finished.load(Ordering::Acquire) {
                let upto = published.load(Ordering::Acquire);
                if upto == 0 {
                    tokio::task::yield_now().await;
                    continue;
                }
                let i = usize::try_from(xorshift(&mut state) % upto as u64).unwrap();
                assert_eq!(db.get(key(i)).await.unwrap(), Some(value(i)), "key {i}");
                reads.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for i in 0..KEYS {
        db.put(key(i), value(i)).await.unwrap();
        if i % 256 == 255 {
            published.store(i + 1, Ordering::Release);
        }
    }
    finished.store(true, Ordering::Release);
    for reader in readers {
        reader.await.unwrap();
    }
    assert!(reads.load(Ordering::Relaxed) > 0);
    db.wait_idle().await.unwrap();
    let entries = contents(&db).await;
    assert_eq!(entries.len(), KEYS);
    assert!(
        entries
            .iter()
            .enumerate()
            .all(|(i, e)| *e == (key(i), value(i)))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_close_and_drop_with_jobs_in_flight_neither_hang_nor_lose_answered_writes() {
    let outcome = tokio::time::timeout(Duration::from_secs(60), async {
        let io = MemFiles::new();
        let db = Db::open_with(io.clone(), options()).await.unwrap();
        let mut writes = Vec::new();
        for i in 0..20_000 {
            let db = db.clone();
            writes.push(tokio::spawn(async move { db.put(key(i), value(i)).await }));
        }
        db.close().await.unwrap();
        let mut answered = Vec::new();
        for write in writes {
            answered.push(write.await.unwrap().is_ok());
        }
        drop(db);

        let reopened = Db::open_with(io, options()).await.unwrap();
        for (i, ok) in answered.iter().enumerate() {
            if *ok {
                assert_eq!(
                    reopened.get(key(i)).await.unwrap(),
                    Some(value(i)),
                    "key {i}"
                );
            }
        }

        let busy = Db::open_in_memory(options()).await.unwrap();
        for i in 0..30_000 {
            busy.put(key(i % 5000), value(i)).await.unwrap();
        }
        let compaction = busy.clone();
        let task = tokio::spawn(async move { compaction.compact_range(None, None).await });
        drop(busy);
        task.abort();
    })
    .await;
    assert!(outcome.is_ok(), "the work hung");
}

struct PanickingCompressor;

impl leveldb_tokio::Compressor for PanickingCompressor {
    fn id(&self) -> std::num::NonZeroU8 {
        std::num::NonZeroU8::new(77).unwrap()
    }

    fn encode(&self, _block: &[u8]) -> leveldb_tokio::Result<Vec<u8>> {
        panic!("the compressor panics")
    }

    fn decode(&self, block: &[u8], _limit: usize) -> leveldb_tokio::Result<Vec<u8>> {
        Ok(block.to_vec())
    }
}

async fn assert_a_panicking_job_fails_the_database() {
    let outcome = tokio::time::timeout(Duration::from_secs(60), async {
        let options = options().compressor(PanickingCompressor);
        let db = Db::open_in_memory(options).await.unwrap();
        let mut failed = false;
        for i in 0..20_000 {
            if db.put(key(i), value(i)).await.is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed, "no write reported the failed job");
        assert!(db.flush().await.is_err());
    })
    .await;
    assert!(outcome.is_ok(), "a panicking job hung the database");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_panicking_job_fails_the_database_instead_of_hanging_it() {
    assert_a_panicking_job_fails_the_database().await;
}

static STALLED: AtomicBool = AtomicBool::new(false);
static RELEASED: AtomicBool = AtomicBool::new(false);

struct StallingCompressor;

impl leveldb_tokio::Compressor for StallingCompressor {
    fn id(&self) -> std::num::NonZeroU8 {
        std::num::NonZeroU8::new(78).unwrap()
    }

    fn encode(&self, block: &[u8]) -> leveldb_tokio::Result<Vec<u8>> {
        STALLED.store(true, Ordering::Release);
        let started = std::time::Instant::now();
        while !RELEASED.load(Ordering::Acquire) && started.elapsed() < Duration::from_secs(30) {
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(block.to_vec())
    }

    fn decode(&self, block: &[u8], _limit: usize) -> leveldb_tokio::Result<Vec<u8>> {
        Ok(block.to_vec())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_dropping_the_last_handle_releases_the_lock_while_a_job_runs() {
    let dir = std::env::temp_dir().join(format!("leveldb-tokio-drop-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let options = options().compressor(StallingCompressor);
    let db = Db::open(&dir, options.clone()).await.unwrap();
    let feeder = db.clone();
    let writes = tokio::spawn(async move {
        for i in 0..20_000 {
            if feeder.put(key(i), value(i)).await.is_err() {
                break;
            }
        }
    });
    let started = std::time::Instant::now();
    while !STALLED.load(Ordering::Acquire) {
        assert!(started.elapsed() < Duration::from_secs(30), "no job ran");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    drop(db);
    writes.abort();
    let _ = writes.await;

    let reopened = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match Db::open(&dir, self::options()).await {
                Ok(db) => break db,
                Err(status) => {
                    assert_eq!(status.kind(), leveldb_tokio::ErrorKind::Locked);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
    })
    .await;
    RELEASED.store(true, Ordering::Release);
    assert!(reopened.is_ok(), "the lock stayed held while a job ran");
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}
