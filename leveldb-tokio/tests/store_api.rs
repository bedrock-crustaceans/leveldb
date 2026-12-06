use leveldb::engine::Bytes;
use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{
    Db, Error, ErrorKind, FileNum, Options, Property, Result, WriteBatch, WriteOptions,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let path =
            std::env::temp_dir().join(format!("leveldb-store-api-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn options(buffer: usize) -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(buffer)
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

async fn open_dir(path: &Path, options: Options) -> Db {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match Db::open(path, options.clone()).await {
            Ok(db) => return db,
            Err(e) if e.kind() == ErrorKind::Locked && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(e) => panic!("open failed: {e:?}"),
        }
    }
}

fn count_tables(path: &Path) -> usize {
    std::fs::read_dir(path)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".ldb")
        })
        .count()
}

async fn scan(store: &Db) -> Vec<(Vec<u8>, Vec<u8>)> {
    let iter = store.cursor().await.unwrap();
    let mut seen = Vec::new();
    let mut next = iter.seek_to_first().await.unwrap();
    while let Some(entry) = next {
        seen.push((entry.0.to_vec(), entry.1.to_vec()));
        next = iter.advance().await.unwrap();
    }
    seen
}

async fn total_files(store: &Db) -> usize {
    let mut total = 0;
    for level in 0..7 {
        total += store
            .property(Property::NumFilesAtLevel(level))
            .await
            .unwrap()
            .unwrap()
            .parse::<usize>()
            .unwrap();
    }
    total
}

#[tokio::test]
async fn test_store_persists_across_reopens() {
    let dir = Dir::new("persist");
    {
        let store = Db::open(&dir.0, options(1 << 20)).await.unwrap();
        store.put(b"a", b"1").await.unwrap();
        store.put(b"b", b"2").await.unwrap();
        store.delete(b"a").await.unwrap();
        assert_eq!(store.get(b"a").await.unwrap(), None);
        assert_eq!(store.get(b"b").await.unwrap(), Some(b"2".to_vec()));
    }
    let store = open_dir(&dir.0, options(1 << 20)).await;
    assert_eq!(store.get(b"a").await.unwrap(), None);
    assert_eq!(store.get(b"b").await.unwrap(), Some(b"2".to_vec()));
}

#[tokio::test]
async fn test_store_flushes_to_tables_and_reads_them_back_after_a_reopen() {
    let dir = Dir::new("flush");
    let mut model = BTreeMap::new();
    {
        let store = Db::open(&dir.0, options(4096)).await.unwrap();
        for i in 0..600 {
            let value = format!("value-{i}-{}", "x".repeat(50)).into_bytes();
            store.put(key(i), &value).await.unwrap();
            model.insert(key(i), value);
        }
        for i in (0..600).step_by(7) {
            store.delete(key(i)).await.unwrap();
            model.remove(&key(i));
        }
        store.close().await.unwrap();
    }
    assert!(
        count_tables(&dir.0) >= 1,
        "the writes were flushed to tables"
    );

    let store = open_dir(&dir.0, options(4096)).await;
    for i in 0..600 {
        assert_eq!(
            store.get(key(i)).await.unwrap(),
            model.get(&key(i)).cloned(),
            "{i}"
        );
    }
    assert_eq!(scan(&store).await, model.into_iter().collect::<Vec<_>>());
}

#[tokio::test]
async fn test_store_snapshots_and_batches() {
    let dir = Dir::new("snapshot");
    let store = Db::open(&dir.0, options(1 << 20)).await.unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"x", b"1");
    batch.put(b"y", b"1");
    store
        .write_with(batch, WriteOptions::synced())
        .await
        .unwrap();
    let snapshot = store.snapshot().await.unwrap();
    store.put(b"x", b"2").await.unwrap();
    assert_eq!(snapshot.get(b"x").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get(b"x").await.unwrap(), Some(b"2".to_vec()));
    let iter = snapshot.cursor().await.unwrap();
    assert_eq!(
        iter.seek(b"x")
            .await
            .unwrap()
            .map(|(k, v)| (k.to_vec(), v.to_vec())),
        Some((b"x".to_vec(), b"1".to_vec()))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_store_serves_many_tasks() {
    let dir = Dir::new("tasks");
    let store = Db::open(&dir.0, options(8192)).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for t in 0..4 {
        let store = store.clone();
        tasks.spawn(async move {
            for i in 0..200 {
                let k = format!("t{t}-{i:04}").into_bytes();
                store.put(&k, &k).await.unwrap();
                assert_eq!(store.get(&k).await.unwrap(), Some(k.clone()));
            }
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.unwrap();
    }
    for t in 0..4 {
        for i in 0..200 {
            let k = format!("t{t}-{i:04}").into_bytes();
            assert_eq!(store.get(&k).await.unwrap(), Some(k.clone()));
        }
    }
}

#[tokio::test]
async fn test_store_compacts_in_the_background_and_keeps_every_entry() {
    let dir = Dir::new("compaction");
    let mut model = BTreeMap::new();
    let mut state = 5_u32;
    {
        let store = Db::open(&dir.0, options(4096)).await.unwrap();
        for round in 0..6000_u32 {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let i = usize::try_from((state >> 8) % 500).unwrap();
            if (state >> 4).is_multiple_of(6) {
                store.delete(key(i)).await.unwrap();
                model.remove(&key(i));
            } else {
                let value = format!("v{round}-{}", "z".repeat(40)).into_bytes();
                store.put(key(i), &value).await.unwrap();
                model.insert(key(i), value);
            }
        }
        for i in 0..500 {
            assert_eq!(
                store.get(key(i)).await.unwrap(),
                model.get(&key(i)).cloned(),
                "{i}"
            );
        }
        store.close().await.unwrap();
    }
    let tables = count_tables(&dir.0);
    assert!(
        tables < 60,
        "compaction replaced old tables: {tables} remain"
    );

    let store = open_dir(&dir.0, options(4096)).await;
    assert_eq!(scan(&store).await, model.into_iter().collect::<Vec<_>>());
}

#[tokio::test]
async fn test_store_flush_compact_range_and_properties() {
    let dir = Dir::new("manual");
    let store = Db::open(&dir.0, options(1 << 20)).await.unwrap();
    for i in 0..500 {
        store.put(key(i), format!("m{i}").as_bytes()).await.unwrap();
    }
    assert_eq!(
        store.property(Property::NumFilesAtLevel(0)).await.unwrap(),
        Some("0".to_owned())
    );
    store.flush().await.unwrap();
    assert_eq!(total_files(&store).await, 1);
    store.compact_range(None, None).await.unwrap();
    let level0 = store
        .property(Property::NumFilesAtLevel(0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(level0, "0");
    let mut deeper = 0;
    for level in 1..7 {
        deeper += store
            .property(Property::NumFilesAtLevel(level))
            .await
            .unwrap()
            .unwrap()
            .parse::<usize>()
            .unwrap();
    }
    assert!(deeper >= 1);
    assert_eq!(
        store
            .property_raw("leveldb.num-files-at-level<N>")
            .await
            .unwrap(),
        None
    );
    assert_eq!(store.property_raw("nonsense").await.unwrap(), None);
    assert!(
        store
            .property(Property::SsTables)
            .await
            .unwrap()
            .unwrap()
            .contains("level")
    );
    for i in 0..500 {
        assert_eq!(
            store.get(key(i)).await.unwrap(),
            Some(format!("m{i}").into_bytes()),
            "{i}"
        );
    }
    store.close().await.unwrap();

    let store = open_dir(&dir.0, options(1 << 20)).await;
    for i in 0..500 {
        assert_eq!(
            store.get(key(i)).await.unwrap(),
            Some(format!("m{i}").into_bytes()),
            "{i}"
        );
    }
}

#[tokio::test]
async fn test_store_flush_of_an_empty_memtable_returns() {
    let dir = Dir::new("empty-flush");
    let store = Db::open(&dir.0, options(1 << 20)).await.unwrap();
    store.flush().await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    store.flush().await.unwrap();
    store.flush().await.unwrap();
    store.compact_range(Some(b"a"), Some(b"b")).await.unwrap();
    assert_eq!(store.get(b"a").await.unwrap(), Some(b"1".to_vec()));
}

#[tokio::test]
async fn test_store_wait_idle_returns_once_background_work_is_done() {
    let dir = Dir::new("idle");
    let store = Db::open(&dir.0, options(4096)).await.unwrap();
    for i in 0..1500 {
        store.put(key(i % 300), [b'i'; 50]).await.unwrap();
    }
    store.wait_idle().await.unwrap();
    let level0: usize = store
        .property(Property::NumFilesAtLevel(0))
        .await
        .unwrap()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        level0 < 4,
        "level 0 is compacted when the store is idle: {level0}"
    );
    store.wait_idle().await.unwrap();
}

#[tokio::test]
async fn test_destroy_removes_a_closed_database_and_refuses_an_open_one() {
    let dir = Dir::new("destroy");
    {
        let store = Db::open(&dir.0, options(4096)).await.unwrap();
        for i in 0..200 {
            store.put(key(i), [b'd'; 50]).await.unwrap();
        }
        assert!(leveldb_tokio::destroy(&dir.0).await.is_err());
        store.close().await.unwrap();
    }
    leveldb_tokio::destroy(&dir.0).await.unwrap();
    assert!(!dir.0.exists());
    leveldb_tokio::destroy(&dir.0).await.unwrap();
    let no_create = Options::default().create_if_missing(false);
    assert!(Db::open(&dir.0, no_create).await.is_err());
}

#[tokio::test]
async fn test_destroy_keeps_files_that_are_not_the_databases() {
    let dir = Dir::new("destroy-foreign");
    {
        let store = Db::open(&dir.0, options(4096)).await.unwrap();
        store.put(b"a", b"1").await.unwrap();
        store.close().await.unwrap();
    }
    std::fs::write(dir.0.join("notes.txt"), b"mine").unwrap();
    leveldb_tokio::destroy(&dir.0).await.unwrap();
    assert!(dir.0.join("notes.txt").exists());
    assert!(!dir.0.join("CURRENT").exists());
}

#[tokio::test]
async fn test_store_approximate_sizes_track_the_data_under_a_range() {
    let dir = Dir::new("sizes");
    {
        let store = Db::open(&dir.0, options(1 << 20).no_compression())
            .await
            .unwrap();
        for i in 0..2000 {
            store.put(key(i), [b's'; 1000]).await.unwrap();
        }
        store.flush().await.unwrap();
        store.compact_range(None, None).await.unwrap();
        store.close().await.unwrap();
    }
    let store = open_dir(&dir.0, options(1 << 20).no_compression()).await;
    let sizes = store
        .approximate_sizes(&[
            (&key(0), &key(2000)),
            (&key(0), &key(1000)),
            (&key(1000), &key(2000)),
            (&key(500), &key(500)),
            (b"zzz", b"zzzz"),
        ])
        .await
        .unwrap();
    assert!(sizes[0] > 1_500_000, "the whole range: {}", sizes[0]);
    let halves = sizes[1] + sizes[2];
    assert!(
        halves.abs_diff(sizes[0]) < 100_000,
        "the halves add up: {halves} vs {}",
        sizes[0]
    );
    assert!(sizes[1] > 500_000 && sizes[2] > 500_000);
    assert_eq!(sizes[3], 0);
    assert_eq!(sizes[4], 0);
}

#[tokio::test]
async fn test_store_close_flushes_and_releases_the_lock_while_handles_live() {
    let dir = Dir::new("close");
    let store = Db::open(&dir.0, options(1 << 20)).await.unwrap();
    store.put(b"k", b"v").await.unwrap();
    let iter = store.cursor().await.unwrap();
    store.close().await.unwrap();
    assert!(store.get(b"k").await.is_err());
    assert!(iter.seek_to_first().await.is_err());

    let reopened = open_dir(&dir.0, options(1 << 20)).await;
    assert_eq!(reopened.get(b"k").await.unwrap(), Some(b"v".to_vec()));
    assert!(
        count_tables(&dir.0) >= 1,
        "close wrote the memtable to a table"
    );
    drop(store);
    drop(iter);
    assert_eq!(reopened.get(b"k").await.unwrap(), Some(b"v".to_vec()));
}

#[tokio::test]
async fn test_store_entries_stream_every_entry_once() {
    let store = Db::open_in_memory(Options::default()).await.unwrap();
    for i in 0..50 {
        store.put(key(i), key(i)).await.unwrap();
    }
    let mut entries = store.iter();
    let mut count = 0;
    while let Some(entry) = entries.next().await {
        assert_eq!(entry.unwrap().0, key(count));
        count += 1;
    }
    assert_eq!(count, 50);
    assert!(entries.next().await.is_none());
}

#[tokio::test]
async fn test_store_reads_legacy_sst_tables() {
    let dir = Dir::new("sst");
    {
        let store = Db::open(&dir.0, options(4096)).await.unwrap();
        for i in 0..200 {
            store.put(key(i), [b'x'; 50]).await.unwrap();
        }
        store.flush().await.unwrap();
        store.compact_range(None, None).await.unwrap();
        store.close().await.unwrap();
    }
    let mut renamed = 0;
    for entry in std::fs::read_dir(&dir.0).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "ldb") {
            std::fs::rename(&path, path.with_extension("sst")).unwrap();
            renamed += 1;
        }
    }
    assert!(renamed >= 1);
    let store = open_dir(&dir.0, options(4096)).await;
    for i in 0..200 {
        assert_eq!(
            store.get(key(i)).await.unwrap(),
            Some(vec![b'x'; 50]),
            "{i}"
        );
    }
}

#[tokio::test]
async fn test_open_deletes_obsolete_files_only() {
    let io = MemFiles::new();
    {
        let store = Db::open_with(io.clone(), options(1 << 20)).await.unwrap();
        store.put(b"a", b"1").await.unwrap();
        store.flush().await.unwrap();
        store.close().await.unwrap();
    }
    let stale = [
        FileId::Table(FileNum::new(9_000).unwrap()),
        FileId::Log(FileNum::new(9_001).unwrap()),
        FileId::Descriptor(FileNum::new(9_002).unwrap()),
        FileId::Temp(FileNum::new(9_003).unwrap()),
    ];
    let live_before = io.files();
    for file in stale {
        io.write_file(file, b"stale".to_vec());
    }
    let store = Db::open_with(io.clone(), options(1 << 20)).await.unwrap();
    let after = io.files();
    for file in stale {
        assert!(!after.contains_key(&file), "{file:?} was obsolete");
    }
    for file in live_before.keys() {
        if matches!(file, FileId::Table(_) | FileId::Current) {
            assert!(after.contains_key(file), "{file:?} is live");
        }
    }
    assert_eq!(store.get(b"a").await.unwrap(), Some(b"1".to_vec()));
}

mod memio {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailAfter {
        inner: MemFiles,
        appends_left: Arc<AtomicUsize>,
    }

    struct FailHandle {
        inner: <MemFiles as Files>::Handle,
        log: bool,
    }

    impl FailAfter {
        fn wrap(inner: <MemFiles as Files>::Handle, file: FileId) -> FailHandle {
            FailHandle {
                inner,
                log: matches!(file, FileId::Log(_)),
            }
        }
    }

    impl Files for FailAfter {
        type Handle = FailHandle;

        fn lock(&self) -> Result<FailHandle> {
            Ok(FailHandle {
                inner: self.inner.lock()?,
                log: false,
            })
        }

        fn list(&self) -> Result<Vec<FileId>> {
            self.inner.list()
        }

        fn open(&self, file: FileId) -> Result<FailHandle> {
            Ok(FailAfter::wrap(self.inner.open(file)?, file))
        }

        fn create(&self, file: FileId) -> Result<FailHandle> {
            Ok(FailAfter::wrap(self.inner.create(file)?, file))
        }

        fn open_append(&self, file: FileId) -> Result<FailHandle> {
            Ok(FailAfter::wrap(self.inner.open_append(file)?, file))
        }

        fn read_all(&self, file: FileId) -> Result<Bytes> {
            self.inner.read_all(file)
        }

        fn read(&self, handle: &FailHandle, offset: u64, len: usize) -> Result<Bytes> {
            self.inner.read(&handle.inner, offset, len)
        }

        fn append(&self, handle: &FailHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
            if handle.log {
                let left = self.appends_left.load(Ordering::SeqCst);
                if left == 0 {
                    return Err(Error::new(ErrorKind::Io, "injected log failure"));
                }
                self.appends_left.store(left - 1, Ordering::SeqCst);
            }
            self.inner.append(&handle.inner, data)
        }

        fn sync(&self, handle: &FailHandle) -> Result<()> {
            self.inner.sync(&handle.inner)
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

        fn sync_dir(&self) -> Result<()> {
            self.inner.sync_dir()
        }
    }

    #[tokio::test]
    async fn test_store_runs_on_memory_and_survives_a_crash_image() {
        let io = MemFiles::new();
        let store = Db::open_with(io.clone(), options(1 << 20)).await.unwrap();
        for i in 0..50 {
            store.put(key(i), b"durable").await.unwrap();
        }
        let crashed = MemFiles::from_files(io.files());
        let after = Db::open_with(crashed, options(1 << 20)).await.unwrap();
        for i in 0..50 {
            assert_eq!(after.get(key(i)).await.unwrap(), Some(b"durable".to_vec()));
        }
    }

    #[tokio::test]
    async fn test_a_failing_log_latches_the_store_and_earlier_writes_survive() {
        let io = MemFiles::new();
        let appends_left = Arc::new(AtomicUsize::new(5));
        let faulty = FailAfter {
            inner: io.clone(),
            appends_left: appends_left.clone(),
        };
        let store = Db::open_with(faulty, options(1 << 20)).await.unwrap();
        let mut accepted = 0;
        for i in 0..20 {
            match store.put(key(i), b"v").await {
                Ok(()) => accepted += 1,
                Err(_) => break,
            }
        }
        assert_eq!(accepted, 5);
        assert!(store.put(b"later", b"v").await.is_err());
        assert_eq!(store.get(key(0)).await.unwrap(), Some(b"v".to_vec()));
        drop(store);

        let reopened = Db::open_with(MemFiles::from_files(io.files()), options(1 << 20))
            .await
            .unwrap();
        for i in 0..5 {
            assert_eq!(reopened.get(key(i)).await.unwrap(), Some(b"v".to_vec()));
        }
        assert_eq!(reopened.get(key(5)).await.unwrap(), None);
    }
}
