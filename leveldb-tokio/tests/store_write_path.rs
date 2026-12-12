mod support;

use leveldb::engine::Bytes;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, Result, WriteBatch, WriteOptions};
use support::special_io::{Faults, SpecialIo};
use tokio::task::JoinSet;

fn options() -> Options {
    Options::default().create_if_missing(true)
}

async fn reopen(files: impl Files + Clone, options: Options) -> Db {
    loop {
        match Db::open_with(files.clone(), options.clone()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => return other.unwrap(),
        }
    }
}

fn wal_size(io: &MemFiles) -> usize {
    io.files()
        .iter()
        .filter(|(id, _)| matches!(id, FileId::Log(_)))
        .map(|(_, data)| data.len())
        .sum()
}

fn special() -> (MemFiles, SpecialIo, Arc<Faults>) {
    let mem = MemFiles::new();
    let (io, faults) = SpecialIo::new(mem.clone());
    (mem, io, faults)
}

#[derive(Clone)]
struct TearFiles {
    base: MemFiles,
    tear_next_wal_append: Arc<AtomicBool>,
}

struct TearHandle {
    inner: <MemFiles as Files>::Handle,
    file: Option<FileId>,
}

impl TearFiles {
    fn wrap(inner: <MemFiles as Files>::Handle, file: FileId) -> TearHandle {
        TearHandle {
            inner,
            file: Some(file),
        }
    }
}

impl Files for TearFiles {
    type Handle = TearHandle;

    fn lock(&self) -> Result<TearHandle> {
        Ok(TearHandle {
            inner: self.base.lock()?,
            file: None,
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.base.list()
    }

    fn open(&self, file: FileId) -> Result<TearHandle> {
        Ok(TearFiles::wrap(self.base.open(file)?, file))
    }

    fn create(&self, file: FileId) -> Result<TearHandle> {
        Ok(TearFiles::wrap(self.base.create(file)?, file))
    }

    fn open_append(&self, file: FileId) -> Result<TearHandle> {
        Ok(TearFiles::wrap(self.base.open_append(file)?, file))
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.base.read_all(file)
    }

    fn read(&self, handle: &TearHandle, offset: u64, len: usize) -> Result<Bytes> {
        self.base.read(&handle.inner, offset, len)
    }

    fn append(&self, handle: &TearHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        if matches!(handle.file, Some(FileId::Log(_)))
            && self.tear_next_wal_append.swap(false, Ordering::SeqCst)
        {
            self.base
                .append(&handle.inner, data[..data.len() / 2].to_vec())?;
            return Err(leveldb_tokio::Error::new(
                ErrorKind::Io,
                "injected: torn WAL write",
            ));
        }
        self.base.append(&handle.inner, data)
    }

    fn sync(&self, handle: &TearHandle) -> Result<()> {
        self.base.sync(&handle.inner)
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.base.rename(from, to)
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.base.remove(file)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.base.archive(file)
    }

    fn sync_dir(&self) -> Result<()> {
        self.base.sync_dir()
    }
}

fn tear_files() -> (MemFiles, TearFiles, Arc<AtomicBool>) {
    let mem = MemFiles::new();
    let tear = Arc::new(AtomicBool::new(false));
    let io = TearFiles {
        base: mem.clone(),
        tear_next_wal_append: tear.clone(),
    };
    (mem, io, tear)
}

#[tokio::test]
async fn test_appended_batch_writes_both_batches_in_order() {
    let mut head = WriteBatch::new();
    head.put(b"k", b"from a");
    head.put(b"only_a", b"1");
    let mut tail = WriteBatch::new();
    tail.put(b"k", b"from b");
    tail.delete(b"only_a");
    tail.put(b"only_b", b"2");

    let header_only = WriteBatch::new().approximate_size();
    let merged_size = head.approximate_size() + tail.approximate_size() - header_only;
    head.append(&tail);
    assert_eq!(head.count(), 5);
    assert_eq!(head.approximate_size(), merged_size);
    assert_eq!(tail.count(), 3, "append must not consume its argument");

    let store = Db::open_with(MemFiles::new(), options()).await.unwrap();
    store.write(head).await.unwrap();
    assert_eq!(store.get(b"k").await.unwrap(), Some(b"from b".to_vec()));
    assert_eq!(store.get(b"only_a").await.unwrap(), None);
    assert_eq!(store.get(b"only_b").await.unwrap(), Some(b"2".to_vec()));
}

#[tokio::test]
async fn test_non_sync_write_reaches_the_wal_file() {
    let io = MemFiles::new();
    let store = Db::open_with(io.clone(), options()).await.unwrap();
    let before = wal_size(&io);
    store.put(b"k", b"v").await.unwrap();
    assert!(wal_size(&io) > before);
}

#[tokio::test]
async fn test_failed_sync_write_latches_and_drop_releases_the_lock() {
    let (mem, io, faults) = special();
    let store = Db::open_with(io, options()).await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    faults.fail_data_sync.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::default();
    batch.put(b"b", b"2");
    assert!(
        store
            .write_with(batch, WriteOptions::synced())
            .await
            .is_err()
    );
    assert!(store.put(b"c", b"3").await.is_err());
    drop(store);

    let reopened = reopen(mem, options()).await;
    assert_eq!(reopened.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(reopened.get(b"c").await.unwrap(), None);
}

#[tokio::test]
async fn test_dropping_the_last_handle_releases_the_lock_for_a_reopen() {
    let io = MemFiles::new();
    let store = Db::open_with(io.clone(), options()).await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    assert!(Db::open_with(io.clone(), options()).await.is_err());
    let clone = store.clone();
    drop(store);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(Db::open_with(io.clone(), options()).await.is_err());
    drop(clone);

    let reopened = reopen(io, options()).await;
    assert_eq!(reopened.get(b"a").await.unwrap(), Some(b"1".to_vec()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_crash_image_during_concurrent_writers_keeps_acknowledged_writes() {
    for round in 0..20 {
        let io = MemFiles::new();
        let opts = options().write_buffer_size(2048);
        let store = Db::open_with(io.clone(), opts.clone()).await.unwrap();
        let acked: Arc<Vec<AtomicUsize>> = Arc::new((0..4).map(|_| AtomicUsize::new(0)).collect());
        let mut writers = JoinSet::new();
        for t in 0..4 {
            let store = store.clone();
            let acked = acked.clone();
            writers.spawn(async move {
                for i in 0..400 {
                    let k = format!("t{t}-{i:05}");
                    if store.put(k.as_bytes(), [b'v'; 100]).await.is_err() {
                        break;
                    }
                    acked[t].store(i + 1, Ordering::SeqCst);
                }
            });
        }

        tokio::time::sleep(Duration::from_micros(200 * round)).await;
        let acked_before_image: Vec<usize> =
            acked.iter().map(|n| n.load(Ordering::SeqCst)).collect();
        let image = MemFiles::from_files(io.files());
        while let Some(done) = writers.join_next().await {
            done.unwrap();
        }
        drop(store);

        let crashed = Db::open_with(image, opts.clone()).await.unwrap();
        for (t, count) in acked_before_image.iter().enumerate() {
            for i in 0..*count {
                let k = format!("t{t}-{i:05}");
                assert!(
                    crashed.get(k.as_bytes()).await.unwrap().is_some(),
                    "lost {k} in the crash image"
                );
            }
        }
        drop(crashed);

        let reopened = reopen(io, opts).await;
        for (t, count) in acked.iter().enumerate() {
            for i in 0..count.load(Ordering::SeqCst) {
                let k = format!("t{t}-{i:05}");
                assert!(
                    reopened.get(k.as_bytes()).await.unwrap().is_some(),
                    "lost {k}"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_failed_write_still_consumes_its_sequence_numbers() {
    let (mem, io, faults) = special();
    let store = Db::open_with(io, options()).await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    let before = store.snapshot().await.unwrap().sequence();

    let mut batch = WriteBatch::default();
    batch.put(b"big", &vec![b'v'; 20_000]);
    batch.put(b"b", b"2");
    faults.fail_data_sync.store(true, Ordering::SeqCst);
    assert!(
        store
            .write_with(batch, WriteOptions::synced())
            .await
            .is_err()
    );
    drop(store);

    let store = reopen(mem, options()).await;
    store.put(b"c", b"3").await.unwrap();
    assert!(store.snapshot().await.unwrap().sequence() > before.checked_add(2).unwrap());
}

#[tokio::test]
async fn test_failed_write_does_not_change_the_visible_sequence() {
    let (_mem, io, faults) = special();
    let store = Db::open_with(io, options()).await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    let before = store.snapshot().await.unwrap().sequence();
    faults.log_write_error.store(true, Ordering::SeqCst);
    assert!(store.put(b"b", b"2").await.is_err());
    assert_eq!(store.snapshot().await.unwrap().sequence(), before);
    assert_eq!(store.get(b"b").await.unwrap(), None);
}

#[tokio::test]
async fn test_failed_wal_append_latches_the_store_and_keeps_the_log_recoverable() {
    let (mem, io, faults) = special();
    let store = Db::open_with(io, options()).await.unwrap();
    store.put(b"a", b"1").await.unwrap();

    let mut batch = WriteBatch::default();
    batch.put(b"big", &vec![b'v'; 20_000]);
    faults.log_write_error.store(true, Ordering::SeqCst);
    assert!(store.write(batch).await.is_err());
    faults.log_write_error.store(false, Ordering::SeqCst);
    assert!(store.put(b"after_failure", b"1").await.is_err());
    drop(store);

    let store = reopen(mem.clone(), options()).await;
    store.put(b"after_reopen", b"1").await.unwrap();
    store.flush().await.unwrap();
    store.close().await.unwrap();
    drop(store);
    let store = reopen(mem, options()).await;

    assert_eq!(store.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(
        store.get(b"after_reopen").await.unwrap(),
        Some(b"1".to_vec())
    );
    assert_eq!(store.get(b"after_failure").await.unwrap(), None);
}

#[tokio::test]
async fn test_writes_after_reopening_a_torn_wal_survive() {
    let (mem, io, tear) = tear_files();
    let store = Db::open_with(io, options()).await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    tear.store(true, Ordering::SeqCst);
    assert!(store.put(b"torn", [b'y'; 1000]).await.is_err());
    drop(store);

    let store = reopen(mem.clone(), options()).await;
    let keys: Vec<String> = (0..50).map(|i| format!("k{i:04}")).collect();
    for k in &keys {
        store.put(k.as_bytes(), [b'x'; 100]).await.unwrap();
    }
    store.flush().await.unwrap();
    store.close().await.unwrap();
    drop(store);

    let store = reopen(mem, options()).await;
    assert_eq!(store.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get(b"torn").await.unwrap(), None);
    for k in &keys {
        assert!(store.get(k.as_bytes()).await.unwrap().is_some(), "lost {k}");
    }
}

#[tokio::test]
async fn test_crash_image_of_a_torn_wal_recovers_and_accepts_writes() {
    let (mem, io, tear) = tear_files();
    let store = Db::open_with(io, options()).await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    tear.store(true, Ordering::SeqCst);
    assert!(store.put(b"torn", [b'y'; 1000]).await.is_err());
    let files: HashMap<FileId, Vec<u8>> = mem.files();
    drop(store);

    let image = MemFiles::from_files(files);
    let store = Db::open_with(image, options()).await.unwrap();
    assert_eq!(store.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get(b"torn").await.unwrap(), None);
    store.put(b"b", b"2").await.unwrap();
    assert_eq!(store.get(b"b").await.unwrap(), Some(b"2".to_vec()));
}

#[tokio::test]
async fn test_recovered_wal_records_survive_a_second_reopen() {
    let io = MemFiles::new();
    let store = Db::open_with(io.clone(), options()).await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    drop(store);
    let store = reopen(io.clone(), options()).await;
    drop(store);
    let store = reopen(io, options()).await;
    assert_eq!(store.get(b"a").await.unwrap(), Some(b"1".to_vec()));
}
