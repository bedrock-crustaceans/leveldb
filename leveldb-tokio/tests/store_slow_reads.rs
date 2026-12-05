use leveldb::engine::Bytes;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, Options, Result};

const LIMIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    armed: AtomicBool,
    entered: AtomicBool,
    release: AtomicBool,
}

impl Gate {
    async fn wait_until_entered(&self) {
        let start = Instant::now();
        while !self.entered.load(Ordering::SeqCst) {
            assert!(start.elapsed() < LIMIT, "no table read reached the Files");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

struct ReleaseOnDrop(Arc<Gate>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release.store(true, Ordering::SeqCst);
    }
}

struct GatedIo {
    inner: MemFiles,
    gate: Arc<Gate>,
}

struct GatedHandle {
    inner: <MemFiles as Files>::Handle,
    table: bool,
}

impl GatedIo {
    fn wrap(inner: <MemFiles as Files>::Handle, file: FileId) -> GatedHandle {
        GatedHandle {
            inner,
            table: matches!(file, FileId::Table(_)),
        }
    }
}

impl Files for GatedIo {
    type Handle = GatedHandle;

    fn lock(&self) -> Result<GatedHandle> {
        Ok(GatedHandle {
            inner: self.inner.lock()?,
            table: false,
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.inner.list()
    }

    fn open(&self, file: FileId) -> Result<GatedHandle> {
        Ok(GatedIo::wrap(self.inner.open(file)?, file))
    }

    fn create(&self, file: FileId) -> Result<GatedHandle> {
        Ok(GatedIo::wrap(self.inner.create(file)?, file))
    }

    fn open_append(&self, file: FileId) -> Result<GatedHandle> {
        Ok(GatedIo::wrap(self.inner.open_append(file)?, file))
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.inner.read_all(file)
    }

    fn read(&self, handle: &GatedHandle, offset: u64, len: usize) -> Result<Bytes> {
        if handle.table && self.gate.armed.load(Ordering::SeqCst) {
            self.gate.entered.store(true, Ordering::SeqCst);
            while !self.gate.release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.inner.read(&handle.inner, offset, len)
    }

    fn append(&self, handle: &GatedHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.inner.append(&handle.inner, data)
    }

    fn sync(&self, handle: &GatedHandle) -> Result<()> {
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

async fn open_gated() -> (Db, Arc<Gate>) {
    let gate = Arc::new(Gate::default());
    let io = GatedIo {
        inner: MemFiles::new(),
        gate: gate.clone(),
    };
    let options = Options::default()
        .create_if_missing(true)
        .block_cache_capacity(1);
    (Db::open_with(io, options).await.unwrap(), gate)
}

fn poll_once<F: Future>(future: &mut std::pin::Pin<&mut F>) -> Poll<F::Output> {
    let mut cx = Context::from_waker(Waker::noop());
    future.as_mut().poll(&mut cx)
}

#[tokio::test]
async fn slow_read_does_not_block_the_polling_thread() {
    let (store, gate) = open_gated().await;
    let _release = ReleaseOnDrop(gate.clone());
    store.put(b"aaa", b"1").await.unwrap();
    store.flush().await.unwrap();
    store.put(b"zzz", b"2").await.unwrap();
    store.flush().await.unwrap();
    gate.armed.store(true, Ordering::SeqCst);

    let mut read = pin!(store.get(b"aaa"));
    let mut write = pin!(store.put(b"mmm", b"3"));

    let start = Instant::now();
    assert!(poll_once(&mut read).is_pending());
    gate.wait_until_entered().await;
    assert!(poll_once(&mut read).is_pending());
    let write_done = poll_once(&mut write).is_ready();
    assert!(
        start.elapsed() < LIMIT,
        "polling waited for the stuck table read"
    );

    gate.release.store(true, Ordering::SeqCst);
    assert_eq!(read.await.unwrap(), Some(b"1".to_vec()));
    if !write_done {
        write.await.unwrap();
    }
    assert_eq!(store.get(b"mmm").await.unwrap(), Some(b"3".to_vec()));
    assert_eq!(store.get(b"zzz").await.unwrap(), Some(b"2".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_read_does_not_stall_other_tasks_on_the_runtime() {
    let (store, gate) = open_gated().await;
    let _release = ReleaseOnDrop(gate.clone());
    store.put(b"aaa", b"1").await.unwrap();
    store.flush().await.unwrap();
    gate.armed.store(true, Ordering::SeqCst);

    let reader = {
        let store = store.clone();
        tokio::spawn(async move { store.get(b"aaa").await.unwrap() })
    };
    gate.wait_until_entered().await;
    let ticks = tokio::spawn(async {
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    tokio::time::timeout(LIMIT, ticks)
        .await
        .expect("a stuck table read stalled the runtime")
        .unwrap();

    gate.release.store(true, Ordering::SeqCst);
    assert_eq!(reader.await.unwrap(), Some(b"1".to_vec()));
}
