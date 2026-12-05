use leveldb::engine::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, Options, Result};

#[derive(Default)]
struct Gate {
    armed: AtomicBool,
    entered: AtomicBool,
    release: AtomicBool,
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

#[tokio::test]
async fn regression_host6_cursor_usable_after_cancelled_pending_step() {
    let (store, gate) = open_gated().await;
    let _release = ReleaseOnDrop(gate.clone());
    for k in ["a", "b", "c", "d"] {
        store.put(k, "1").await.unwrap();
        store.flush().await.unwrap();
    }
    let cursor = store.cursor().await.unwrap();
    gate.armed.store(true, Ordering::SeqCst);
    let _ = tokio::time::timeout(Duration::from_millis(100), cursor.seek_to_first()).await;
    gate.release.store(true, Ordering::SeqCst);
    gate.armed.store(false, Ordering::SeqCst);
    let again = cursor.seek_to_first().await;
    assert!(again.is_ok(), "{again:?}");
}

#[tokio::test]
async fn regression_host6_overlapping_steps_while_first_is_pending() {
    let (store, gate) = open_gated().await;
    let _release = ReleaseOnDrop(gate.clone());
    for k in ["a", "b", "c", "d"] {
        store.put(k, "1").await.unwrap();
        store.flush().await.unwrap();
    }
    let cursor = store.cursor().await.unwrap();
    gate.armed.store(true, Ordering::SeqCst);
    let first = cursor.seek_to_first();
    let second = cursor.advance();
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.release.store(true, Ordering::SeqCst);
    let (a, b) = (first.await, second.await);
    assert!(a.is_ok() && b.is_ok());
}
