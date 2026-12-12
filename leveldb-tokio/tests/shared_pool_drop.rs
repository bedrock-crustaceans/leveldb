use leveldb::engine::Bytes;
use leveldb_tokio::files::{FileId, Files, IoPool, MemFiles, MemHandle};
use leveldb_tokio::{Db, Options, Result, WriteOptions};

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

struct Gated {
    inner: MemFiles,
    armed: Arc<AtomicBool>,
    entered: mpsc::SyncSender<()>,
    gate: Arc<std::sync::Mutex<mpsc::Receiver<()>>>,
}

impl Files for Gated {
    type Handle = MemHandle;
    fn lock(&self) -> Result<MemHandle> {
        self.inner.lock()
    }
    fn list(&self) -> Result<Vec<FileId>> {
        self.inner.list()
    }
    fn open(&self, f: FileId) -> Result<MemHandle> {
        self.inner.open(f)
    }
    fn create(&self, f: FileId) -> Result<MemHandle> {
        self.inner.create(f)
    }
    fn open_append(&self, f: FileId) -> Result<MemHandle> {
        self.inner.open_append(f)
    }
    fn read_all(&self, f: FileId) -> Result<Bytes> {
        self.inner.read_all(f)
    }
    fn read(&self, h: &MemHandle, o: u64, l: usize) -> Result<Bytes> {
        self.inner.read(h, o, l)
    }
    fn append(&self, h: &MemHandle, d: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.inner.append(h, d)
    }
    fn sync(&self, h: &MemHandle) -> Result<()> {
        if self.armed.load(Ordering::SeqCst) {
            let _ = self.entered.send(());
            let _ = self.gate.lock().unwrap().recv();
        }
        self.inner.sync(h)
    }
    fn rename(&self, a: FileId, b: FileId) -> Result<()> {
        self.inner.rename(a, b)
    }
    fn remove(&self, f: FileId) -> Result<()> {
        self.inner.remove(f)
    }
    fn archive(&self, f: FileId) -> Result<()> {
        self.inner.archive(f)
    }
    fn sync_dir(&self) -> Result<()> {
        self.inner.sync_dir()
    }
}

#[test]
fn regression_lock_outlives_a_dropped_dbs_work_on_a_shared_pool() {
    let mem = MemFiles::new();
    let pool = Arc::new(IoPool::new(2).unwrap());
    let armed = Arc::new(AtomicBool::new(false));
    let (entered_tx, entered_rx) = mpsc::sync_channel(4);
    let (open_gate, gate_rx) = mpsc::channel::<()>();
    let files = Gated {
        inner: mem.clone(),
        armed: armed.clone(),
        entered: entered_tx,
        gate: Arc::new(std::sync::Mutex::new(gate_rx)),
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let db = runtime.block_on(async {
        Db::open_with_pool(
            files,
            Options::default().create_if_missing(true),
            pool.clone(),
        )
        .await
        .unwrap()
    });
    armed.store(true, Ordering::SeqCst);
    let pending = db.put_with("k", "v", WriteOptions::default().sync(true));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(pending);
    drop(db);
    runtime.shutdown_timeout(Duration::from_secs(2));
    let stolen = mem.lock();
    let _ = open_gate.send(());
    assert!(
        stolen.is_err(),
        "the lock was released while the dropped database's sync was still queued in the shared pool"
    );
}
