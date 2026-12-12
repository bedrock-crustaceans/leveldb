use crate::support::forward::{Forward, Role, forward_files};
use leveldb_tokio::IoPool;
use leveldb_tokio::files::{Files, MemFiles, MemHandle};
use leveldb_tokio::{HostOptions, Options, Result, WriteOptions};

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

impl Forward for Gated {
    type Inner = MemFiles;
    type Handle = <MemFiles as Files>::Handle;

    fn inner(&self) -> &MemFiles {
        &self.inner
    }

    fn wrap(&self, handle: Self::Handle, _role: Role) -> Self::Handle {
        handle
    }

    fn unwrap(handle: &Self::Handle) -> &Self::Handle {
        handle
    }

    fn sync(&self, h: &MemHandle) -> Result<()> {
        if self.armed.load(Ordering::SeqCst) {
            let _ = self.entered.send(());
            let _ = self.gate.lock().unwrap().recv();
        }
        self.inner.sync(h)
    }
}

forward_files!(Gated);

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
        HostOptions::new()
            .io_pool(pool.clone())
            .open(files, Options::default().create_if_missing(true))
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
