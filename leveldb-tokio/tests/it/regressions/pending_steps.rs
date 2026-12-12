use crate::support::forward::{Forward, Role, forward_files};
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

impl Forward for GatedIo {
    type Inner = MemFiles;
    type Handle = GatedHandle;

    fn inner(&self) -> &MemFiles {
        &self.inner
    }

    fn wrap(&self, handle: <MemFiles as Files>::Handle, role: Role) -> GatedHandle {
        GatedHandle {
            inner: handle,
            table: matches!(role.file(), Some(FileId::Table(_))),
        }
    }

    fn unwrap(handle: &GatedHandle) -> &<MemFiles as Files>::Handle {
        &handle.inner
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
}

forward_files!(GatedIo);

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
