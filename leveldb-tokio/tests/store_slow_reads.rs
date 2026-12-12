use leveldb::engine::Bytes;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, Options, Result};

const PATIENCE: Duration = Duration::from_secs(5);

#[derive(Default)]
struct ReadGate {
    engaged: AtomicBool,
    reached: AtomicBool,
    unblock: AtomicBool,
}

impl ReadGate {
    async fn wait_for_reader(&self) {
        let began = Instant::now();
        while !self.reached.load(SeqCst) {
            assert!(
                began.elapsed() < PATIENCE,
                "no table read reached the Files"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

struct UnblockOnDrop(Arc<ReadGate>);

impl Drop for UnblockOnDrop {
    fn drop(&mut self) {
        self.0.unblock.store(true, SeqCst);
    }
}

struct GatedIo {
    mem: MemFiles,
    latch: Arc<ReadGate>,
}

struct GatedHandle {
    mem: <MemFiles as Files>::Handle,
    table: bool,
}

impl GatedIo {
    fn wrap(mem: <MemFiles as Files>::Handle, file: FileId) -> GatedHandle {
        GatedHandle {
            mem,
            table: matches!(file, FileId::Table(_)),
        }
    }
}

impl Files for GatedIo {
    type Handle = GatedHandle;

    fn lock(&self) -> Result<GatedHandle> {
        Ok(GatedHandle {
            mem: self.mem.lock()?,
            table: false,
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.mem.list()
    }

    fn open(&self, file: FileId) -> Result<GatedHandle> {
        Ok(GatedIo::wrap(self.mem.open(file)?, file))
    }

    fn create(&self, file: FileId) -> Result<GatedHandle> {
        Ok(GatedIo::wrap(self.mem.create(file)?, file))
    }

    fn open_append(&self, file: FileId) -> Result<GatedHandle> {
        Ok(GatedIo::wrap(self.mem.open_append(file)?, file))
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.mem.read_all(file)
    }

    fn read(&self, handle: &GatedHandle, offset: u64, len: usize) -> Result<Bytes> {
        if handle.table && self.latch.engaged.load(SeqCst) {
            self.latch.reached.store(true, SeqCst);
            while !self.latch.unblock.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.mem.read(&handle.mem, offset, len)
    }

    fn append(&self, handle: &GatedHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.mem.append(&handle.mem, data)
    }

    fn sync(&self, handle: &GatedHandle) -> Result<()> {
        self.mem.sync(&handle.mem)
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

async fn open_gated() -> (Db, Arc<ReadGate>) {
    let latch = Arc::new(ReadGate::default());
    let io = GatedIo {
        mem: MemFiles::new(),
        latch: latch.clone(),
    };
    let options = Options::default()
        .create_if_missing(true)
        .block_cache_capacity(1);
    (Db::open_with(io, options).await.unwrap(), latch)
}

fn poll_once<F: Future>(future: &mut std::pin::Pin<&mut F>) -> Poll<F::Output> {
    let mut cx = Context::from_waker(Waker::noop());
    future.as_mut().poll(&mut cx)
}

#[tokio::test]
async fn slow_read_does_not_block_the_polling_thread() {
    let (store, latch) = open_gated().await;
    let _release = UnblockOnDrop(latch.clone());
    store.put(b"aaa", b"1").await.unwrap();
    store.flush().await.unwrap();
    store.put(b"zzz", b"2").await.unwrap();
    store.flush().await.unwrap();
    latch.engaged.store(true, SeqCst);

    let mut read = pin!(store.get(b"aaa"));
    let mut write = pin!(store.put(b"mmm", b"3"));

    let began = Instant::now();
    assert!(poll_once(&mut read).is_pending());
    latch.wait_for_reader().await;
    assert!(poll_once(&mut read).is_pending());
    let write_done = poll_once(&mut write).is_ready();
    assert!(
        began.elapsed() < PATIENCE,
        "polling waited for the stuck table read"
    );

    latch.unblock.store(true, SeqCst);
    assert_eq!(read.await.unwrap(), Some(b"1".to_vec()));
    if !write_done {
        write.await.unwrap();
    }
    assert_eq!(store.get(b"mmm").await.unwrap(), Some(b"3".to_vec()));
    assert_eq!(store.get(b"zzz").await.unwrap(), Some(b"2".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_read_does_not_stall_other_tasks_on_the_runtime() {
    let (store, latch) = open_gated().await;
    let _release = UnblockOnDrop(latch.clone());
    store.put(b"aaa", b"1").await.unwrap();
    store.flush().await.unwrap();
    latch.engaged.store(true, SeqCst);

    let reader = {
        let store = store.clone();
        tokio::spawn(async move { store.get(b"aaa").await.unwrap() })
    };
    latch.wait_for_reader().await;
    let ticks = tokio::spawn(async {
        for _ in 0..12 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    tokio::time::timeout(PATIENCE, ticks)
        .await
        .expect("a stuck table read stalled the runtime")
        .unwrap();

    latch.unblock.store(true, SeqCst);
    assert_eq!(reader.await.unwrap(), Some(b"1".to_vec()));
}
