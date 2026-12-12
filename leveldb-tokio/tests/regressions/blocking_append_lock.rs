use leveldb::engine::Bytes;
use leveldb_tokio::files::{FileId, Files, StdFiles};
use leveldb_tokio::{Db, Options, Result};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

struct SlowAppend {
    inner: StdFiles,
    slow: Arc<AtomicBool>,
    late_appends: Arc<AtomicUsize>,
}

impl Files for SlowAppend {
    type Handle = <StdFiles as Files>::Handle;
    fn lock(&self) -> Result<Self::Handle> {
        self.inner.lock()
    }
    fn list(&self) -> Result<Vec<FileId>> {
        self.inner.list()
    }
    fn open(&self, f: FileId) -> Result<Self::Handle> {
        self.inner.open(f)
    }
    fn create(&self, f: FileId) -> Result<Self::Handle> {
        self.inner.create(f)
    }
    fn open_append(&self, f: FileId) -> Result<Self::Handle> {
        self.inner.open_append(f)
    }
    fn read_all(&self, f: FileId) -> Result<Bytes> {
        self.inner.read_all(f)
    }
    fn read(&self, h: &Self::Handle, o: u64, l: usize) -> Result<Bytes> {
        self.inner.read(h, o, l)
    }
    fn append(&self, h: &Self::Handle, d: Vec<u8>) -> Result<Option<Vec<u8>>> {
        if self.slow.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1500));
            self.late_appends.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.append(h, d)
    }
    fn sync(&self, h: &Self::Handle) -> Result<()> {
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
fn regression_dur11_lock_is_held_while_a_blocking_append_runs() {
    let dir = std::env::temp_dir().join(format!("r2c-dur11-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let slow = Arc::new(AtomicBool::new(false));
    let late = Arc::new(AtomicUsize::new(0));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let files = SlowAppend {
            inner: StdFiles::new(&dir),
            slow: slow.clone(),
            late_appends: late.clone(),
        };
        let db = Db::open_with(files, Options::default().create_if_missing(true))
            .await
            .unwrap();
        db.put("a", "1").await.unwrap();
        slow.store(true, Ordering::SeqCst);
        drop(db.put("b", "2"));
        tokio::time::sleep(Duration::from_millis(200)).await;
    });
    rt.shutdown_background();
    std::thread::sleep(Duration::from_millis(300));
    let rt2 = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let reopened = rt2.block_on(Db::open(&dir, Options::default()));
    assert!(
        reopened.is_err(),
        "lock released while a blocking append of the old process incarnation is in flight"
    );
    std::mem::forget(rt2);
}
