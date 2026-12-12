use crate::support::forward::{Forward, Role, forward_files};
use leveldb_tokio::files::{Files, StdFiles};
use leveldb_tokio::{Db, Options, Result};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

struct SlowAppend {
    inner: StdFiles,
    slow: Arc<AtomicBool>,
    late_appends: Arc<AtomicUsize>,
}

impl Forward for SlowAppend {
    type Inner = StdFiles;
    type Handle = <StdFiles as Files>::Handle;

    fn inner(&self) -> &StdFiles {
        &self.inner
    }

    fn wrap(&self, handle: Self::Handle, _role: Role) -> Self::Handle {
        handle
    }

    fn unwrap(handle: &Self::Handle) -> &Self::Handle {
        handle
    }

    fn append(&self, h: &Self::Handle, d: Vec<u8>) -> Result<Option<Vec<u8>>> {
        if self.slow.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1500));
            self.late_appends.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.append(h, d)
    }
}

forward_files!(SlowAppend);

#[test]
fn regression_dur11_lock_is_held_while_a_blocking_append_runs() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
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
