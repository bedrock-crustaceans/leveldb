use crate::support::forward::{Forward, Role, forward_files};

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use leveldb_tokio::files::{Files, MemFiles};
use leveldb_tokio::{Db, Options};

#[derive(Default)]
struct Live {
    writers: AtomicUsize,
    readers: AtomicUsize,
    max_readers: AtomicUsize,
}

struct Counted {
    live: Arc<Live>,
    writer: Option<bool>,
}

impl Drop for Counted {
    fn drop(&mut self) {
        match self.writer {
            Some(true) => self.live.writers.fetch_sub(1, Ordering::SeqCst),
            Some(false) => self.live.readers.fetch_sub(1, Ordering::SeqCst),
            None => 0,
        };
    }
}

struct Handle {
    inner: <MemFiles as Files>::Handle,
    _counted: Counted,
}

struct CountingFiles {
    inner: MemFiles,
    live: Arc<Live>,
}

impl Forward for CountingFiles {
    type Inner = MemFiles;
    type Handle = Handle;

    fn inner(&self) -> &MemFiles {
        &self.inner
    }

    fn wrap(&self, handle: <MemFiles as Files>::Handle, role: Role) -> Handle {
        let writer = match role {
            Role::Lock => None,
            Role::Reader(_) => Some(false),
            Role::Writer(_) => Some(true),
        };
        match writer {
            Some(true) => self.live.writers.fetch_add(1, Ordering::SeqCst),
            Some(false) => {
                let now = self.live.readers.fetch_add(1, Ordering::SeqCst) + 1;
                self.live.max_readers.fetch_max(now, Ordering::SeqCst);
                now
            }
            None => 0,
        };
        Handle {
            inner: handle,
            _counted: Counted {
                live: self.live.clone(),
                writer,
            },
        }
    }

    fn unwrap(handle: &Handle) -> &<MemFiles as Files>::Handle {
        &handle.inner
    }
}

forward_files!(CountingFiles);

fn key(i: usize) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

#[tokio::test]
async fn no_table_write_handle_stays_open_after_flushes_and_compaction() {
    let live = Arc::new(Live::default());
    let files = CountingFiles {
        inner: MemFiles::new(),
        live: live.clone(),
    };
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(4096);
    let db = Db::open_with(files, options).await.unwrap();
    for i in 0..600 {
        db.put(key(i), [b'v'; 64]).await.unwrap();
    }
    db.flush().await.unwrap();
    db.compact_range(None, None).await.unwrap();
    assert_eq!(live.writers.load(Ordering::SeqCst), 2);
    assert_eq!(db.get(key(7)).await.unwrap(), Some(vec![b'v'; 64]));
    db.shutdown().await.unwrap();
    assert_eq!(live.writers.load(Ordering::SeqCst), 0);
    assert_eq!(live.readers.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn writers_are_closed_after_reopening_with_reuse() {
    let live = Arc::new(Live::default());
    let io = MemFiles::new();
    let options = Options::default()
        .create_if_missing(true)
        .reuse_logs(true)
        .reuse_manifest(true);
    for round in 0..3 {
        let files = CountingFiles {
            inner: io.clone(),
            live: live.clone(),
        };
        let db = Db::open_with(files, options.clone()).await.unwrap();
        db.put(key(round), b"v").await.unwrap();
        assert_eq!(live.writers.load(Ordering::SeqCst), 2);
        db.shutdown().await.unwrap();
        assert_eq!(live.writers.load(Ordering::SeqCst), 0);
        assert_eq!(live.readers.load(Ordering::SeqCst), 0);
    }
}
