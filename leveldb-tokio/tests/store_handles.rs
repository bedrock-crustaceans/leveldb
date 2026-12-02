//! The engine opens and closes every handle the host holds: after a flush or a compaction only
//! the WAL and the MANIFEST are open for writing, and nothing is open once the database closed.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, Options, Result};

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

impl CountingFiles {
    fn wrap(&self, inner: <MemFiles as Files>::Handle, writer: Option<bool>) -> Handle {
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
            inner,
            _counted: Counted {
                live: self.live.clone(),
                writer,
            },
        }
    }
}

impl Files for CountingFiles {
    type Handle = Handle;

    fn lock(&self) -> Result<Handle> {
        Ok(self.wrap(self.inner.lock()?, None))
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.inner.list()
    }

    fn open(&self, file: FileId) -> Result<Handle> {
        Ok(self.wrap(self.inner.open(file)?, Some(false)))
    }

    fn create(&self, file: FileId) -> Result<Handle> {
        Ok(self.wrap(self.inner.create(file)?, Some(true)))
    }

    fn open_append(&self, file: FileId) -> Result<Handle> {
        Ok(self.wrap(self.inner.open_append(file)?, Some(true)))
    }

    fn read_all(&self, file: FileId) -> Result<Vec<u8>> {
        self.inner.read_all(file)
    }

    fn read(&self, handle: &Handle, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.inner.read(&handle.inner, offset, len)
    }

    fn append(&self, handle: &Handle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.inner.append(&handle.inner, data)
    }

    fn sync(&self, handle: &Handle) -> Result<()> {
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
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

#[tokio::test]
async fn test_no_table_write_handle_stays_open_after_flushes_and_compaction() {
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
async fn test_writers_are_closed_after_reopening_with_reuse() {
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
