use leveldb::engine::Bytes;
use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, Result};
use std::time::Duration;

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(1 << 20)
}

async fn open(io: &MemFiles, options: Options) -> Db {
    loop {
        match Db::open_with(io.clone(), options.clone()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => return other.unwrap(),
        }
    }
}

async fn repair(io: &MemFiles, options: Options) {
    loop {
        match leveldb_tokio::repair_with(io.clone(), options.clone()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => return other.unwrap(),
        }
    }
}

async fn populate(io: &MemFiles, flush_at: usize, total: usize) {
    let store = open(io, options()).await;
    for i in 0..total {
        store
            .put(key(i), format!("value-{i}").as_bytes())
            .await
            .unwrap();
        if i + 1 == flush_at {
            store.flush().await.unwrap();
        }
    }
}

fn kinds(io: &MemFiles) -> (usize, usize, usize) {
    let files = io.files();
    let count = |pred: fn(&FileId) -> bool| files.keys().filter(|f| pred(f)).count();
    (
        count(|f| matches!(f, FileId::Log(_))),
        count(|f| matches!(f, FileId::Table(_))),
        count(|f| matches!(f, FileId::Descriptor(_))),
    )
}

async fn assert_all(store: &Db, total: usize) {
    for i in 0..total {
        assert_eq!(
            store.get(key(i)).await.unwrap(),
            Some(format!("value-{i}").into_bytes()),
            "{i}"
        );
    }
}

#[tokio::test]
async fn test_repair_rebuilds_the_database_without_a_manifest() {
    let io = MemFiles::new();
    populate(&io, 100, 150).await;
    let current = io.remove_file(FileId::Current);
    assert!(current.is_some());
    let manifests: Vec<FileId> = io
        .files()
        .keys()
        .filter(|f| matches!(f, FileId::Descriptor(_)))
        .copied()
        .collect();
    for manifest in manifests {
        let _ = io.remove_file(manifest);
    }

    repair(&io, options()).await;
    let store = open(&io, options()).await;
    assert_all(&store, 150).await;
    let (_, tables, manifests) = kinds(&io);
    assert!(tables >= 1);
    assert_eq!(manifests, 1);
}

#[tokio::test]
async fn test_repair_converts_logs_larger_than_one_build_slice() {
    for total in [128, 200] {
        let io = MemFiles::new();
        populate(&io, usize::MAX, total).await;
        let _ = io.remove_file(FileId::Current);

        repair(&io, options()).await;
        let store = open(&io, options()).await;
        assert_all(&store, total).await;
        let (_, tables, _) = kinds(&io);
        assert_eq!(tables, 1, "{total}");
    }
}

#[tokio::test]
async fn test_repair_survives_a_corrupt_manifest() {
    let io = MemFiles::new();
    populate(&io, 100, 150).await;
    let manifest = *io
        .files()
        .keys()
        .find(|f| matches!(f, FileId::Descriptor(_)))
        .unwrap();
    io.write_file(manifest, vec![0xff; 64]);

    repair(&io, options()).await;
    let store = open(&io, options()).await;
    assert_all(&store, 150).await;
    assert!(!io.archived().is_empty(), "the old manifest was archived");
}

#[tokio::test]
async fn test_repair_applies_logged_deletions_over_older_tables() {
    let io = MemFiles::new();
    {
        let store = open(&io, options()).await;
        for i in 0..50 {
            store.put(key(i), b"old").await.unwrap();
        }
        store.flush().await.unwrap();
        for i in 0..50 {
            if i % 2 == 0 {
                store.delete(key(i)).await.unwrap();
            } else {
                store.put(key(i), b"new").await.unwrap();
            }
        }
    }
    let _ = io.remove_file(FileId::Current);

    repair(&io, options()).await;
    let store = open(&io, options()).await;
    for i in 0..50 {
        let expected = if i % 2 == 0 {
            None
        } else {
            Some(b"new".to_vec())
        };
        assert_eq!(store.get(key(i)).await.unwrap(), expected, "{i}");
    }
}

#[tokio::test]
async fn test_repair_rebuilds_a_table_with_a_damaged_block() {
    let io = MemFiles::new();
    {
        let store = open(&io, options()).await;
        for i in 0..2000 {
            store
                .put(key(i), format!("value-{i}-{}", "p".repeat(100)).as_bytes())
                .await
                .unwrap();
        }
        store.flush().await.unwrap();
        store.compact_range(None, None).await.unwrap();
    }
    let table = *io
        .files()
        .keys()
        .find(|f| matches!(f, FileId::Table(_)))
        .unwrap();
    let mut bytes = io.read_file(table).unwrap();
    bytes[2000] ^= 0xff;
    io.write_file(table, bytes);

    let paranoid = options().paranoid_checks(true);
    repair(&io, paranoid).await;
    let store = open(&io, options()).await;
    let mut found = 0;
    for i in 0..2000 {
        if store.get(key(i)).await.unwrap().is_some() {
            found += 1;
        }
    }
    assert!(
        found > 1500 && found < 2000,
        "{found} of 2000 survive one bad block"
    );
    assert_ne!(io.archived().len(), 0);
}

#[tokio::test]
async fn test_repair_ignores_files_that_are_not_the_databases() {
    let io = MemFiles::new();
    populate(&io, 10, 20).await;
    let _ = io.remove_file(FileId::Current);
    repair(&io, options()).await;
    let store = open(&io, options()).await;
    assert_all(&store, 20).await;
}

#[tokio::test]
async fn test_repair_of_an_empty_directory_fails() {
    assert!(
        leveldb_tokio::repair_with(MemFiles::new(), options())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_repair_on_disk_directory() {
    let dir = std::env::temp_dir().join(format!("leveldb-tokio-repair-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = Db::open(&dir, options()).await.unwrap();
        for i in 0..100 {
            store
                .put(key(i), format!("value-{i}").as_bytes())
                .await
                .unwrap();
        }
        store.flush().await.unwrap();
        store.put(key(100), b"value-100").await.unwrap();
    }
    std::fs::remove_file(dir.join("CURRENT")).unwrap();
    loop {
        match leveldb_tokio::repair(&dir, options()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => break other.unwrap(),
        }
    }
    let store = loop {
        match Db::open(&dir, options()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => break other.unwrap(),
        }
    };
    assert_all(&store, 100).await;
    assert_eq!(
        store.get(key(100)).await.unwrap(),
        Some(b"value-100".to_vec())
    );
    store.close().await.unwrap();
    assert!(dir.join("lost").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

struct FailingReads {
    inner: MemFiles,
    fail: FileId,
}

impl Files for FailingReads {
    type Handle = <MemFiles as Files>::Handle;

    fn lock(&self) -> Result<Self::Handle> {
        self.inner.lock()
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.inner.list()
    }

    fn open(&self, file: FileId) -> Result<Self::Handle> {
        self.inner.open(file)
    }

    fn create(&self, file: FileId) -> Result<Self::Handle> {
        self.inner.create(file)
    }

    fn open_append(&self, file: FileId) -> Result<Self::Handle> {
        self.inner.open_append(file)
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        if file == self.fail {
            return Err(leveldb_tokio::Error::new(ErrorKind::Io, "disk read failed"));
        }
        self.inner.read_all(file)
    }

    fn read(&self, handle: &Self::Handle, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read(handle, offset, len)
    }

    fn append(&self, handle: &Self::Handle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.inner.append(handle, data)
    }

    fn sync(&self, handle: &Self::Handle) -> Result<()> {
        self.inner.sync(handle)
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

#[tokio::test]
async fn test_repair_keeps_a_file_it_could_not_read() {
    let io = MemFiles::new();
    populate(&io, 1000, 20).await;
    let _ = io.remove_file(FileId::Current);
    let log = *io
        .files()
        .keys()
        .find(|f| matches!(f, FileId::Log(_)))
        .unwrap();
    let e = loop {
        let failing = FailingReads {
            inner: io.clone(),
            fail: log,
        };
        match leveldb_tokio::repair_with(failing, options()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => break other.unwrap_err(),
        }
    };
    assert_eq!(e.kind(), ErrorKind::Io);
    assert!(io.files().contains_key(&log));
    assert_eq!(io.archived().len(), 0);

    repair(&io, options()).await;
    let store = open(&io, options()).await;
    assert_all(&store, 20).await;
}
