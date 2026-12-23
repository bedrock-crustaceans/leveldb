use crate::support::common::{key, options, until_unlocked};
use crate::support::forward::{Forward, Role, forward_files};
use leveldb::engine::Bytes;
use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, Result};
use std::time::Duration;

async fn open(io: &MemFiles, options: Options) -> Db {
    until_unlocked(|| Db::open_with(io.clone(), options.clone()))
        .await
        .unwrap()
}

async fn repair(io: &MemFiles, options: Options) {
    until_unlocked(|| leveldb_tokio::repair_with(io.clone(), options.clone()))
        .await
        .unwrap();
}

async fn populate(io: &MemFiles, flush_at: usize, total: usize) {
    let store = open(io, options(1 << 20)).await;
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
        count(|f| matches!(f, FileId::Manifest(_))),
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
async fn repair_rebuilds_the_database_without_a_manifest() {
    let io = MemFiles::new();
    populate(&io, 100, 150).await;
    let current = io.remove_file(FileId::Current);
    assert!(current.is_some());
    let manifests: Vec<FileId> = io
        .files()
        .keys()
        .filter(|f| matches!(f, FileId::Manifest(_)))
        .copied()
        .collect();
    for manifest in manifests {
        let _ = io.remove_file(manifest);
    }

    repair(&io, options(1 << 20)).await;
    let store = open(&io, options(1 << 20)).await;
    assert_all(&store, 150).await;
    let (_, tables, manifests) = kinds(&io);
    assert!(tables >= 1);
    assert_eq!(manifests, 1);
}

#[tokio::test]
async fn repair_converts_logs_larger_than_one_build_slice() {
    for total in [128, 200] {
        let io = MemFiles::new();
        populate(&io, usize::MAX, total).await;
        let _ = io.remove_file(FileId::Current);

        repair(&io, options(1 << 20)).await;
        let store = open(&io, options(1 << 20)).await;
        assert_all(&store, total).await;
        let (_, tables, _) = kinds(&io);
        assert_eq!(tables, 1, "{total}");
    }
}

#[tokio::test]
async fn repair_survives_a_corrupt_manifest() {
    let io = MemFiles::new();
    populate(&io, 100, 150).await;
    let manifest = *io
        .files()
        .keys()
        .find(|f| matches!(f, FileId::Manifest(_)))
        .unwrap();
    io.write_file(manifest, vec![0xff; 64]);

    repair(&io, options(1 << 20)).await;
    let store = open(&io, options(1 << 20)).await;
    assert_all(&store, 150).await;
    assert!(!io.archived().is_empty(), "the old manifest was archived");
}

#[tokio::test]
async fn repair_applies_logged_deletions_over_older_tables() {
    let io = MemFiles::new();
    {
        let store = open(&io, options(1 << 20)).await;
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

    repair(&io, options(1 << 20)).await;
    let store = open(&io, options(1 << 20)).await;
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
async fn repair_rebuilds_a_table_with_a_damaged_block() {
    let io = MemFiles::new();
    {
        let store = open(&io, options(1 << 20)).await;
        for i in 0..2000 {
            store
                .put(key(i), format!("value-{i}-{}", "p".repeat(100)).as_bytes())
                .await
                .unwrap();
        }
        store.flush().await.unwrap();
        store.compact_all().await.unwrap();
    }
    let table = *io
        .files()
        .keys()
        .find(|f| matches!(f, FileId::Table(_)))
        .unwrap();
    let mut bytes = io.read_file(table).unwrap();
    bytes[2000] ^= 0xff;
    io.write_file(table, bytes);

    let paranoid = options(1 << 20).paranoid_checks(true);
    repair(&io, paranoid).await;
    let store = open(&io, options(1 << 20)).await;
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
async fn repair_ignores_files_that_are_not_the_databases() {
    let io = MemFiles::new();
    populate(&io, 10, 20).await;
    let _ = io.remove_file(FileId::Current);
    repair(&io, options(1 << 20)).await;
    let store = open(&io, options(1 << 20)).await;
    assert_all(&store, 20).await;
}

#[tokio::test]
async fn repair_of_an_empty_directory_fails() {
    assert!(
        leveldb_tokio::repair_with(MemFiles::new(), options(1 << 20))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn repair_on_disk_directory() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    {
        let store = Db::open(&dir, options(1 << 20)).await.unwrap();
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
    until_unlocked(|| leveldb_tokio::repair(&dir, options(1 << 20)))
        .await
        .unwrap();
    let store = until_unlocked(|| Db::open(&dir, options(1 << 20)))
        .await
        .unwrap();
    assert_all(&store, 100).await;
    assert_eq!(
        store.get(key(100)).await.unwrap(),
        Some(b"value-100".to_vec())
    );
    store.close().await.unwrap();
    assert!(dir.join("lost").exists());
}

#[tokio::test]
async fn a_repaired_database_that_holds_entries_twice_can_be_compacted() {
    let io = MemFiles::new();
    let store = open(&io, options(1 << 20)).await;
    for i in 0..3 {
        store.put(key(i), vec![7; 5000]).await.unwrap();
    }
    let logs: Vec<_> = io
        .files()
        .into_iter()
        .filter(|(file, _)| matches!(file, FileId::Log(_)))
        .collect();
    store.close().await.unwrap();
    for (file, contents) in logs {
        io.write_file(file, contents);
    }
    repair(&io, options(1 << 20)).await;
    assert_eq!(kinds(&io).1, 2);
    let store = open(&io, options(1 << 20)).await;
    store.compact_all().await.unwrap();
    store.put(key(3), b"new").await.unwrap();
    for i in 0..3 {
        assert_eq!(store.get(key(i)).await.unwrap(), Some(vec![7; 5000]));
    }
    store.close().await.unwrap();
}

fn set_tables_read_only(dir: &std::path::Path, read_only: bool) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "ldb") {
            let mut permissions = std::fs::metadata(&path).unwrap().permissions();
            permissions.set_readonly(read_only);
            std::fs::set_permissions(&path, permissions).unwrap();
        }
    }
}

#[tokio::test]
async fn repair_keeps_read_only_tables() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().to_path_buf();
    let store = Db::open(&dir, options(1 << 20)).await.unwrap();
    store.put(key(1), b"value-1").await.unwrap();
    store.flush().await.unwrap();
    store.close().await.unwrap();
    set_tables_read_only(&dir, true);
    let repaired = until_unlocked(|| leveldb_tokio::repair(&dir, options(1 << 20))).await;
    set_tables_read_only(&dir, false);
    repaired.unwrap();
    let store = Db::open(&dir, options(1 << 20)).await.unwrap();
    assert_eq!(store.get(key(1)).await.unwrap(), Some(b"value-1".to_vec()));
    store.close().await.unwrap();
}

struct FailingReads {
    inner: MemFiles,
    fail: FileId,
}

impl Forward for FailingReads {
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

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        if file == self.fail {
            return Err(leveldb_tokio::Error::new(ErrorKind::Io, "disk read failed"));
        }
        self.inner.read_all(file)
    }
}

forward_files!(FailingReads);

#[tokio::test]
async fn repair_keeps_a_file_it_could_not_read() {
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
        match leveldb_tokio::repair_with(failing, options(1 << 20)).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => break other.unwrap_err(),
        }
    };
    assert_eq!(e.kind(), ErrorKind::Io);
    assert!(io.files().contains_key(&log));
    assert_eq!(io.archived().len(), 0);

    repair(&io, options(1 << 20)).await;
    let store = open(&io, options(1 << 20)).await;
    assert_all(&store, 20).await;
}
