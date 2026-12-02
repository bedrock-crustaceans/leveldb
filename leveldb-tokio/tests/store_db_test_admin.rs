//! Port of the open, destroy, locking, obsolete-file and compaction-shape cases of upstream C++
//! LevelDB `db/db_test.cc` to `Db`. The fixture lives in `support/store_db.rs`.

mod support;

use std::time::Duration;

use leveldb_tokio::compressor::SnappyCompressor;
use leveldb_tokio::files::{FileId, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, Result, destroy, destroy_with};
use support::store_db::{Harness, Rnd, default_opts, dkey};

async fn open(io: &MemFiles, opts: Options) -> Result<Db> {
    Db::open_with(io.clone(), opts).await
}

async fn open_after_release(io: &MemFiles, opts: Options) -> Result<Db> {
    loop {
        match open(io, opts.clone()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => return other,
        }
    }
}

async fn destroy_after_release(io: &MemFiles) -> Result<()> {
    loop {
        match destroy_with(io.clone()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => return other,
        }
    }
}

async fn db_open_options_matrix(release_lock_after_failure: bool) {
    let io = MemFiles::new();
    let failed_open = |opts: Options| {
        let io = io.clone();
        async move {
            assert!(open_after_release(&io, opts).await.is_err());
            if release_lock_after_failure {
                io.unlock();
            }
        }
    };

    failed_open(default_opts().create_if_missing(false)).await;

    drop(open_after_release(&io, default_opts()).await.unwrap());

    failed_open(
        default_opts()
            .create_if_missing(false)
            .error_if_exists(true),
    )
    .await;

    let opts = default_opts().error_if_exists(false);
    drop(open_after_release(&io, opts).await.unwrap());
}

#[tokio::test]
async fn db_open_options() {
    db_open_options_matrix(true).await;
}

#[tokio::test]
async fn db_open_options_without_manual_unlock() {
    db_open_options_matrix(false).await;
}

#[tokio::test]
async fn reopen_with_different_compressor_reads_existing_tables() {
    let io = MemFiles::new();
    let value = vec![b'x'; 1000];

    let store = open(&io, default_opts().compressor(SnappyCompressor))
        .await
        .unwrap();
    store.put(b"key", &value).await.unwrap();
    store.flush().await.unwrap();
    store.close().await.unwrap();
    drop(store);

    let store = open_after_release(&io, default_opts().no_compression())
        .await
        .unwrap();
    assert_eq!(store.get(b"key").await.unwrap(), Some(value));
}

#[tokio::test]
async fn db_open_reports_corrupt_current() {
    let io = MemFiles::new();
    open(&io, default_opts())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    io.write_file(FileId::Current, b"MANIFEST-000001".to_vec());

    let e = open_after_release(&io, default_opts()).await.err().unwrap();
    assert_eq!(e.kind(), ErrorKind::Corruption, "{e:?}");
}

#[tokio::test]
async fn error_if_exists_only_checks_that_current_exists() {
    let io = MemFiles::new();
    open(&io, default_opts())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    io.write_file(FileId::Current, b"MANIFEST-000001".to_vec());

    let opts = default_opts().error_if_exists(true);
    let e = open_after_release(&io, opts).await.err().unwrap();
    assert_eq!(e.kind(), ErrorKind::AlreadyExists, "{e:?}");
}

#[tokio::test]
async fn db_open_missing_without_create_is_invalid_argument() {
    let io = MemFiles::new();
    let opts = default_opts().create_if_missing(false);
    let e = open(&io, opts).await.err().unwrap();
    assert_eq!(e.kind(), ErrorKind::InvalidArgument, "{e:?}");
}

#[tokio::test]
async fn destroy_open_db() {
    let io = MemFiles::new();
    let store = open(&io, default_opts()).await.unwrap();

    assert!(destroy_with(io.clone()).await.is_err());

    store.close().await.unwrap();
    drop(store);
    destroy_after_release(&io).await.unwrap();
    assert!(io.files().is_empty(), "{:?}", io.files().keys());
}

#[tokio::test]
async fn destroy_empty_dir() {
    let dir = std::env::temp_dir().join(format!(
        "leveldb-tokio-store-destroy-empty-dir-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    destroy(&dir).await.unwrap();
    assert!(!dir.exists());
    destroy(&dir).await.unwrap();
}

#[tokio::test]
async fn locking() {
    let io = MemFiles::new();
    let store = open(&io, default_opts()).await.unwrap();
    for _ in 0..2 {
        let e = open(&io, default_opts()).await.err().unwrap();
        assert_eq!(e.kind(), ErrorKind::Locked, "{e:?}");
    }
    store.close().await.unwrap();
    drop(store);
    open_after_release(&io, default_opts()).await.unwrap();
}

#[tokio::test]
async fn failed_open_releases_lock() {
    let io = MemFiles::new();
    open(&io, default_opts())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let opts = default_opts().error_if_exists(true);
    assert!(open_after_release(&io, opts).await.is_err());
    open_after_release(&io, default_opts()).await.unwrap();
}

#[tokio::test]
async fn open_deletes_obsolete_files_only() {
    let io = MemFiles::new();
    let stale = {
        let store = open(&io, default_opts()).await.unwrap();
        store.put(b"a", b"old").await.unwrap();
        store.flush().await.unwrap();
        let stale = io.files();
        store.put(b"a", b"new").await.unwrap();
        store.flush().await.unwrap();
        store.compact_range(None, None).await.unwrap();
        store.wait_idle().await.unwrap();
        store.close().await.unwrap();
        stale
    };
    let live = io.files();
    let obsolete: Vec<FileId> = stale
        .keys()
        .copied()
        .filter(|f| !live.contains_key(f))
        .collect();
    assert!(
        obsolete.iter().any(|f| matches!(f, FileId::Table(_))),
        "{obsolete:?}"
    );
    for f in &obsolete {
        io.write_file(*f, stale[f].clone());
    }

    let store = open_after_release(&io, default_opts()).await.unwrap();
    let files = io.files();
    for f in &obsolete {
        assert!(!files.contains_key(f), "{f:?} kept: {:?}", files.keys());
    }
    assert!(files.contains_key(&FileId::Current));
    assert_eq!(store.get(b"a").await.unwrap(), Some(b"new".to_vec()));
}

#[tokio::test]
async fn missing_sst_file() {
    for paranoid_checks in [true, false] {
        let io = MemFiles::new();
        let opts = default_opts().paranoid_checks(paranoid_checks);
        {
            let store = open(&io, opts.clone()).await.unwrap();
            store.put(b"foo", b"bar").await.unwrap();
            store.flush().await.unwrap();
            store.wait_idle().await.unwrap();
            store.close().await.unwrap();
        }
        let tables: Vec<FileId> = io
            .files()
            .into_keys()
            .filter(|f| matches!(f, FileId::Table(_)))
            .collect();
        assert_ne!(tables.len(), 0);
        for t in tables {
            let _ = io.remove_file(t);
        }

        let e = open_after_release(&io, opts)
            .await
            .expect_err("open must fail");
        assert!(e.to_string().contains("issing"), "{e:?}");
    }
}

#[tokio::test]
async fn recover_with_large_log_reads_everything() {
    let mut h = Harness::new().await;
    h.put(b"big1", &vec![b'1'; 200_000]).await;
    h.put(b"big2", &vec![b'2'; 200_000]).await;
    h.put(b"small3", &[b'3'; 10]).await;
    h.put(b"small4", &[b'4'; 10]).await;
    assert_eq!(h.num_files_at_level(0).await, 0);

    h.reopen_with(|o| o.write_buffer_size(100_000)).await;
    h.store().wait_idle().await.unwrap();
    assert_eq!(h.get(b"big1").await, "1".repeat(200_000));
    assert_eq!(h.get(b"big2").await, "2".repeat(200_000));
    assert_eq!(h.get(b"small3").await, "3".repeat(10));
    assert_eq!(h.get(b"small4").await, "4".repeat(10));
}

#[tokio::test]
async fn recover_with_large_log_flushes_tables() {
    let mut h = Harness::new().await;
    h.put(b"big1", &vec![b'1'; 200_000]).await;
    h.put(b"big2", &vec![b'2'; 200_000]).await;
    h.put(b"small3", &[b'3'; 10]).await;
    h.put(b"small4", &[b'4'; 10]).await;

    h.reopen_with(|o| o.write_buffer_size(100_000)).await;
    h.store().wait_idle().await.unwrap();
    let tables = h.total_table_files().await;
    assert!(tables > 1, "{tables}");
}

#[tokio::test]
async fn compactions_generate_multiple_files() {
    let h = Harness::with_opts(|o| o.write_buffer_size(100_000_000)).await;
    let mut rnd = Rnd::new(301);

    assert_eq!(h.num_files_at_level(0).await, 0);
    let mut values = Vec::new();
    for _ in 0..2 {
        values.clear();
        for i in 0..80 {
            let v = rnd.string(100_000);
            h.put(&dkey(i), &v).await;
            values.push(v);
        }
        h.store().flush().await.unwrap();
    }
    h.compact_all().await;
    h.store().wait_idle().await.unwrap();

    assert_eq!(h.num_files_at_level(0).await, 0);
    let tables = h.total_table_files().await;
    assert!(tables > 1, "{tables}");
    for (i, v) in values.iter().enumerate() {
        assert_eq!(
            &h.store().get(dkey(i)).await.unwrap().unwrap(),
            v,
            "key {i}"
        );
    }
}

#[tokio::test]
async fn repeated_writes_to_same_key() {
    let h = Harness::with_opts(|o| o.write_buffer_size(100_000)).await;
    let max_files = support::store_db::LEVELS + 12;
    let value = Rnd::new(301).string(2 * 100_000);
    for i in 0..5 * max_files {
        h.put(b"key", &value).await;
        let files = h.total_table_files().await;
        assert!(files <= max_files, "{files} files after {} writes", i + 1);
    }
}

async fn settled_reopen(h: &mut Harness, settle: bool) {
    h.reopen().await;
    if settle {
        h.store().flush().await.unwrap();
    }
}

async fn issue44_a(settle: bool) {
    let mut h = Harness::new().await;
    h.put(b"b", b"v").await;
    settled_reopen(&mut h, settle).await;
    h.delete(b"b").await;
    h.delete(b"a").await;
    settled_reopen(&mut h, settle).await;
    h.delete(b"a").await;
    settled_reopen(&mut h, settle).await;
    h.put(b"a", b"v").await;
    settled_reopen(&mut h, settle).await;
    settled_reopen(&mut h, settle).await;
    assert_eq!(h.contents().await, "(a->v)");
    h.store().wait_idle().await.unwrap();
    assert_eq!(h.contents().await, "(a->v)");
}

async fn issue44_b(settle: bool) {
    let mut h = Harness::new().await;
    h.put(b"", b"").await;
    settled_reopen(&mut h, settle).await;
    h.delete(b"e").await;
    h.put(b"", b"").await;
    settled_reopen(&mut h, settle).await;
    h.put(b"c", b"cv").await;
    settled_reopen(&mut h, settle).await;
    h.put(b"", b"").await;
    settled_reopen(&mut h, settle).await;
    h.put(b"", b"").await;
    h.store().wait_idle().await.unwrap();
    settled_reopen(&mut h, settle).await;
    h.put(b"d", b"dv").await;
    settled_reopen(&mut h, settle).await;
    h.put(b"", b"").await;
    settled_reopen(&mut h, settle).await;
    h.delete(b"d").await;
    h.delete(b"b").await;
    settled_reopen(&mut h, settle).await;
    assert_eq!(h.contents().await, "(->)(c->cv)");
    h.store().wait_idle().await.unwrap();
    assert_eq!(h.contents().await, "(->)(c->cv)");
}

#[tokio::test]
async fn l0_compaction_bug_issue44_a_with_flush_after_reopen() {
    issue44_a(true).await;
}

#[tokio::test]
async fn l0_compaction_bug_issue44_b_with_flush_after_reopen() {
    issue44_b(true).await;
}

#[tokio::test]
async fn l0_compaction_bug_issue44_a() {
    issue44_a(false).await;
}

#[tokio::test]
async fn l0_compaction_bug_issue44_b() {
    issue44_b(false).await;
}
