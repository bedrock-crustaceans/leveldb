//! Port of the fault-injection, bloom filter and comparator cases of upstream C++ LevelDB
//! `db/db_test.cc` to `Db`. The fixture lives in `support/store_db.rs`.

mod support;

use std::cmp::Ordering;

use std::sync::atomic::Ordering as AtomicOrdering;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Cmp, Db, FilterPolicy, WriteBatch, WriteOptions};
use support::store_db::{Harness, dkey};

#[tokio::test]
async fn manifest_write_error() {
    for iter in 0..2 {
        let mut h = Harness::new().await;
        let faults = h.faults.clone();
        h.put(b"foo", b"bar").await;
        assert_eq!(h.get(b"foo").await, "bar");
        h.store().flush().await.unwrap();
        h.put(b"foo", b"bar").await;
        h.compact_mem().await;
        assert_eq!(h.get(b"foo").await, "bar");

        let fault = if iter == 0 {
            &faults.manifest_sync_error
        } else {
            &faults.manifest_write_error
        };
        fault.store(true, AtomicOrdering::SeqCst);
        assert!(
            h.store()
                .compact_range(Some(&b"a"[..]), Some(&b"z"[..]))
                .await
                .is_err(),
            "iter {iter}"
        );
        assert_eq!(h.get(b"foo").await, "bar");
        h.close().await;

        fault.store(false, AtomicOrdering::SeqCst);
        h.reopen().await;
        assert_eq!(h.get(b"foo").await, "bar", "iter {iter}");
    }
}

#[tokio::test]
async fn non_writable_file_system() {
    let h = Harness::with_opts(|o| o.write_buffer_size(1000)).await;
    h.put(b"foo", b"v1").await;
    h.faults.non_writable.store(true, AtomicOrdering::SeqCst);
    let big = vec![b'x'; 100_000];
    let mut errors = 0;
    for _ in 0..20 {
        if h.store().put(b"foo", &big).await.is_err() {
            errors += 1;
        }
    }
    assert!(errors > 0);
    h.faults.non_writable.store(false, AtomicOrdering::SeqCst);
}

#[tokio::test]
async fn write_sync_error() {
    let h = Harness::new().await;
    let faults = &h.faults;
    let put = |k: &[u8], v: &[u8], sync: bool| {
        let mut batch = WriteBatch::default();
        batch.put(k, v);
        h.store().write_with(batch, WriteOptions { sync })
    };

    faults.data_sync_error.store(true, AtomicOrdering::SeqCst);

    put(b"k1", b"v1", false).await.unwrap();
    assert_eq!(h.get(b"k1").await, "v1");

    assert!(put(b"k2", b"v2", true).await.is_err());
    assert_eq!(h.get(b"k1").await, "v1");
    assert_eq!(h.get(b"k2").await, "NOT_FOUND");

    faults.data_sync_error.store(false, AtomicOrdering::SeqCst);

    assert!(put(b"k3", b"v3", false).await.is_err());
    assert_eq!(h.get(b"k1").await, "v1");
    assert_eq!(h.get(b"k2").await, "NOT_FOUND");
    assert_eq!(h.get(b"k3").await, "NOT_FOUND");
}

/// The store has no `Close()` to fail, so the memtable switch fails creating the next log.
#[tokio::test]
async fn log_close_error() {
    const VALUE_SIZE: usize = 20000;
    const WRITE_COUNT: usize = 10;
    let h = Harness::with_opts(|o| o.write_buffer_size(VALUE_SIZE * WRITE_COUNT / 2)).await;
    h.faults
        .writable_file_error
        .store(true, AtomicOrdering::SeqCst);

    let value = vec![b'x'; VALUE_SIZE];
    let mut status = Ok(());
    for i in 0..WRITE_COUNT {
        if status.is_ok() {
            status = h.store().put(dkey(i), &value).await;
        }
    }
    assert!(
        status.is_err(),
        "succeeded even after the log switch failed"
    );
    assert!(
        h.store().put(b"hello", b"world").await.is_err(),
        "write succeeded after the log switch failed"
    );
}

#[tokio::test]
async fn bloom_filter() {
    const N: usize = 10_000;
    let h = Harness::with_opts(|o| o.block_cache_capacity(0).bloom_filter(10)).await;
    let faults = &h.faults;
    faults
        .count_random_reads
        .store(true, AtomicOrdering::SeqCst);

    for i in 0..N {
        h.put(&dkey(i), &dkey(i)).await;
    }
    h.compact(b"a", b"z").await;
    for i in (0..N).step_by(100) {
        h.put(&dkey(i), &dkey(i)).await;
    }
    h.compact_mem().await;

    faults.random_reads.store(0, AtomicOrdering::SeqCst);
    for i in 0..N {
        assert_eq!(h.get(&dkey(i)).await.as_bytes(), dkey(i));
    }
    let reads = faults.random_reads.load(AtomicOrdering::SeqCst);
    assert!(
        (N..=N + 2 * N / 100).contains(&reads),
        "{N} present => {reads} reads"
    );

    faults.random_reads.store(0, AtomicOrdering::SeqCst);
    for i in 0..N {
        let mut key = dkey(i);
        key.extend_from_slice(b".missing");
        assert_eq!(h.get(&key).await, "NOT_FOUND");
    }
    let reads = faults.random_reads.load(AtomicOrdering::SeqCst);
    assert!(reads <= 3 * N / 100, "{N} missing => {reads} reads");
}

/// A pluggable numeric comparator: keys look like "[<int>]" (decimal or 0x hex) and compare by
/// numeric value. Mirrors the C++ `CustomComparator` test.
struct NumberComparator;

impl NumberComparator {
    fn to_number(x: &[u8]) -> i64 {
        assert!(
            x.len() >= 2 && x[0] == b'[' && x[x.len() - 1] == b']',
            "bad key {x:?}"
        );
        let inner = std::str::from_utf8(&x[1..x.len() - 1]).unwrap();
        if let Some(hex) = inner
            .strip_prefix("0x")
            .or_else(|| inner.strip_prefix("0X"))
        {
            i64::from_str_radix(hex, 16).unwrap()
        } else {
            inner.parse::<i64>().unwrap()
        }
    }
}

impl Cmp for NumberComparator {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        Self::to_number(a).cmp(&Self::to_number(b))
    }
    fn find_shortest_sep(&self, from: &[u8], _to: &[u8]) -> Vec<u8> {
        from.to_vec()
    }
    fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
        key.to_vec()
    }
    fn id(&self) -> &'static str {
        "test.NumberComparator"
    }
}

/// No-op filter policy (bloom filters can't be used with a custom comparator whose distinct byte
/// encodings map to the same logical key).
struct NoFilter;

impl FilterPolicy for NoFilter {
    fn name(&self) -> &'static str {
        "leveldb.NoFilter"
    }
    fn create_filter(&self, _keys: &[&[u8]], _dst: &mut Vec<u8>) {}
    fn key_may_match(&self, _key: &[u8], _filter: &[u8]) -> bool {
        true
    }
}

#[tokio::test]
async fn custom_comparator() {
    let opts = support::store_db::default_opts()
        .comparator(NumberComparator)
        .filter_policy(NoFilter)
        .write_buffer_size(1000);
    let store = Db::open_with(MemFiles::new(), opts).await.unwrap();

    store.put(b"[10]", b"ten").await.unwrap();
    store.put(b"[0x14]", b"twenty").await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            store.get(b"[10]").await.unwrap().as_deref(),
            Some(&b"ten"[..])
        );
        assert_eq!(
            store.get(b"[0xa]").await.unwrap().as_deref(),
            Some(&b"ten"[..])
        );
        assert_eq!(
            store.get(b"[20]").await.unwrap().as_deref(),
            Some(&b"twenty"[..])
        );
        assert_eq!(
            store.get(b"[0x14]").await.unwrap().as_deref(),
            Some(&b"twenty"[..])
        );
        assert_eq!(store.get(b"[15]").await.unwrap(), None);
        assert_eq!(store.get(b"[0xf]").await.unwrap(), None);
        store
            .compact_range(Some(&b"[0]"[..]), Some(&b"[9999]"[..]))
            .await
            .unwrap();
    }

    for _ in 0..2 {
        for i in 0..1000 {
            let buf = format!("[{}]", i * 10).into_bytes();
            store.put(&buf, &buf).await.unwrap();
        }
        store
            .compact_range(Some(&b"[0]"[..]), Some(&b"[1000000]"[..]))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn comparator_check() {
    struct NewComparator;
    impl Cmp for NewComparator {
        fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
            a.cmp(b)
        }
        fn find_shortest_sep(&self, from: &[u8], _to: &[u8]) -> Vec<u8> {
            from.to_vec()
        }
        fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
            key.to_vec()
        }
        fn id(&self) -> &'static str {
            "leveldb.NewComparator"
        }
    }

    let io = MemFiles::new();
    {
        let store = Db::open_with(io.clone(), support::store_db::default_opts())
            .await
            .unwrap();
        store.put(b"foo", b"bar").await.unwrap();
        store.close().await.unwrap();
    }
    let opts = support::store_db::default_opts().comparator(NewComparator);
    let error = loop {
        match Db::open_with(io.clone(), opts.clone()).await {
            Err(e) if e.kind() == leveldb_tokio::ErrorKind::Locked => {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            other => {
                break other.expect_err("reopen with a different comparator must fail");
            }
        }
    };
    assert_ne!(error.kind(), leveldb_tokio::ErrorKind::Locked);
}
