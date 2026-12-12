mod support;

use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Comparator, Db, ErrorKind, FilterPolicy, Options, WriteBatch, WriteOptions};
use support::store_db::{Harness, default_opts, dkey};

fn arm(flag: &AtomicBool) {
    flag.store(true, SeqCst);
}

fn disarm(flag: &AtomicBool) {
    flag.store(false, SeqCst);
}

#[tokio::test]
async fn manifest_failures_leave_data_readable_and_recoverable() {
    for failing_sync in [true, false] {
        let mut h = Harness::new().await;
        let faults = h.faults.clone();
        h.put(b"foo", b"bar").await;
        assert_eq!(h.get(b"foo").await, "bar");
        h.store().flush().await.unwrap();
        h.put(b"foo", b"bar").await;
        h.compact_mem().await;
        assert_eq!(h.get(b"foo").await, "bar");

        let flag = if failing_sync {
            &faults.fail_manifest_sync
        } else {
            &faults.fail_manifest_append
        };
        arm(flag);
        let outcome = h.store().compact_range(Some(b"a"), Some(b"z")).await;
        assert!(outcome.is_err(), "sync failure: {failing_sync}");
        assert_eq!(h.get(b"foo").await, "bar");
        h.close().await;

        disarm(flag);
        h.reopen().await;
        assert_eq!(h.get(b"foo").await, "bar", "sync failure: {failing_sync}");
    }
}

#[tokio::test]
async fn read_only_file_system_surfaces_write_errors() {
    let h = Harness::with_opts(|o| o.write_buffer_size(1000)).await;
    h.put(b"foo", b"v1").await;
    arm(&h.faults.read_only_fs);

    let bulky = vec![b'x'; 100_000];
    let mut failed = 0;
    for _ in 0..21 {
        failed += usize::from(h.store().put(b"foo", &bulky).await.is_err());
    }
    assert!(failed > 0);
    disarm(&h.faults.read_only_fs);
}

#[tokio::test]
async fn failed_synchronous_write_is_not_applied() {
    let h = Harness::new().await;
    let write = |k: &[u8], v: &[u8], sync: bool| {
        let mut wb = WriteBatch::default();
        wb.put(k, v);
        h.store().write_with(wb, WriteOptions::default().sync(sync))
    };

    arm(&h.faults.fail_data_sync);
    write(b"k1", b"v1", false).await.unwrap();
    assert_eq!(h.get(b"k1").await, "v1");

    assert!(write(b"k2", b"v2", true).await.is_err());
    assert_eq!(h.get(b"k1").await, "v1");
    assert_eq!(h.get(b"k2").await, "NOT_FOUND");

    disarm(&h.faults.fail_data_sync);
    assert!(write(b"k3", b"v3", false).await.is_err());
    for (k, expected) in [(b"k1", "v1"), (b"k2", "NOT_FOUND"), (b"k3", "NOT_FOUND")] {
        assert_eq!(h.get(k).await, expected);
    }
}

#[tokio::test]
async fn failed_log_rotation_poisons_later_writes() {
    const PAYLOAD: usize = 20_000;
    const WRITES: usize = 10;
    let h = Harness::with_opts(|o| o.write_buffer_size(PAYLOAD * WRITES / 2)).await;
    arm(&h.faults.fail_create);

    let payload = vec![b'x'; PAYLOAD];
    let mut outcome = Ok(());
    for n in 0..WRITES {
        outcome = outcome.and(h.store().put(dkey(n), &payload).await);
    }
    assert!(outcome.is_err(), "rotation failure went unnoticed");
    assert!(h.store().put(b"hello", b"world").await.is_err());
}

#[tokio::test]
async fn bloom_filter_cuts_table_reads() {
    const KEYS: usize = 10_000;
    let h = Harness::with_opts(|o| o.block_cache_capacity(0).bloom_filter(10)).await;
    let faults = &h.faults;
    arm(&faults.tally_reads);

    for n in 0..KEYS {
        h.put(&dkey(n), &dkey(n)).await;
    }
    h.compact(b"a", b"z").await;
    for n in (0..KEYS).step_by(100) {
        h.put(&dkey(n), &dkey(n)).await;
    }
    h.compact_mem().await;

    faults.read_tally.store(0, SeqCst);
    for n in 0..KEYS {
        assert_eq!(h.get(&dkey(n)).await.as_bytes(), dkey(n));
    }
    let hit_reads = faults.read_tally.load(SeqCst);
    assert!(
        (KEYS..=KEYS + KEYS / 50).contains(&hit_reads),
        "{KEYS} hits cost {hit_reads} reads"
    );

    faults.read_tally.store(0, SeqCst);
    for n in 0..KEYS {
        let absent = [dkey(n), b".missing".to_vec()].concat();
        assert_eq!(h.get(&absent).await, "NOT_FOUND");
    }
    let miss_reads = faults.read_tally.load(SeqCst);
    assert!(
        miss_reads <= KEYS * 3 / 100,
        "{KEYS} misses cost {miss_reads} reads"
    );
}

struct BracketedNumbers;

impl BracketedNumbers {
    fn decode(raw: &[u8]) -> i64 {
        let text = std::str::from_utf8(raw).unwrap();
        let inner = text
            .strip_prefix('[')
            .and_then(|t| t.strip_suffix(']'))
            .unwrap_or_else(|| panic!("unbracketed key {text:?}"));
        match inner
            .strip_prefix("0x")
            .or_else(|| inner.strip_prefix("0X"))
        {
            Some(hex) => i64::from_str_radix(hex, 16).unwrap(),
            None => inner.parse().unwrap(),
        }
    }
}

impl Comparator for BracketedNumbers {
    fn compare(&self, left: &[u8], right: &[u8]) -> Ordering {
        Self::decode(left).cmp(&Self::decode(right))
    }

    fn separator(&self, lo: &[u8], _hi: &[u8]) -> Vec<u8> {
        lo.to_vec()
    }

    fn successor(&self, k: &[u8]) -> Vec<u8> {
        k.to_vec()
    }

    fn name(&self) -> &'static str {
        "test.BracketedNumbers"
    }
}

struct AcceptAll;

impl FilterPolicy for AcceptAll {
    fn name(&self) -> &'static str {
        "test.AcceptAll"
    }

    fn build_filter(&self, _set: &[&[u8]], _out: &mut Vec<u8>) {}

    fn may_contain(&self, _k: &[u8], _bits: &[u8]) -> bool {
        true
    }
}

#[tokio::test]
async fn custom_comparator_orders_by_numeric_value() {
    let opts = default_opts()
        .comparator(BracketedNumbers)
        .filter_policy(AcceptAll)
        .write_buffer_size(1000);
    let db = Db::open_with(MemFiles::new(), opts).await.unwrap();

    db.put(b"[10]", b"ten").await.unwrap();
    db.put(b"[0x14]", b"twenty").await.unwrap();
    let probes: [(&[u8], Option<&[u8]>); 6] = [
        (b"[10]", Some(b"ten")),
        (b"[0xa]", Some(b"ten")),
        (b"[20]", Some(b"twenty")),
        (b"[0x14]", Some(b"twenty")),
        (b"[15]", None),
        (b"[0xf]", None),
    ];
    for _ in 0..2 {
        for (k, expected) in probes {
            assert_eq!(db.get(k).await.unwrap().as_deref(), expected);
        }
        db.compact_range(Some(b"[0]"), Some(b"[9999]"))
            .await
            .unwrap();
    }

    for _ in 0..2 {
        for n in 0..1000 {
            let k = format!("[{}]", n * 10).into_bytes();
            db.put(&k, &k).await.unwrap();
        }
        db.compact_range(Some(b"[0]"), Some(b"[1000000]"))
            .await
            .unwrap();
    }
}

struct Reversed;

impl Comparator for Reversed {
    fn compare(&self, left: &[u8], right: &[u8]) -> Ordering {
        right.cmp(left)
    }

    fn separator(&self, lo: &[u8], _hi: &[u8]) -> Vec<u8> {
        lo.to_vec()
    }

    fn successor(&self, k: &[u8]) -> Vec<u8> {
        k.to_vec()
    }

    fn name(&self) -> &'static str {
        "test.Reversed"
    }
}

#[tokio::test]
async fn reopening_with_a_different_comparator_is_rejected() {
    let files = MemFiles::new();
    let first = Db::open_with(files.clone(), default_opts()).await.unwrap();
    first.put(b"foo", b"bar").await.unwrap();
    first.close().await.unwrap();
    drop(first);

    let swapped: Options = default_opts().comparator(Reversed);
    let failure = loop {
        match Db::open_with(files.clone(), swapped.clone()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            res => break res.expect_err("comparator mismatch must fail the open"),
        }
    };
    assert_ne!(failure.kind(), ErrorKind::Locked);
}
