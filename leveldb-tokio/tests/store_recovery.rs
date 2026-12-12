#![allow(clippy::disallowed_methods)]

mod support;

use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, Error, ErrorKind, FileNum, Options, Result, WriteBatch};
use support::special_io::{Faults, SpecialIo};

const GONE: &[u8] = b"NOT_FOUND";

fn reuse_opts() -> Options {
    Options::default()
        .create_if_missing(true)
        .reuse_logs(true)
        .reuse_manifest(true)
}

fn logs_in(mem: &MemFiles) -> Vec<(u64, FileId)> {
    let mut logs: Vec<(u64, FileId)> = mem
        .files()
        .keys()
        .filter_map(|id| match id {
            FileId::Log(n) => Some((n.get(), *id)),
            _ => None,
        })
        .collect();
    logs.sort_unstable_by_key(|(n, _)| *n);
    logs
}

fn log_count(mem: &MemFiles) -> usize {
    logs_in(mem).len()
}

fn table_count(mem: &MemFiles) -> usize {
    mem.files()
        .keys()
        .filter(|id| matches!(id, FileId::Table(_)))
        .count()
}

fn oldest_log(mem: &MemFiles) -> FileId {
    logs_in(mem).first().expect("no log file").1
}

fn log_serial(id: FileId) -> u64 {
    match id {
        FileId::Log(n) => n.get(),
        other => panic!("{other:?} is not a log"),
    }
}

fn log_ahead_of(id: FileId, steps: u64) -> FileId {
    let FileId::Log(mut n) = id else {
        panic!("{id:?} is not a log")
    };
    for _ in 0..steps {
        n = n.next().unwrap();
    }
    FileId::Log(n)
}

fn current_manifest(mem: &MemFiles) -> FileId {
    mem.files()
        .keys()
        .copied()
        .find(|id| matches!(id, FileId::Descriptor(_)))
        .expect("no manifest")
}

fn byte_len(mem: &MemFiles, id: FileId) -> usize {
    mem.read_file(id).unwrap().len()
}

fn record_with_seq(batch: &WriteBatch, seq: u64) -> Vec<u8> {
    let mut raw = batch.as_bytes().to_vec();
    raw[..8].copy_from_slice(&seq.to_le_bytes());
    raw
}

fn put_record(seq: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut batch = WriteBatch::default();
    batch.put(key, value);
    record_with_seq(&batch, seq)
}

fn miscounted_record(seq: u64, keys: &[&[u8]]) -> Vec<u8> {
    let mut batch = WriteBatch::default();
    for key in keys {
        batch.put(key, b"v");
    }
    let mut raw = record_with_seq(&batch, seq);
    raw[8] += 1;
    raw
}

fn install_log(mem: &MemFiles, id: FileId, records: &[Vec<u8>]) {
    const WHOLE: u8 = 1;
    let mut image = Vec::new();
    for body in records {
        let checksum = crc32c::crc32c(&[&[WHOLE][..], body].concat());
        let masked = checksum.rotate_right(15).wrapping_add(0xa282_ead8);
        image.extend_from_slice(&masked.to_le_bytes());
        image.extend_from_slice(&u16::try_from(body.len()).unwrap().to_le_bytes());
        image.push(WHOLE);
        image.extend_from_slice(body);
    }
    mem.write_file(id, image);
}

async fn open_patiently(files: impl Files + Clone, opts: Options) -> Result<Db> {
    loop {
        match Db::open_with(files.clone(), opts.clone()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            res => return res,
        }
    }
}

async fn lock_released(mem: &MemFiles) {
    while mem.lock().is_err() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

struct Bench {
    mem: MemFiles,
    db: Option<Db>,
}

impl Bench {
    async fn new() -> Bench {
        let mem = MemFiles::new();
        let db = Db::open_with(mem.clone(), reuse_opts()).await.unwrap();
        Bench { mem, db: Some(db) }
    }

    async fn stopped() -> Bench {
        let mut bench = Bench::new().await;
        bench.shut().await;
        bench
    }

    async fn shut(&mut self) {
        self.db = None;
        lock_released(&self.mem).await;
    }

    async fn restart_with(&mut self, opts: Options) {
        self.shut().await;
        self.db = Some(open_patiently(self.mem.clone(), opts).await.unwrap());
    }

    async fn restart(&mut self) {
        self.restart_with(reuse_opts()).await;
        self.db().wait_idle().await.unwrap();
        assert_eq!(log_count(&self.mem), 1, "expected a single log file");
    }

    fn db(&self) -> &Db {
        self.db.as_ref().unwrap()
    }

    async fn put(&self, k: &[u8], v: &[u8]) {
        self.db().put(k, v).await.unwrap();
    }

    async fn get(&self, k: &[u8]) -> Vec<u8> {
        self.db()
            .get(k)
            .await
            .unwrap()
            .unwrap_or_else(|| GONE.to_vec())
    }

    async fn expect(&self, pairs: &[(&[u8], &[u8])]) {
        for (k, v) in pairs {
            assert_eq!(self.get(k).await, *v, "key {}", String::from_utf8_lossy(k));
        }
    }

    fn replace_oldest_log(&self, records: &[Vec<u8>]) -> FileId {
        let id = oldest_log(&self.mem);
        install_log(&self.mem, id, records);
        id
    }
}

async fn paranoid_open_error(mem: &MemFiles) -> Error {
    let opts = reuse_opts().paranoid_checks(true);
    open_patiently(mem.clone(), opts)
        .await
        .expect_err("paranoid open must reject the log")
}

#[tokio::test]
async fn oversized_manifest_is_rewritten_on_open() {
    let mut bench = Bench::new().await;
    bench.put(b"foo", b"bar").await;
    bench.shut().await;
    let before = current_manifest(&bench.mem);

    let mut padded = bench.mem.read_file(before).unwrap();
    padded.resize(3 * 1_048_576, 0);
    bench.mem.write_file(before, padded);

    for round in 0..2 {
        bench.restart().await;
        let after = current_manifest(&bench.mem);
        if round == 0 {
            assert_ne!(before, after, "manifest was not rewritten");
            let size = byte_len(&bench.mem, after);
            assert!(size < 10_000, "rewritten manifest is {size} bytes");
        }
        bench.expect(&[(b"foo", b"bar")]).await;
    }
}

#[tokio::test]
async fn open_without_any_log_loses_unflushed_writes() {
    let mut bench = Bench::new().await;
    bench.put(b"foo", b"bar").await;
    bench.shut().await;

    let logs = logs_in(&bench.mem);
    assert_eq!(logs.len(), 1);
    for (_, id) in logs {
        let _ = bench.mem.remove_file(id);
    }

    for _ in 0..2 {
        bench.restart().await;
        bench.expect(&[(b"foo", GONE)]).await;
    }
}

#[tokio::test]
async fn oversized_log_replays_into_several_tables() {
    const ROWS: usize = 1000;
    let padded = |n: usize| format!("{n:050}").into_bytes();
    let mut bench = Bench::new().await;
    for n in 0..ROWS {
        bench.put(&padded(n), &padded(n)).await;
    }
    bench.shut().await;
    assert_eq!(table_count(&bench.mem), 0);
    assert_eq!(log_count(&bench.mem), 1);
    let original = oldest_log(&bench.mem);

    bench
        .restart_with(reuse_opts().write_buffer_size(ROWS * 50))
        .await;
    bench.db().wait_idle().await.unwrap();
    assert!(table_count(&bench.mem) >= 1);
    assert_eq!(log_count(&bench.mem), 1);
    assert_ne!(original, oldest_log(&bench.mem), "log was reused");
    for n in 0..ROWS {
        assert_eq!(bench.get(&padded(n)).await, padded(n), "row {n}");
    }
}

#[tokio::test]
async fn repeated_log_records_replay_idempotently() {
    let mut bench = Bench::stopped().await;
    let first = put_record(1, b"a", b"1");
    let second = put_record(2, b"b", b"2");
    bench.replace_oldest_log(&[first.clone(), first, second]);

    bench.restart().await;
    bench.expect(&[(b"a", b"1"), (b"b", b"2")]).await;
    bench.put(b"b", b"3").await;
    bench.restart().await;
    bench.expect(&[(b"a", b"1"), (b"b", b"3")]).await;
}

#[tokio::test]
async fn writes_after_a_miscounted_final_batch_survive_recovery() {
    let mut bench = Bench::stopped().await;
    let mut miscounted = put_record(2, b"b", b"2");
    miscounted[8] = 2;
    bench.replace_oldest_log(&[put_record(1, b"a", b"1"), miscounted]);

    bench.restart().await;
    bench.expect(&[(b"a", b"1")]).await;
    bench.put(b"c", b"3").await;
    bench.restart().await;
    bench.expect(&[(b"a", b"1"), (b"c", b"3")]).await;
}

fn log_with_miscounted_middle() -> [Vec<u8>; 3] {
    [
        put_record(1, b"a", b"1"),
        miscounted_record(2, &[b"b"]),
        put_record(4, b"c", b"3"),
    ]
}

fn log_with_runt_middle() -> [Vec<u8>; 3] {
    [
        put_record(1, b"a", b"1"),
        vec![0; 5],
        put_record(2, b"b", b"2"),
    ]
}

#[tokio::test]
async fn lenient_replay_skips_a_miscounted_batch() {
    let mut bench = Bench::stopped().await;
    bench.replace_oldest_log(&log_with_miscounted_middle());
    bench.restart().await;
    bench
        .expect(&[(b"a", b"1"), (b"b", b"v"), (b"c", b"3")])
        .await;
}

#[tokio::test]
async fn paranoid_replay_rejects_a_miscounted_batch() {
    let bench = Bench::stopped().await;
    bench.replace_oldest_log(&log_with_miscounted_middle());
    let err = paranoid_open_error(&bench.mem).await;
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[tokio::test]
async fn sequence_numbers_of_skipped_batches_are_not_reissued() {
    let mut bench = Bench::stopped().await;
    bench.replace_oldest_log(&[
        put_record(1, b"a", b"1"),
        miscounted_record(2, &[b"b", b"c"]),
    ]);

    bench.restart().await;
    bench.put(b"c", b"new").await;
    bench.put(b"d", b"4").await;
    bench.put(b"e", b"5").await;
    bench.expect(&[(b"c", b"new")]).await;
}

#[tokio::test]
async fn lenient_replay_skips_a_runt_record() {
    let mut bench = Bench::stopped().await;
    bench.replace_oldest_log(&log_with_runt_middle());
    bench.restart().await;
    bench.expect(&[(b"a", b"1"), (b"b", b"2")]).await;
}

#[tokio::test]
async fn paranoid_replay_rejects_a_runt_record() {
    let bench = Bench::stopped().await;
    bench.replace_oldest_log(&log_with_runt_middle());
    let err = paranoid_open_error(&bench.mem).await;
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[tokio::test]
async fn torn_log_tail_forces_a_fresh_log() {
    let tail = put_record(2, b"b", b"2");
    let header = 7;
    for surviving in [3, header + tail.len() / 2] {
        let mut bench = Bench::stopped().await;
        let log = bench.replace_oldest_log(&[put_record(1, b"a", b"1"), tail.clone()]);
        let torn = byte_len(&bench.mem, log) - (header + tail.len()) + surviving;
        let mut image = bench.mem.read_file(log).unwrap();
        image.truncate(torn);
        bench.mem.write_file(log, image);

        bench.restart().await;
        bench.expect(&[(b"a", b"1"), (b"b", GONE)]).await;
        bench.put(b"c", b"3").await;
        bench.restart().await;
        bench.expect(&[(b"a", b"1"), (b"c", b"3")]).await;
    }
}

#[tokio::test]
async fn log_with_a_dropped_record_is_not_reused() {
    let mut bench = Bench::new().await;
    for n in 0..100 {
        bench
            .put(format!("k{n:03}").as_bytes(), &[b'v'; 1000])
            .await;
    }
    bench.shut().await;
    let log = oldest_log(&bench.mem);
    let mut image = bench.mem.read_file(log).unwrap();
    image[100] ^= 0xff;
    bench.mem.write_file(log, image);

    bench.restart().await;
    assert_ne!(log, oldest_log(&bench.mem), "damaged log was reused");
    bench.expect(&[(b"k099", &[b'v'; 1000])]).await;
    bench.put(b"after", b"1").await;
    bench.restart().await;
    bench
        .expect(&[(b"after", b"1"), (b"k099", &[b'v'; 1000])])
        .await;
}

#[tokio::test]
async fn several_leftover_logs_are_replayed_in_order() {
    let mut bench = Bench::new().await;
    bench.put(b"foo", b"bar").await;
    bench.shut().await;
    assert_eq!(log_count(&bench.mem), 1);

    let original = oldest_log(&bench.mem);
    let extra = [
        (1, 1000, &b"hello"[..], &b"world"[..]),
        (2, 1001, b"hi", b"there"),
        (3, 1002, b"foo", b"bar2"),
    ];
    for (ahead, seq, k, v) in extra {
        install_log(
            &bench.mem,
            log_ahead_of(original, ahead),
            &[put_record(seq, k, v)],
        );
    }
    let settled: [(&[u8], &[u8]); 3] = [(b"foo", b"bar2"), (b"hello", b"world"), (b"hi", b"there")];

    bench.restart().await;
    assert!(table_count(&bench.mem) >= 1);
    let fresh = log_serial(oldest_log(&bench.mem));
    assert!(log_serial(original) + 3 <= fresh);
    bench.expect(&settled).await;

    bench.restart().await;
    assert!(table_count(&bench.mem) >= 1);
    assert!(fresh <= log_serial(oldest_log(&bench.mem)));
    bench.expect(&settled).await;

    bench.shut().await;
    install_log(
        &bench.mem,
        log_ahead_of(original, 1),
        &[put_record(2000, b"hello", b"stale write")],
    );
    bench.restart().await;
    assert!(table_count(&bench.mem) >= 1);
    assert!(fresh <= log_serial(oldest_log(&bench.mem)));
    bench.expect(&settled).await;
}

#[tokio::test]
async fn open_fails_without_a_manifest() {
    let mut bench = Bench::new().await;
    bench.put(b"foo", b"bar").await;
    bench.shut().await;

    let _ = bench.mem.remove_file(current_manifest(&bench.mem));
    assert!(
        Db::open_with(bench.mem.clone(), reuse_opts())
            .await
            .is_err()
    );
}

fn unreadable_logs(mem: &MemFiles, cap: usize) -> SpecialIo {
    let faults = Arc::new(Faults::default());
    faults.log_read_cap.store(cap, SeqCst);
    SpecialIo {
        base: mem.clone(),
        faults,
    }
}

#[tokio::test]
async fn log_read_failure_aborts_open_without_data_loss() {
    const ROWS: usize = 100;
    let name = |n: usize| format!("key{n:04}").into_bytes();
    let mut bench = Bench::new().await;
    for n in 0..ROWS {
        bench.put(&name(n), b"value").await;
    }
    bench.shut().await;

    match Db::open_with(unreadable_logs(&bench.mem, 1000), reuse_opts()).await {
        Ok(_) => panic!("open must fail when the log is unreadable"),
        Err(err) => assert_eq!(err.kind(), ErrorKind::Io, "{err}"),
    }

    bench.mem.unlock();
    bench.restart().await;
    for n in 0..ROWS {
        assert_eq!(bench.get(&name(n)).await, b"value", "row {n}");
    }
}

#[tokio::test]
async fn failed_open_gives_the_lock_back() {
    let mut bench = Bench::new().await;
    bench.put(b"foo", b"bar").await;
    bench.shut().await;

    assert!(
        Db::open_with(unreadable_logs(&bench.mem, 0), reuse_opts())
            .await
            .is_err()
    );

    bench.restart().await;
    bench.expect(&[(b"foo", b"bar")]).await;
}

#[tokio::test]
async fn manifest_is_kept_across_reopens() {
    let mut bench = Bench::new().await;
    bench.put(b"foo", b"bar").await;
    bench.shut().await;
    let original = current_manifest(&bench.mem);
    for _ in 0..2 {
        bench.restart().await;
        assert_eq!(original, current_manifest(&bench.mem));
        bench.expect(&[(b"foo", b"bar")]).await;
    }
}

#[tokio::test]
async fn empty_and_nonempty_logs_are_both_reused() {
    let mut bench = Bench::new().await;
    for after_flush in [true, false] {
        bench.put(b"foo", b"bar").await;
        if after_flush {
            bench.db().flush().await.unwrap();
        }
        bench.shut().await;
        assert_eq!(log_count(&bench.mem), 1);
        let log = oldest_log(&bench.mem);
        let size = byte_len(&bench.mem, log);
        assert_eq!(size == 0, after_flush, "log size {size}");

        for _ in 0..2 {
            bench.restart().await;
            assert_eq!(log, oldest_log(&bench.mem), "log was not reused");
            bench.expect(&[(b"foo", b"bar")]).await;
        }
    }
}

#[tokio::test]
async fn exhausted_file_numbers_fail_open_cleanly() {
    let files = MemFiles::new();
    let opts = reuse_opts();
    drop(Db::open_with(files.clone(), opts.clone()).await.unwrap());
    lock_released(&files).await;

    for serial in [u64::MAX, u64::MAX - 1] {
        let planted = FileId::Log(FileNum::new(serial).unwrap());
        let population = files.files().len();
        files.write_file(planted, Vec::new());
        let err = open_patiently(files.clone(), opts.clone())
            .await
            .expect_err("no file numbers are left");
        assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
        lock_released(&files).await;

        let _ = files.remove_file(planted);
        assert_eq!(files.files().len(), population);
        let db = open_patiently(files.clone(), opts.clone()).await.unwrap();
        db.put(b"k", b"v").await.unwrap();
        assert_eq!(db.get(b"k").await.unwrap(), Some(b"v".to_vec()));
        drop(db);
        lock_released(&files).await;
    }
}
