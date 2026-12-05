mod support;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, WriteBatch};
use support::special_io::{Faults, SpecialIo};

fn base_options() -> Options {
    Options::default()
        .create_if_missing(true)
        .reuse_logs(true)
        .reuse_manifest(true)
}

fn log_numbers(mem: &MemFiles) -> Vec<u64> {
    let mut out: Vec<u64> = mem
        .files()
        .keys()
        .filter_map(|f| match f {
            FileId::Log(n) => Some(n.get()),
            _ => None,
        })
        .collect();
    out.sort_unstable();
    out
}

fn num_logs(mem: &MemFiles) -> usize {
    log_numbers(mem).len()
}

fn num_tables(mem: &MemFiles) -> usize {
    mem.files()
        .keys()
        .filter(|f| matches!(f, FileId::Table(_)))
        .count()
}

fn first_log(mem: &MemFiles) -> FileId {
    mem.files()
        .keys()
        .filter_map(|f| match f {
            FileId::Log(n) => Some((n.get(), *f)),
            _ => None,
        })
        .min_by_key(|(n, _)| *n)
        .expect("no log file")
        .1
}

fn log_number(file: FileId) -> u64 {
    match file {
        FileId::Log(n) => n.get(),
        other => panic!("not a log: {other:?}"),
    }
}

fn log_after(file: FileId, by: u64) -> FileId {
    let FileId::Log(mut n) = file else {
        panic!("not a log: {file:?}")
    };
    for _ in 0..by {
        n = n.next().unwrap();
    }
    FileId::Log(n)
}

fn manifest(mem: &MemFiles) -> FileId {
    mem.files()
        .keys()
        .copied()
        .find(|f| matches!(f, FileId::Descriptor(_)))
        .expect("no manifest")
}

fn size_of(mem: &MemFiles, file: FileId) -> usize {
    mem.read_file(file).unwrap().len()
}

fn put_batch(seq: u64, key: &[u8], val: &[u8]) -> Vec<u8> {
    let mut batch = WriteBatch::default();
    batch.put(key, val);
    encode(&batch, seq)
}

fn encode(batch: &WriteBatch, seq: u64) -> Vec<u8> {
    let mut encoded = batch.as_bytes().to_vec();
    encoded[..8].copy_from_slice(&seq.to_le_bytes());
    encoded
}

fn write_log_file(mem: &MemFiles, file: FileId, records: &[Vec<u8>]) {
    const FULL: u8 = 1;
    let mut out = Vec::new();
    for payload in records {
        let mut crc_input = vec![FULL];
        crc_input.extend_from_slice(payload);
        let crc = {
            let [a, b, c, d, ..] =
                crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, &crc_input).to_le_bytes();
            u32::from_le_bytes([a, b, c, d])
        };
        let masked_crc = crc.rotate_right(15).wrapping_add(0xa282_ead8);

        out.extend_from_slice(&masked_crc.to_le_bytes());
        out.extend_from_slice(&u16::try_from(payload.len()).unwrap().to_le_bytes());
        out.push(FULL);
        out.extend_from_slice(payload);
    }
    mem.write_file(file, out);
}

async fn open_db(files: impl Files + Clone, opts: Options) -> leveldb_tokio::Result<Db> {
    loop {
        match Db::open_with(files.clone(), opts.clone()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => return other,
        }
    }
}

async fn wait_released(mem: &MemFiles) {
    loop {
        if let Ok(handle) = mem.lock() {
            drop(handle);
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

struct Harness {
    mem: MemFiles,
    store: Option<Db>,
}

impl Harness {
    async fn new() -> Harness {
        let mem = MemFiles::new();
        let store = Db::open_with(mem.clone(), base_options()).await.unwrap();
        Harness {
            mem,
            store: Some(store),
        }
    }

    async fn close(&mut self) {
        self.store = None;
        wait_released(&self.mem).await;
    }

    async fn open_opts(&mut self, opts: Options) {
        self.close().await;
        self.store = Some(open_db(self.mem.clone(), opts).await.unwrap());
    }

    async fn open(&mut self) {
        self.open_opts(base_options()).await;
        self.store().wait_idle().await.unwrap();
        assert_eq!(1, num_logs(&self.mem), "expected exactly one log file");
    }

    fn store(&self) -> &Db {
        self.store.as_ref().unwrap()
    }

    async fn compact_memtable(&self) {
        self.store().flush().await.unwrap();
    }

    async fn put(&self, k: &[u8], v: &[u8]) {
        self.store().put(k, v).await.unwrap();
    }

    async fn get(&self, k: &[u8]) -> Vec<u8> {
        self.store()
            .get(k)
            .await
            .unwrap()
            .unwrap_or_else(|| b"NOT_FOUND".to_vec())
    }
}

#[tokio::test]
async fn large_manifest_compacted() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"bar").await;
    h.close().await;
    let old_manifest = manifest(&h.mem);

    let mut contents = h.mem.read_file(old_manifest).unwrap();
    contents.resize(3 * 1_048_576, 0);
    h.mem.write_file(old_manifest, contents);

    h.open().await;
    let new_manifest = manifest(&h.mem);
    assert_ne!(old_manifest, new_manifest, "manifest must be rewritten");
    assert!(
        size_of(&h.mem, new_manifest) < 10000,
        "new manifest should be small, got {}",
        size_of(&h.mem, new_manifest)
    );
    assert_eq!(h.get(b"foo").await, b"bar");

    h.open().await;
    assert_eq!(h.get(b"foo").await, b"bar");
}

#[tokio::test]
async fn no_log_files() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"bar").await;

    h.close().await;
    let logs: Vec<FileId> = h
        .mem
        .files()
        .into_keys()
        .filter(|f| matches!(f, FileId::Log(_)))
        .collect();
    assert_eq!(1, logs.len());
    for log in logs {
        let _ = h.mem.remove_file(log);
    }

    h.open().await;
    assert_eq!(h.get(b"foo").await, b"NOT_FOUND");
    h.open().await;
    assert_eq!(h.get(b"foo").await, b"NOT_FOUND");
}

#[tokio::test]
async fn multiple_mem_tables() {
    const NUM: usize = 1000;
    let mut h = Harness::new().await;
    for i in 0..NUM {
        let buf = format!("{i:050}").into_bytes();
        h.put(&buf, &buf).await;
    }
    assert_eq!(0, num_tables(&h.mem));
    h.close().await;
    assert_eq!(0, num_tables(&h.mem));
    assert_eq!(1, num_logs(&h.mem));
    let old_log_file = first_log(&h.mem);

    let opts = base_options().write_buffer_size((NUM * 100) / 2);
    h.open_opts(opts).await;
    h.store().wait_idle().await.unwrap();
    assert!(1 <= num_tables(&h.mem), "expected a table");
    assert_eq!(1, num_logs(&h.mem));
    assert_ne!(old_log_file, first_log(&h.mem), "must not reuse log");
    for i in 0..NUM {
        let buf = format!("{i:050}").into_bytes();
        assert_eq!(h.get(&buf).await, buf, "mismatch at {i}");
    }
}

#[tokio::test]
async fn duplicate_wal_record() {
    let mut h = Harness::new().await;
    h.close().await;
    let a = put_batch(1, b"a", b"1");
    let b = put_batch(2, b"b", b"2");
    let log = first_log(&h.mem);
    write_log_file(&h.mem, log, &[a.clone(), a, b]);

    h.open().await;
    assert_eq!(h.get(b"a").await, b"1");
    assert_eq!(h.get(b"b").await, b"2");

    h.put(b"b", b"3").await;
    h.open().await;
    assert_eq!(h.get(b"a").await, b"1");
    assert_eq!(h.get(b"b").await, b"3");
}

#[tokio::test]
async fn writes_after_corrupt_batch_survive_recovery() {
    let mut h = Harness::new().await;
    h.close().await;
    let mut wrong_count = put_batch(2, b"b", b"2");
    wrong_count[8] = 2;
    let log = first_log(&h.mem);
    write_log_file(&h.mem, log, &[put_batch(1, b"a", b"1"), wrong_count]);

    h.open().await;
    assert_eq!(h.get(b"a").await, b"1");
    h.put(b"c", b"3").await;
    h.open().await;
    assert_eq!(h.get(b"a").await, b"1");
    assert_eq!(h.get(b"c").await, b"3");
}

async fn paranoid_open_error(mem: &MemFiles) -> Option<leveldb_tokio::Error> {
    let opts = base_options().paranoid_checks(true);
    open_db(mem.clone(), opts).await.err()
}

fn wrong_count_batch(seq: u64, keys: &[&[u8]]) -> Vec<u8> {
    let mut batch = WriteBatch::default();
    for key in keys {
        batch.put(key, b"v");
    }
    let mut encoded = encode(&batch, seq);
    encoded[8] += 1;
    encoded
}

fn corrupt_batch_log(h: &Harness) {
    write_log_file(
        &h.mem,
        first_log(&h.mem),
        &[
            put_batch(1, b"a", b"1"),
            wrong_count_batch(2, &[b"b"]),
            put_batch(4, b"c", b"3"),
        ],
    );
}

#[tokio::test]
async fn replay_continues_past_corrupt_batch() {
    let mut h = Harness::new().await;
    h.close().await;
    corrupt_batch_log(&h);

    h.open().await;
    assert_eq!(h.get(b"a").await, b"1");
    assert_eq!(h.get(b"b").await, b"v");
    assert_eq!(h.get(b"c").await, b"3");
}

#[tokio::test]
async fn paranoid_open_fails_on_corrupt_batch() {
    let mut h = Harness::new().await;
    h.close().await;
    corrupt_batch_log(&h);

    let err = paranoid_open_error(&h.mem)
        .await
        .expect("paranoid open must fail on a corrupt WAL");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[tokio::test]
async fn corrupt_batch_sequence_numbers_are_not_reused() {
    let mut h = Harness::new().await;
    h.close().await;
    write_log_file(
        &h.mem,
        first_log(&h.mem),
        &[
            put_batch(1, b"a", b"1"),
            wrong_count_batch(2, &[b"b", b"c"]),
        ],
    );

    h.open().await;
    h.put(b"c", b"new").await;
    h.put(b"d", b"4").await;
    h.put(b"e", b"5").await;
    assert_eq!(h.get(b"c").await, b"new");
}

fn too_small_record_log(h: &Harness) {
    write_log_file(
        &h.mem,
        first_log(&h.mem),
        &[
            put_batch(1, b"a", b"1"),
            vec![0; 5],
            put_batch(2, b"b", b"2"),
        ],
    );
}

#[tokio::test]
async fn replay_continues_past_too_small_record() {
    let mut h = Harness::new().await;
    h.close().await;
    too_small_record_log(&h);

    h.open().await;
    assert_eq!(h.get(b"a").await, b"1");
    assert_eq!(h.get(b"b").await, b"2");
}

#[tokio::test]
async fn paranoid_open_fails_on_too_small_record() {
    let mut h = Harness::new().await;
    h.close().await;
    too_small_record_log(&h);

    let err = paranoid_open_error(&h.mem)
        .await
        .expect("paranoid open must fail on a corrupt WAL");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[tokio::test]
async fn log_not_reused_after_torn_tail() {
    let b = put_batch(2, b"b", b"2");
    for keep in [3, 7 + b.len() / 2] {
        let mut h = Harness::new().await;
        h.close().await;
        let log = first_log(&h.mem);
        write_log_file(&h.mem, log, &[put_batch(1, b"a", b"1"), b.clone()]);
        let torn_len = size_of(&h.mem, log) - (7 + b.len()) + keep;
        let mut contents = h.mem.read_file(log).unwrap();
        contents.truncate(torn_len);
        h.mem.write_file(log, contents);

        h.open().await;
        assert_eq!(h.get(b"a").await, b"1", "keep={keep}");
        assert_eq!(h.get(b"b").await, b"NOT_FOUND", "keep={keep}");
        h.put(b"c", b"3").await;
        h.open().await;
        assert_eq!(h.get(b"a").await, b"1", "keep={keep}");
        assert_eq!(h.get(b"c").await, b"3", "keep={keep}");
    }
}

#[tokio::test]
async fn log_not_reused_after_dropped_record() {
    let mut h = Harness::new().await;
    for i in 0..100 {
        h.put(format!("k{i:03}").as_bytes(), &[b'v'; 1000]).await;
    }
    h.close().await;
    let log = first_log(&h.mem);
    let mut contents = h.mem.read_file(log).unwrap();
    contents[100] ^= 0xff;
    h.mem.write_file(log, contents);

    h.open().await;
    assert_ne!(log, first_log(&h.mem), "reused a log with dropped records");
    assert_eq!(h.get(b"k099").await, vec![b'v'; 1000]);
    h.put(b"after", b"1").await;
    h.open().await;
    assert_eq!(h.get(b"after").await, b"1");
    assert_eq!(h.get(b"k099").await, vec![b'v'; 1000]);
}

#[tokio::test]
async fn multiple_log_files() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"bar").await;
    h.close().await;
    assert_eq!(1, num_logs(&h.mem));

    let old_log = first_log(&h.mem);
    write_log_file(
        &h.mem,
        log_after(old_log, 1),
        &[put_batch(1000, b"hello", b"world")],
    );
    write_log_file(
        &h.mem,
        log_after(old_log, 2),
        &[put_batch(1001, b"hi", b"there")],
    );
    write_log_file(
        &h.mem,
        log_after(old_log, 3),
        &[put_batch(1002, b"foo", b"bar2")],
    );

    h.open().await;
    assert!(1 <= num_tables(&h.mem));
    let new_log = log_number(first_log(&h.mem));
    assert!(log_number(old_log) + 3 <= new_log);
    assert_eq!(h.get(b"foo").await, b"bar2");
    assert_eq!(h.get(b"hello").await, b"world");
    assert_eq!(h.get(b"hi").await, b"there");

    h.open().await;
    assert!(1 <= num_tables(&h.mem));
    assert!(new_log <= log_number(first_log(&h.mem)));
    assert_eq!(h.get(b"foo").await, b"bar2");
    assert_eq!(h.get(b"hello").await, b"world");
    assert_eq!(h.get(b"hi").await, b"there");

    h.close().await;
    write_log_file(
        &h.mem,
        log_after(old_log, 1),
        &[put_batch(2000, b"hello", b"stale write")],
    );
    h.open().await;
    assert!(1 <= num_tables(&h.mem));
    assert!(new_log <= log_number(first_log(&h.mem)));
    assert_eq!(h.get(b"foo").await, b"bar2");
    assert_eq!(h.get(b"hello").await, b"world");
    assert_eq!(h.get(b"hi").await, b"there");
}

#[tokio::test]
async fn manifest_missing() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"bar").await;
    h.close().await;

    let _ = h.mem.remove_file(manifest(&h.mem));

    let res = Db::open_with(h.mem.clone(), base_options()).await;
    assert!(res.is_err(), "open must fail when MANIFEST is missing");
}

#[tokio::test]
async fn wal_read_error_fails_open() {
    const NUM: usize = 100;
    let mut h = Harness::new().await;
    for i in 0..NUM {
        h.put(format!("key{i:04}").as_bytes(), b"value").await;
    }
    h.close().await;

    let faults = Arc::new(Faults::default());
    faults.log_read_limit.store(1000, Ordering::SeqCst);
    let failing = SpecialIo {
        base: h.mem.clone(),
        faults,
    };
    match Db::open_with(failing, base_options()).await {
        Ok(_) => panic!("open must fail when the WAL can't be read"),
        Err(err) => assert_eq!(err.kind(), ErrorKind::Io, "{err}"),
    }

    h.mem.unlock();
    h.open().await;
    for i in 0..NUM {
        assert_eq!(
            h.get(format!("key{i:04}").as_bytes()).await,
            b"value",
            "key{i:04}"
        );
    }
}

#[tokio::test]
async fn failed_open_releases_the_lock() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"bar").await;
    h.close().await;

    let faults = Arc::new(Faults::default());
    faults.log_read_limit.store(0, Ordering::SeqCst);
    let failing = SpecialIo {
        base: h.mem.clone(),
        faults,
    };
    assert!(Db::open_with(failing, base_options()).await.is_err());

    h.open().await;
    assert_eq!(h.get(b"foo").await, b"bar");
}

#[tokio::test]
async fn manifest_reused() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"bar").await;
    h.close().await;
    let old_manifest = manifest(&h.mem);
    h.open().await;
    assert_eq!(old_manifest, manifest(&h.mem));
    assert_eq!(h.get(b"foo").await, b"bar");
    h.open().await;
    assert_eq!(old_manifest, manifest(&h.mem));
    assert_eq!(h.get(b"foo").await, b"bar");
}

#[tokio::test]
async fn log_file_reuse() {
    let mut h = Harness::new().await;
    for i in 0..2 {
        h.put(b"foo", b"bar").await;
        if i == 0 {
            h.compact_memtable().await;
        }
        h.close().await;
        assert_eq!(1, num_logs(&h.mem));
        let log = first_log(&h.mem);
        let sz = size_of(&h.mem, log);
        if i == 0 {
            assert_eq!(0, sz, "log should be empty after compaction");
        } else {
            assert!(sz > 0, "log should be non-empty");
        }
        h.open().await;
        assert_eq!(1, num_logs(&h.mem));
        assert_eq!(log, first_log(&h.mem), "did not reuse log file");
        assert_eq!(h.get(b"foo").await, b"bar");
        h.open().await;
        assert_eq!(1, num_logs(&h.mem));
        assert_eq!(log, first_log(&h.mem), "did not reuse log file");
        assert_eq!(h.get(b"foo").await, b"bar");
    }
}

#[tokio::test]
async fn file_numbers_that_cannot_be_advanced() {
    use leveldb_tokio::FileNum;
    let io = MemFiles::new();
    let opts = base_options();
    drop(Db::open_with(io.clone(), opts.clone()).await.unwrap());
    wait_released(&io).await;

    for number in [u64::MAX, u64::MAX - 1] {
        let before = io.files();
        io.write_file(FileId::Log(FileNum::new(number).unwrap()), Vec::new());
        let e = open_db(io.clone(), opts.clone())
            .await
            .expect_err("no file numbers are left");
        assert_eq!(e.kind(), ErrorKind::Corruption, "{e}");
        wait_released(&io).await;
        let _ = io.remove_file(FileId::Log(FileNum::new(number).unwrap()));
        assert_eq!(io.files().keys().count(), before.keys().count());
        let store = open_db(io.clone(), opts.clone()).await.unwrap();
        store.put(b"k", b"v").await.unwrap();
        assert_eq!(store.get(b"k").await.unwrap(), Some(b"v".to_vec()));
        drop(store);
        wait_released(&io).await;
    }
}
