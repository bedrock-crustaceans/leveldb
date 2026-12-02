//! Port of upstream C++ LevelDB `db/corruption_test.cc` to `Db`.

mod support;

use leveldb_tokio::Property;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Cursor, Db, Error, ErrorKind, Options, WriteBatch, WriteOptions};
use support::special_io::{Faults, SpecialIo};

const VALUE_SIZE: usize = 1000;

fn value(k: u64) -> Vec<u8> {
    let mut state = k
        .wrapping_mul(2_862_933_555_777_941_757)
        .wrapping_add(3_037_000_493);
    let mut out = Vec::with_capacity(VALUE_SIZE);
    for _ in 0..VALUE_SIZE {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        out.push(u8::try_from((state >> 33) & 0xff).unwrap());
    }
    out
}

fn key(i: u64) -> Vec<u8> {
    format!("{i:016}").into_bytes()
}

#[derive(Clone, Copy, PartialEq)]
enum FileType {
    Log,
    Table,
    Descriptor,
}

fn number(file: FileId, filetype: FileType) -> Option<u64> {
    match (file, filetype) {
        (FileId::Log(n), FileType::Log)
        | (FileId::Table(n), FileType::Table)
        | (FileId::Descriptor(n), FileType::Descriptor) => Some(n.get()),
        _ => None,
    }
}

fn base_options() -> Options {
    Options::default()
        .create_if_missing(true)
        .no_compression()
        .verify_checksums(true)
}

struct Corrupter {
    mem: MemFiles,
    faults: Arc<Faults>,
    store: Option<Db>,
    opts: Options,
}

impl Corrupter {
    async fn new() -> Corrupter {
        let mut c = Corrupter {
            mem: MemFiles::new(),
            faults: Arc::new(Faults::default()),
            store: None,
            opts: base_options(),
        };
        c.reopen().await;
        c
    }

    fn io(&self) -> SpecialIo {
        SpecialIo {
            base: self.mem.clone(),
            faults: self.faults.clone(),
        }
    }

    fn store(&self) -> &Db {
        self.store.as_ref().unwrap()
    }

    async fn close(&mut self) {
        self.store = None;
        loop {
            if let Ok(handle) = self.mem.lock() {
                drop(handle);
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn try_reopen(&mut self) -> leveldb_tokio::Result<()> {
        self.close().await;
        let store = loop {
            match Db::open_with(self.io(), self.opts.clone()).await {
                Err(e) if e.kind() == ErrorKind::Locked => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                other => break other?,
            }
        };
        self.store = Some(store);
        Ok(())
    }

    async fn reopen(&mut self) {
        self.try_reopen().await.expect("reopen failed");
    }

    async fn build(&self, n: u64) {
        for i in 0..n {
            let mut batch = WriteBatch::default();
            batch.put(&key(i), &value(i));
            let sync = WriteOptions { sync: i == n - 1 };
            self.store().write_with(batch, sync).await.unwrap();
        }
    }

    async fn check(&self, min_expected: u64, max_expected: u64) {
        let mut next_expected: u64 = 0;
        let mut missed: u64 = 0;
        let mut bad_keys = 0u64;
        let mut bad_values = 0u64;
        let mut correct: u64 = 0;

        let iter = self.store().cursor().await.unwrap();
        let mut entry = iter.seek_to_first().await.unwrap_or(None);
        while let Some((k, v)) = entry {
            entry = iter.advance().await.unwrap_or(None);
            if k.is_empty() || k == b"~" {
                continue;
            }
            let parsed = std::str::from_utf8(&k)
                .ok()
                .and_then(|s| s.parse::<u64>().ok());
            match parsed {
                Some(num) if num >= next_expected => {
                    missed += num - next_expected;
                    next_expected = num + 1;
                    if v == value(num) {
                        correct += 1;
                    } else {
                        bad_values += 1;
                    }
                }
                _ => bad_keys += 1,
            }
        }
        eprintln!(
            "expected={min_expected}..{max_expected}; got={correct}; bad_keys={bad_keys}; bad_values={bad_values}; missed={missed}"
        );
        assert!(
            min_expected <= correct,
            "min_expected {min_expected} > correct {correct}"
        );
        assert!(
            correct <= max_expected,
            "correct {correct} > max_expected {max_expected}"
        );
    }

    async fn compact_mem(&self) {
        self.store().flush().await.unwrap();
        self.store().wait_idle().await.unwrap();
    }

    async fn compact_all(&self) {
        self.store().compact_range(None, None).await.unwrap();
    }

    fn table_files(&self) -> Vec<u64> {
        let mut tables: Vec<u64> = self
            .mem
            .files()
            .keys()
            .filter_map(|f| number(*f, FileType::Table))
            .collect();
        tables.sort_unstable();
        tables
    }

    /// Flips the top bit of `bytes_to_corrupt` bytes at `offset` (negative: from the end) of the
    /// latest file of the given type.
    fn corrupt(&self, filetype: FileType, offset: i64, bytes_to_corrupt: usize) {
        let id = self
            .mem
            .files()
            .keys()
            .filter_map(|f| number(*f, filetype).map(|n| (n, *f)))
            .max_by_key(|(n, _)| *n)
            .expect("no file of requested type to corrupt")
            .1;
        let mut contents = self.mem.read_file(id).unwrap();
        let file_size = i64::try_from(contents.len()).unwrap();

        let mut offset = offset;
        if offset < 0 {
            offset = if -offset > file_size {
                0
            } else {
                offset + file_size
            };
        }
        let offset = usize::try_from(offset.min(file_size)).unwrap();
        let bytes = bytes_to_corrupt.min(contents.len() - offset);
        for b in contents.iter_mut().skip(offset).take(bytes) {
            *b ^= 0x80;
        }
        self.mem.write_file(id, contents);
    }
}

#[tokio::test]
async fn recovery() {
    let mut c = Corrupter::new().await;
    c.build(100).await;
    c.check(100, 100).await;
    c.close().await;
    c.corrupt(FileType::Log, 19, 1);
    c.corrupt(FileType::Log, 32 * 1024 + 1000, 1);
    c.reopen().await;
    c.check(36, 36).await;
}

#[tokio::test]
async fn recover_write_error() {
    let mut c = Corrupter::new().await;
    c.faults.writable_file_error.store(true, Ordering::SeqCst);
    assert!(c.try_reopen().await.is_err());
}

#[tokio::test]
async fn new_file_error_during_write() {
    let mut c = Corrupter::new().await;
    c.faults.writable_file_error.store(true, Ordering::SeqCst);
    let num = 3 + (4 << 20) / VALUE_SIZE;
    let mut status = Ok(());
    for _ in 0..num {
        let mut batch = WriteBatch::default();
        batch.put(b"a", &value(100));
        status = c.store().write(batch).await;
        if status.is_err() {
            break;
        }
    }
    if status.is_ok() {
        status = c.store().wait_idle().await;
    }
    assert!(status.is_err());
    assert!(c.faults.num_writable_file_errors.load(Ordering::SeqCst) >= 1);
    c.faults.writable_file_error.store(false, Ordering::SeqCst);
    c.reopen().await;
}

#[tokio::test]
async fn wal_corruption_is_survived_without_paranoid_checks() {
    let mut c = Corrupter::new().await;
    c.build(100).await;
    c.close().await;
    c.corrupt(FileType::Log, -1, 1);
    c.reopen().await;
    c.check(99, 99).await;
}

#[tokio::test]
async fn wal_corruption_fails_open_with_paranoid_checks() {
    let mut c = Corrupter::new().await;
    c.build(100).await;
    c.close().await;
    c.corrupt(FileType::Log, -1, 1);

    c.opts = c.opts.clone().paranoid_checks(true);
    let err = c
        .try_reopen()
        .await
        .expect_err("paranoid reopen must fail with a corrupt WAL record");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");

    c.opts = c.opts.clone().paranoid_checks(false);
    c.reopen().await;
    c.check(99, 99).await;
}

#[tokio::test]
async fn sequence_number_recovery() {
    let mut c = Corrupter::new().await;
    for v in ["v1", "v2", "v3", "v4", "v5"] {
        c.store().put(b"foo", v.as_bytes()).await.unwrap();
    }
    c.reopen().await;
    assert_eq!(
        c.store().get(b"foo").await.unwrap().as_deref(),
        Some(&b"v5"[..])
    );
    c.store().put(b"foo", b"v6").await.unwrap();
    assert_eq!(
        c.store().get(b"foo").await.unwrap().as_deref(),
        Some(&b"v6"[..])
    );
    c.reopen().await;
    assert_eq!(
        c.store().get(b"foo").await.unwrap().as_deref(),
        Some(&b"v6"[..])
    );
}

#[tokio::test]
async fn corrupted_descriptor() {
    let mut c = Corrupter::new().await;
    c.store().put(b"foo", b"hello").await.unwrap();
    c.compact_mem().await;
    c.compact_all().await;

    c.close().await;
    c.corrupt(FileType::Descriptor, 0, 1000);
    assert!(
        c.try_reopen().await.is_err(),
        "reopen must fail with corrupted descriptor"
    );
}

#[tokio::test]
async fn corrupted_descriptor_last_record() {
    let mut c = Corrupter::new().await;
    c.store().put(b"foo", b"hello").await.unwrap();
    c.compact_mem().await;
    c.close().await;

    c.corrupt(FileType::Descriptor, -1, 1);
    let err = c
        .try_reopen()
        .await
        .expect_err("reopen must fail with a corrupt MANIFEST record");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
    assert!(err.message().contains("checksum mismatch"), "{err}");
}

#[tokio::test]
async fn table_file() {
    let mut c = Corrupter::new().await;
    c.opts = c.opts.clone().verify_checksums(false);
    c.reopen().await;
    c.build(100).await;
    c.compact_mem().await;
    c.compact_all().await;

    c.close().await;
    c.corrupt(FileType::Table, 100, 1);
    c.reopen().await;
    c.check(90, 99).await;
}

async fn count_entries(iter: &Cursor, forward: bool) -> (u64, Option<Error>) {
    let mut n = 0;
    let mut entry = if forward {
        iter.seek_to_first()
    } else {
        iter.seek_to_last()
    };
    loop {
        match entry.await {
            Ok(Some(_)) => n += 1,
            Ok(None) => return (n, None),
            Err(e) => return (n, Some(e)),
        }
        entry = if forward {
            iter.advance()
        } else {
            iter.retreat()
        };
    }
}

#[tokio::test]
async fn table_file_iteration_reports_corruption() {
    let mut c = Corrupter::new().await;
    c.build(100).await;
    c.compact_mem().await;
    c.compact_all().await;
    let iter = c.store().cursor().await.unwrap();
    assert_eq!(count_entries(&iter, true).await, (100, None));
    drop(iter);

    c.close().await;
    c.corrupt(FileType::Table, i64::try_from(50 * VALUE_SIZE).unwrap(), 1);
    c.reopen().await;
    for forward in [true, false] {
        let iter = c.store().cursor().await.unwrap();
        let (n, err) = count_entries(&iter, forward).await;
        assert!(0 < n && n < 100, "{n} entries before the corrupt block");
        let err = err.expect("the corrupt block must be reported");
        assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");

        let step = if forward {
            iter.advance()
        } else {
            iter.retreat()
        };
        assert!(
            !matches!(step.await, Ok(Some(_))),
            "the iterator yielded an entry after the error"
        );
    }
}

#[tokio::test]
async fn iteration_never_yields_stale_versions() {
    let mut c = Corrupter::new().await;
    for i in 0..100 {
        c.store().put(key(i), [b'o'; 500]).await.unwrap();
    }
    c.store().flush().await.unwrap();
    c.store().compact_range(None, None).await.unwrap();
    for i in 0..100 {
        c.store().put(key(i), [b'n'; 500]).await.unwrap();
    }
    c.store().flush().await.unwrap();
    c.store().wait_idle().await.unwrap();
    c.close().await;
    c.corrupt(FileType::Table, 20000, 1);
    c.reopen().await;
    for forward in [true, false] {
        let iter = c.store().cursor().await.unwrap();
        let mut entry = if forward {
            iter.seek_to_first()
        } else {
            iter.seek_to_last()
        };
        let err = loop {
            match entry.await {
                Ok(Some((k, v))) => {
                    assert_eq!(v[0], b'n', "stale value of {k:?} (forward: {forward})");
                }
                Ok(None) => panic!("the corrupt block must be reported"),
                Err(e) => break e,
            }
            entry = if forward {
                iter.advance()
            } else {
                iter.retreat()
            };
        };
        assert_eq!(err.kind(), ErrorKind::Corruption);
    }
}

#[tokio::test]
async fn reverse_iteration_does_not_yield_key_cut_short() {
    let mut c = Corrupter::new().await;
    c.opts = c.opts.clone().block_size(4096);
    c.reopen().await;
    for v in 0..20u8 {
        c.store().put(b"k", [b'a' + v; VALUE_SIZE]).await.unwrap();
    }
    c.store().flush().await.unwrap();
    c.store().wait_idle().await.unwrap();
    c.close().await;
    c.corrupt(FileType::Table, 100, 1);
    c.reopen().await;

    let iter = c.store().cursor().await.unwrap();
    let err = iter
        .seek_to_last()
        .await
        .expect_err("the corrupt block must be reported");
    assert_eq!(err.kind(), ErrorKind::Corruption);
}

#[tokio::test]
async fn next_reports_the_read_error() {
    let mut c = Corrupter::new().await;
    c.build(100).await;
    c.compact_mem().await;
    c.close().await;
    c.corrupt(FileType::Table, i64::try_from(50 * VALUE_SIZE).unwrap(), 1);
    c.reopen().await;

    let iter = c.store().cursor().await.unwrap();
    let mut n = 0;
    let mut entry = iter.seek_to_first();
    let err = loop {
        match entry.await {
            Ok(Some(_)) => n += 1,
            Ok(None) => panic!("the read error must be reported"),
            Err(e) => break e,
        }
        entry = iter.advance();
    };
    assert!(0 < n && n < 100, "{n} entries before the error");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[tokio::test]
async fn table_file_index_data() {
    let mut c = Corrupter::new().await;
    c.build(10000).await;
    c.compact_mem().await;

    c.close().await;
    c.corrupt(FileType::Table, -2000, 500);
    c.reopen().await;
    c.check(5000, 9999).await;
}

#[tokio::test]
async fn compaction_input_error() {
    let mut c = Corrupter::new().await;
    c.opts = c.opts.clone().verify_checksums(false);
    c.reopen().await;
    c.build(10).await;
    c.compact_mem().await;
    assert_eq!(
        c.store()
            .property(Property::NumFilesAtLevel(2))
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );

    c.close().await;
    c.corrupt(FileType::Table, 100, 1);
    c.reopen().await;
    c.check(5, 9).await;

    c.build(10000).await;
    c.store().wait_idle().await.unwrap();
    c.check(10000, 10000).await;
}

async fn compaction_input_error_paranoid(verify_checksums: bool) {
    let mut c = Corrupter::new().await;
    c.opts = c.opts.clone().paranoid_checks(true);
    c.opts = c.opts.clone().verify_checksums(verify_checksums);
    c.opts = c.opts.clone().write_buffer_size(512 << 10);
    c.reopen().await;

    for _ in 0..2 {
        c.build(10).await;
        c.compact_mem().await;
        c.close().await;
        c.corrupt(FileType::Table, 100, 1);
        c.reopen().await;
    }
    let err = c
        .store()
        .compact_range(None, None)
        .await
        .expect_err("compacting a corrupt table must fail");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");

    assert!(
        c.store().put(key(5), value(5)).await.is_err(),
        "write did not fail in corrupted paranoid db"
    );
}

#[tokio::test]
async fn compaction_input_error_paranoid_verifies_checksums() {
    compaction_input_error_paranoid(false).await;
}

#[tokio::test]
async fn compaction_input_error_paranoid_default_checksums() {
    compaction_input_error_paranoid(true).await;
}

#[tokio::test]
async fn compaction_input_error_keeps_inputs() {
    let mut c = Corrupter::new().await;
    for _ in 0..2 {
        c.build(100).await;
        c.compact_mem().await;
    }
    c.close().await;
    c.corrupt(FileType::Table, i64::try_from(50 * VALUE_SIZE).unwrap(), 1);
    c.reopen().await;
    let tables = c.table_files();
    assert_eq!(tables.len(), 2);

    let err = c
        .store()
        .compact_range(None, None)
        .await
        .expect_err("compacting a corrupt table must fail");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
    assert_eq!(c.table_files(), tables);
    assert_eq!(c.store().put(b"k", b"v").await.unwrap_err(), err);

    c.reopen().await;
    let mut readable = 0;
    for i in 0..100 {
        if matches!(c.store().get(key(i)).await, Ok(Some(_))) {
            readable += 1;
        }
    }
    assert!(readable >= 95, "only {readable} keys readable");
}

#[tokio::test]
async fn unrelated_keys() {
    let mut c = Corrupter::new().await;
    c.build(10).await;
    c.compact_mem().await;
    c.close().await;
    c.corrupt(FileType::Table, 100, 1);
    c.reopen().await;

    c.store().put(key(1000), value(1000)).await.unwrap();
    assert_eq!(
        c.store().get(key(1000)).await.unwrap().as_deref(),
        Some(value(1000).as_slice())
    );
    c.compact_mem().await;
    assert_eq!(
        c.store().get(key(1000)).await.unwrap().as_deref(),
        Some(value(1000).as_slice())
    );
}
