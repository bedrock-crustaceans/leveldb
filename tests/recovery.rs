//! Port of upstream C++ LevelDB `db/recovery_test.cc`.
//!
//! Exercises the WAL/manifest recovery matrix. The C++ `RecoveryTest` fixture
//! defaults `reuse_logs = true`; our port splits that into two flags
//! (`reuse_logs` and `reuse_manifest`, both defaulting to FALSE), so the tests
//! set them explicitly to mirror the C++ "reuse on" default. All file-level
//! inspection (counting log/table files, resolving the live MANIFEST) is done
//! through the public `Env` API against a shared `MemEnv`.
//!
//! Adaptation notes:
//!   * `DBImpl::TEST_CompactMemTable()` -> `flush()` + `maybe_compact()`.
//!   * `MakeLogFile` uses the internal `log::Writer`, which is not public, so
//!     `write_log_file` encodes the log records by hand.
//!   * `CanAppend()` is always true for `MemEnv` (it implements
//!     `open_appendable_file`), so the C++ "skip if !CanAppend" guards are
//!     dropped.
//!
//! Every recovery_test.cc case is ported. The tests after them cover WAL
//! replay edge cases and `repair_db`, which has no C++ test suite.

mod support;

use std::io::{Read, Write};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use rusty_leveldb::env::Env;
use rusty_leveldb::{repair_db, CompactionMode, MemEnv, Options, StatusCode, WriteBatch, DB};
use support::SpecialEnv;

const DBNAME: &str = "recovery_test";

fn base_options(env: Arc<MemEnv>) -> Options {
    Options {
        env,
        create_if_missing: true,
        reuse_logs: true,
        reuse_manifest: true,
        // Inline keeps flush/compaction synchronous and deterministic.
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    }
}

// --- File-level inspection helpers (via the public Env) ---------------------

/// Returns the numbers of all files in the DB directory whose name ends with
/// `.<ext>` (e.g. "log", "ldb").
fn files_with_ext(env: &MemEnv, ext: &str) -> Vec<u64> {
    let suffix = format!(".{}", ext);
    let mut out = vec![];
    for child in env.children(Path::new(DBNAME)).unwrap() {
        let name = child.to_string_lossy().to_string();
        if let Some(stem) = name.strip_suffix(&suffix) {
            if let Ok(n) = stem.parse::<u64>() {
                out.push(n);
            }
        }
    }
    out.sort_unstable();
    out
}

fn num_logs(env: &MemEnv) -> usize {
    files_with_ext(env, "log").len()
}

fn num_tables(env: &MemEnv) -> usize {
    files_with_ext(env, "ldb").len()
}

fn first_log_file(env: &MemEnv) -> u64 {
    files_with_ext(env, "log")[0]
}

/// Reads CURRENT and returns the absolute path of the live MANIFEST file.
fn manifest_file_name(env: &MemEnv) -> String {
    let mut current = String::new();
    env.open_sequential_file(&Path::new(DBNAME).join("CURRENT"))
        .unwrap()
        .read_to_string(&mut current)
        .unwrap();
    let current = current.trim_end_matches('\n');
    format!("{}/{}", DBNAME, current)
}

fn file_size(env: &MemEnv, fname: &str) -> usize {
    env.size_of(Path::new(fname)).unwrap()
}

/// Encodes a batch that puts `key` = `val` at sequence `seq`.
fn put_batch(seq: u64, key: &[u8], val: &[u8]) -> Vec<u8> {
    let mut batch = WriteBatch::default();
    batch.put(key, val);
    encode(&batch, seq)
}

/// Returns `batch`'s serialized form with `seq` in its header's 8-byte sequence number.
fn encode(batch: &WriteBatch, seq: u64) -> Vec<u8> {
    let mut encoded = batch.as_bytes().to_vec();
    encoded[..8].copy_from_slice(&seq.to_le_bytes());
    encoded
}

/// Writes log file `num` holding each of `records` as a single FULL record of the log format.
/// The records must all fit in the first 32KiB block.
fn write_log_file(env: &MemEnv, num: u64, records: &[Vec<u8>]) {
    const FULL: u8 = 1;
    let mut f = env
        .open_writable_file(&Path::new(DBNAME).join(format!("{:06}.log", num)))
        .unwrap();
    for payload in records {
        let mut crc_input = vec![FULL];
        crc_input.extend_from_slice(payload);
        let crc = crc32c::crc32c(&crc_input);
        let masked_crc = ((crc >> 15) | (crc << 17)).wrapping_add(0xa282ead8);

        f.write_all(&masked_crc.to_le_bytes()).unwrap();
        f.write_all(&(payload.len() as u16).to_le_bytes()).unwrap();
        f.write_all(&[FULL]).unwrap();
        f.write_all(payload).unwrap();
    }
    f.flush().unwrap();
}

// --- Test harness -----------------------------------------------------------

struct Harness {
    env: Arc<MemEnv>,
    db: Option<DB>,
}

impl Harness {
    fn new() -> Harness {
        let env = Arc::new(MemEnv::new());
        let db = DB::open(DBNAME, base_options(env.clone())).unwrap();
        Harness { env, db: Some(db) }
    }

    fn close(&mut self) {
        self.db = None;
    }

    fn open_opts(&mut self, opts: Options) {
        self.close();
        self.db = Some(DB::open(DBNAME, opts).unwrap());
    }

    fn open(&mut self) {
        let opts = base_options(self.env.clone());
        self.open_opts(opts);
        // The C++ Open() asserts exactly one live log file after recovery.
        assert_eq!(1, num_logs(&self.env), "expected exactly one log file");
    }

    fn put(&self, k: &[u8], v: &[u8]) {
        self.db.as_ref().unwrap().put(k, v).unwrap();
    }

    /// Mirrors the C++ Get: returns "NOT_FOUND" as bytes when absent.
    fn get(&self, k: &[u8]) -> Vec<u8> {
        match self.db.as_ref().unwrap().get(k) {
            Some(v) => v,
            None => b"NOT_FOUND".to_vec(),
        }
    }

    fn compact_memtable(&self) {
        let db = self.db.as_ref().unwrap();
        db.flush().unwrap();
        db.maybe_compact().unwrap();
    }
}

// --- Tests ------------------------------------------------------------------

#[test]
fn manifest_reused() {
    let mut h = Harness::new();
    h.put(b"foo", b"bar");
    h.close();
    let old_manifest = manifest_file_name(&h.env);
    h.open();
    assert_eq!(old_manifest, manifest_file_name(&h.env));
    assert_eq!(h.get(b"foo"), b"bar");
    h.open();
    assert_eq!(old_manifest, manifest_file_name(&h.env));
    assert_eq!(h.get(b"foo"), b"bar");
}

#[test]
fn large_manifest_compacted() {
    let mut h = Harness::new();
    h.put(b"foo", b"bar");
    h.close();
    let old_manifest = manifest_file_name(&h.env);

    // Pad the manifest with zeroes to make it very big (> 3MiB).
    {
        let len = file_size(&h.env, &old_manifest);
        let mut f = h
            .env
            .open_appendable_file(Path::new(&old_manifest))
            .unwrap();
        let zeroes = vec![0u8; 3 * 1048576 - len];
        f.write_all(&zeroes).unwrap();
        f.flush().unwrap();
    }

    h.open();
    let new_manifest = manifest_file_name(&h.env);
    assert_ne!(old_manifest, new_manifest, "manifest must be rewritten");
    assert!(
        file_size(&h.env, &new_manifest) < 10000,
        "new manifest should be small, got {}",
        file_size(&h.env, &new_manifest)
    );
    assert_eq!(h.get(b"foo"), b"bar");

    h.open();
    assert_eq!(new_manifest, manifest_file_name(&h.env));
    assert_eq!(h.get(b"foo"), b"bar");
}

#[test]
fn no_log_files() {
    let mut h = Harness::new();
    h.put(b"foo", b"bar");

    // Remove all log files (close first so they are not held open).
    h.close();
    let logs = files_with_ext(&h.env, "log");
    assert_eq!(1, logs.len());
    for n in &logs {
        h.env
            .delete(&Path::new(DBNAME).join(format!("{:06}.log", n)))
            .unwrap();
    }

    h.open();
    assert_eq!(h.get(b"foo"), b"NOT_FOUND");
    h.open();
    assert_eq!(h.get(b"foo"), b"NOT_FOUND");
}

#[test]
fn log_file_reuse() {
    let mut h = Harness::new();
    for i in 0..2 {
        h.put(b"foo", b"bar");
        if i == 0 {
            // Compact to ensure the current log is empty.
            h.compact_memtable();
        }
        h.close();
        assert_eq!(1, num_logs(&h.env));
        let number = first_log_file(&h.env);
        let sz = file_size(&h.env, &format!("{}/{:06}.log", DBNAME, number));
        if i == 0 {
            assert_eq!(0, sz, "log should be empty after compaction");
        } else {
            assert!(sz > 0, "log should be non-empty");
        }
        h.open();
        assert_eq!(1, num_logs(&h.env));
        assert_eq!(number, first_log_file(&h.env), "did not reuse log file");
        assert_eq!(h.get(b"foo"), b"bar");
        h.open();
        assert_eq!(1, num_logs(&h.env));
        assert_eq!(number, first_log_file(&h.env), "did not reuse log file");
        assert_eq!(h.get(b"foo"), b"bar");
    }
}

#[test]
fn multiple_mem_tables() {
    let mut h = Harness::new();
    const NUM: usize = 1000;
    for i in 0..NUM {
        let buf = format!("{:050}", i).into_bytes();
        h.put(&buf, &buf);
    }
    assert_eq!(0, num_tables(&h.env));
    h.close();
    assert_eq!(0, num_tables(&h.env));
    assert_eq!(1, num_logs(&h.env));
    let old_log_file = first_log_file(&h.env);

    // Force creation of multiple memtables by reducing the write buffer size.
    let opts = Options {
        write_buffer_size: (NUM * 100) / 2,
        ..base_options(h.env.clone())
    };
    h.open_opts(opts);
    assert!(2 <= num_tables(&h.env), "expected >= 2 tables");
    assert_eq!(1, num_logs(&h.env));
    assert_ne!(old_log_file, first_log_file(&h.env), "must not reuse log");
    for i in 0..NUM {
        let buf = format!("{:050}", i).into_bytes();
        assert_eq!(h.get(&buf), buf, "mismatch at {}", i);
    }
}

/// A WAL holding the same batch twice (e.g. a retried append) repeats every (key, sequence) pair.
/// Release builds of C++ LevelDB replay it and the records after it; so must we, without
/// panicking the memtable insert.
#[test]
fn duplicate_wal_record() {
    let mut h = Harness::new();
    h.close();
    let a = put_batch(1, b"a", b"1");
    let b = put_batch(2, b"b", b"2");
    let log = first_log_file(&h.env);
    write_log_file(&h.env, log, &[a.clone(), a, b]);

    h.open();
    assert_eq!(first_log_file(&h.env), log);
    assert_eq!(h.get(b"a"), b"1");
    assert_eq!(h.get(b"b"), b"2");

    // The batch after the duplicate advanced the sequence number, so this write is not shadowed;
    // the log was reused, so it survives the next recovery.
    h.put(b"b", b"3");
    h.open();
    assert_eq!(h.get(b"a"), b"1");
    assert_eq!(h.get(b"b"), b"3");
}

/// Writes appended to a reused log holding a corrupt batch must survive the next recovery.
#[test]
fn writes_after_corrupt_batch_survive_recovery() {
    let mut h = Harness::new();
    h.close();
    let mut wrong_count = put_batch(2, b"b", b"2");
    wrong_count[8] = 2; // The fixed32 count follows the 8-byte sequence number.
    let log = first_log_file(&h.env);
    write_log_file(&h.env, log, &[put_batch(1, b"a", b"1"), wrong_count]);

    h.open();
    assert_eq!(first_log_file(&h.env), log);
    assert_eq!(h.get(b"a"), b"1");
    h.put(b"c", b"3");
    h.open();
    assert_eq!(h.get(b"a"), b"1");
    assert_eq!(h.get(b"c"), b"3");
}

/// Opens the DB with `paranoid_checks` and expects recovery to fail with a Corruption error.
fn assert_paranoid_open_fails(env: &Arc<MemEnv>) {
    let opts = Options {
        paranoid_checks: true,
        ..base_options(env.clone())
    };
    match DB::open(DBNAME, opts) {
        Ok(_) => panic!("paranoid open must fail on a corrupt WAL"),
        Err(e) => assert_eq!(e.code, StatusCode::Corruption, "{e}"),
    }
}

/// Returns a batch at `seq` putting each of `keys` (with value b"v"), whose count field claims
/// one entry more than it holds.
fn wrong_count_batch(seq: u64, keys: &[&[u8]]) -> Vec<u8> {
    let mut batch = WriteBatch::default();
    for key in keys {
        batch.put(key, b"v");
    }
    let mut encoded = encode(&batch, seq);
    encoded[8] += 1; // The fixed32 count follows the 8-byte sequence number.
    encoded
}

#[test]
fn replay_continues_past_corrupt_batch_unless_paranoid() {
    let mut h = Harness::new();
    h.close();
    write_log_file(
        &h.env,
        first_log_file(&h.env),
        &[
            put_batch(1, b"a", b"1"),
            wrong_count_batch(2, &[b"b"]),
            put_batch(4, b"c", b"3"),
        ],
    );

    assert_paranoid_open_fails(&h.env);

    h.open();
    assert_eq!(h.get(b"a"), b"1");
    assert_eq!(h.get(b"b"), b"v");
    assert_eq!(h.get(b"c"), b"3");
}

#[test]
fn corrupt_batch_sequence_numbers_are_not_reused() {
    let mut h = Harness::new();
    h.close();
    write_log_file(
        &h.env,
        first_log_file(&h.env),
        &[
            put_batch(1, b"a", b"1"),
            wrong_count_batch(2, &[b"b", b"c"]),
        ],
    );

    h.open();
    // "c" was replayed at sequence 3. Unless the corrupt batch advanced the last sequence number,
    // this write would get sequence 2 and be shadowed by it once later writes make sequence 3
    // visible.
    h.put(b"c", b"new");
    h.put(b"d", b"4");
    h.put(b"e", b"5");
    assert_eq!(h.get(b"c"), b"new");
}

#[test]
fn replay_continues_past_too_small_record_unless_paranoid() {
    let mut h = Harness::new();
    h.close();
    write_log_file(
        &h.env,
        first_log_file(&h.env),
        &[
            put_batch(1, b"a", b"1"),
            vec![0; 5],
            put_batch(2, b"b", b"2"),
        ],
    );

    assert_paranoid_open_fails(&h.env);

    h.open();
    assert_eq!(h.get(b"a"), b"1");
    assert_eq!(h.get(b"b"), b"2");
}

/// A log whose last record was torn by a crash must not be reused: the torn record reads as the
/// end of the log, but once writes are appended after it, its header frames them as its payload
/// and they are lost on the next recovery.
#[test]
fn log_not_reused_after_torn_tail() {
    let b = put_batch(2, b"b", b"2");
    // Cut inside the record header, and inside its payload.
    for keep in [3, 7 + b.len() / 2] {
        let mut h = Harness::new();
        h.close();
        let log = first_log_file(&h.env);
        write_log_file(&h.env, log, &[put_batch(1, b"a", b"1"), b.clone()]);
        let fname = format!("{}/{:06}.log", DBNAME, log);
        let torn_len = file_size(&h.env, &fname) - (7 + b.len()) + keep;
        let mut contents = vec![];
        h.env
            .open_sequential_file(Path::new(&fname))
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        let mut f = h.env.open_writable_file(Path::new(&fname)).unwrap();
        f.write_all(&contents[..torn_len]).unwrap();
        f.flush().unwrap();
        drop(f);

        h.open();
        assert_eq!(h.get(b"a"), b"1", "keep={keep}");
        assert_eq!(h.get(b"b"), b"NOT_FOUND", "keep={keep}");
        h.put(b"c", b"3");
        h.open();
        assert_eq!(h.get(b"a"), b"1", "keep={keep}");
        assert_eq!(h.get(b"c"), b"3", "keep={keep}");
    }
}

/// A log the reader had to drop corrupt records from is not reused even if its tail is intact:
/// recovery writes what it could read to a table and starts a fresh log.
#[test]
fn log_not_reused_after_dropped_record() {
    let mut h = Harness::new();
    // Enough to span several 32 KiB log blocks.
    for i in 0..100 {
        h.put(format!("k{i:03}").as_bytes(), &[b'v'; 1000]);
    }
    h.close();
    let log = first_log_file(&h.env);
    let fname = format!("{}/{:06}.log", DBNAME, log);
    let mut contents = vec![];
    h.env
        .open_sequential_file(Path::new(&fname))
        .unwrap()
        .read_to_end(&mut contents)
        .unwrap();
    contents[100] ^= 0xff; // Inside the first record's payload.
    let mut f = h.env.open_writable_file(Path::new(&fname)).unwrap();
    f.write_all(&contents).unwrap();
    f.flush().unwrap();
    drop(f);

    h.open();
    assert_ne!(
        log,
        first_log_file(&h.env),
        "reused a log with dropped records"
    );
    assert_eq!(h.get(b"k099"), vec![b'v'; 1000]);
    h.put(b"after", b"1");
    h.open();
    assert_eq!(h.get(b"after"), b"1");
    assert_eq!(h.get(b"k099"), vec![b'v'; 1000]);
}

#[test]
fn multiple_log_files() {
    let mut h = Harness::new();
    h.put(b"foo", b"bar");
    h.close();
    assert_eq!(1, num_logs(&h.env));

    // Make a bunch of uncompacted log files.
    let old_log = first_log_file(&h.env);
    write_log_file(&h.env, old_log + 1, &[put_batch(1000, b"hello", b"world")]);
    write_log_file(&h.env, old_log + 2, &[put_batch(1001, b"hi", b"there")]);
    write_log_file(&h.env, old_log + 3, &[put_batch(1002, b"foo", b"bar2")]);

    // Recover and check that all log files were processed.
    h.open();
    assert!(1 <= num_tables(&h.env));
    let new_log = first_log_file(&h.env);
    assert!(old_log + 3 <= new_log);
    assert_eq!(h.get(b"foo"), b"bar2");
    assert_eq!(h.get(b"hello"), b"world");
    assert_eq!(h.get(b"hi"), b"there");

    // Test that previous recovery produced recoverable state.
    h.open();
    assert!(1 <= num_tables(&h.env));
    assert_eq!(new_log, first_log_file(&h.env));
    assert_eq!(h.get(b"foo"), b"bar2");
    assert_eq!(h.get(b"hello"), b"world");
    assert_eq!(h.get(b"hi"), b"there");

    // Check that introducing an older log file does not cause it to be re-read.
    h.close();
    write_log_file(
        &h.env,
        old_log + 1,
        &[put_batch(2000, b"hello", b"stale write")],
    );
    h.open();
    assert!(1 <= num_tables(&h.env));
    assert_eq!(new_log, first_log_file(&h.env));
    assert_eq!(h.get(b"foo"), b"bar2");
    assert_eq!(h.get(b"hello"), b"world");
    assert_eq!(h.get(b"hi"), b"there");
}

#[test]
fn manifest_missing() {
    let mut h = Harness::new();
    h.put(b"foo", b"bar");
    h.close();

    let manifest = manifest_file_name(&h.env);
    h.env.delete(Path::new(&manifest)).unwrap();

    // Opening with the MANIFEST removed must fail (Corruption in C++).
    let res = DB::open(DBNAME, base_options(h.env.clone()));
    assert!(res.is_err(), "open must fail when MANIFEST is missing");
}

// A WAL that can't be read must fail the open: replaying only its readable prefix would flush
// that prefix to a table and then delete the log, losing the rest for good.
#[test]
fn wal_read_error_fails_open() {
    const NUM: usize = 100;
    let mut h = Harness::new();
    for i in 0..NUM {
        h.put(format!("key{i:04}").as_bytes(), b"value");
    }
    h.close();

    let failing = SpecialEnv::new(h.env.clone());
    failing.faults.log_read_limit.store(1000, Ordering::SeqCst);
    let opts = Options {
        env: Arc::new(failing),
        reuse_logs: false,
        ..base_options(h.env.clone())
    };
    match DB::open(DBNAME, opts) {
        Ok(_) => panic!("open must fail when the WAL can't be read"),
        Err(err) => assert_eq!(err.code, StatusCode::IOError, "{err}"),
    }

    h.open();
    for i in 0..NUM {
        assert_eq!(
            h.get(format!("key{i:04}").as_bytes()),
            b"value",
            "key{i:04}"
        );
    }
}

// --- repair_db (not in recovery_test.cc) --------------------------------------

fn write_file(env: &MemEnv, name: &str, contents: &[u8]) {
    let mut f = env
        .open_writable_file(&Path::new(DBNAME).join(name))
        .unwrap();
    f.write_all(contents).unwrap();
    f.flush().unwrap();
}

/// Logs are converted in log-number order whatever order the directory lists them in, so the
/// table made from an older log never shadows a newer log's value.
#[test]
fn repair_converts_logs_in_number_order() {
    let mut h = Harness::new();
    h.close();
    for n in files_with_ext(&h.env, "log") {
        h.env
            .delete(&Path::new(DBNAME).join(format!("{:06}.log", n)))
            .unwrap();
    }
    for i in 0..10u64 {
        let value = format!("v{i}");
        write_log_file(
            &h.env,
            100 + i,
            &[put_batch(10 + i, b"k", value.as_bytes())],
        );
    }

    let reversed = SpecialEnv::new(h.env.clone());
    reversed
        .faults
        .reverse_children
        .store(true, Ordering::SeqCst);
    let opts = Options {
        env: Arc::new(reversed),
        ..base_options(h.env.clone())
    };
    repair_db(DBNAME, opts).unwrap();

    h.open();
    assert_eq!(h.get(b"k"), b"v9");
}

/// Files named like database files but holding garbage are skipped, not fatal.
#[test]
fn repair_ignores_garbage_files() {
    let mut h = Harness::new();
    for i in 0..50 {
        h.put(format!("k{i:03}").as_bytes(), b"v");
    }
    h.compact_memtable();
    h.put(b"inlog", b"v");
    h.close();

    write_file(&h.env, "000500.ldb", b"");
    write_file(
        &h.env,
        "000501.ldb",
        b"garbage garbage garbage garbage garbage",
    );
    write_file(&h.env, "000502.log", b"\x00\x01\x02garbage");
    write_file(&h.env, "000503.sst", &[0xff; 4096]);
    write_file(&h.env, "MANIFEST-000999", b"not a manifest");
    repair_db(DBNAME, base_options(h.env.clone())).unwrap();

    h.open();
    for i in 0..50 {
        assert_eq!(h.get(format!("k{i:03}").as_bytes()), b"v", "k{i:03}");
    }
    assert_eq!(h.get(b"inlog"), b"v");
}

/// A deletion still only in the log hides the value the tables hold for its key.
#[test]
fn repair_applies_logged_deletions_to_tables() {
    let mut h = Harness::new();
    h.put(b"a", b"1");
    h.put(b"b", b"2");
    h.compact_memtable();
    h.db.as_ref().unwrap().delete(b"a").unwrap();
    h.close();

    repair_db(DBNAME, base_options(h.env.clone())).unwrap();

    h.open();
    assert_eq!(h.get(b"a"), b"NOT_FOUND");
    assert_eq!(h.get(b"b"), b"2");
}

// A WAL-like file numbered `u64::MAX` is no database file: no number follows it, so a database
// never allocates it. One numbered just below uses up the numbers, so opening fails. Neither may
// panic.
#[test]
fn file_numbers_that_cannot_be_advanced() {
    let env = Arc::new(MemEnv::new());
    let opt = Options {
        reuse_logs: false,
        ..base_options(env.clone())
    };
    DB::open(DBNAME, opt.clone()).unwrap().close().unwrap();

    write_log_file(&env, u64::MAX, &[]);
    let db = DB::open(DBNAME, opt.clone()).unwrap();
    db.put(b"k", b"v").unwrap();
    db.close().unwrap();
    repair_db(DBNAME, opt.clone()).unwrap();
    let db = DB::open(DBNAME, opt.clone()).unwrap();
    assert_eq!(db.get(b"k").as_deref(), Some(&b"v"[..]));
    db.close().unwrap();

    write_log_file(&env, u64::MAX - 1, &[]);
    let e = DB::open(DBNAME, opt.clone())
        .err()
        .expect("no file numbers are left");
    assert_eq!(e.code, StatusCode::Corruption, "{e}");
    repair_db(DBNAME, opt).unwrap();
}
