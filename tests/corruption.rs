//! Port of upstream C++ LevelDB `db/corruption_test.cc`.
//!
//! Corrupts on-disk files (WAL, table, MANIFEST) through the public `Env` and
//! verifies the DB's degradation / recovery behavior.
//!
//! Every `corruption_test.cc` case is ported.
//!
//! Adaptation notes:
//!   * The C++ fixture's `test::ErrorEnv` is `support::SpecialEnv`, whose
//!     `writable_file_error` flag fails the creation of writable files.
//!   * `Property("leveldb.num-files-at-level N")` -> `get_property`.
//!   * C++ reads skip block checksums by default (`ReadOptions`), compactions
//!     included unless `paranoid_checks` is set; ours verify them unless
//!     `verify_checksums` is off. Ports whose bounds depend on reading through
//!     a corrupt block (`TableFile`, `CompactionInputError`) turn it off.
//!   * Survivor-count bounds: our port lands exactly where C++ does -- the
//!     table-corruption cases (Check(90,99)->99, Check(95,99)->98) and even the
//!     WAL-corruption `Recovery` case (Check(36,36)->36) match, since we share
//!     the 32KiB WAL block layout and the same block-skip recovery behaviour.
//!     All bounds are kept verbatim from the C++ test.
//!   * `TEST_CompactMemTable` -> `flush()+maybe_compact()`; `TEST_CompactRange`
//!     over a level -> `compact_range` over the full key range.

mod support;

use std::io::Read;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use rusty_leveldb::env::Env;
use rusty_leveldb::{CompactionMode, MemEnv, Options, StatusCode, WriteBatch, DB};
use support::SpecialEnv;

const VALUE_SIZE: usize = 1000;
const DBNAME: &str = "corruption_test";

// Deterministic value generator, seeded by the key index. Build() and Check()
// use the same function, so the exact byte sequence is irrelevant as long as it
// is reproducible (mirrors C++ Value(k) = RandomString(Random(k), 1000)).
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

fn base_options(env: Arc<SpecialEnv>) -> Options {
    Options {
        env,
        create_if_missing: true,
        reuse_logs: false,
        reuse_manifest: false,
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    }
}

struct Corrupter {
    env: Arc<SpecialEnv>,
    db: Option<DB>,
    opts: Options,
}

impl Corrupter {
    fn new() -> Corrupter {
        let env = Arc::new(SpecialEnv::new(Arc::new(MemEnv::new())));
        let opts = base_options(env.clone());
        let db = DB::open(DBNAME, opts.clone()).unwrap();
        Corrupter {
            env,
            db: Some(db),
            opts,
        }
    }

    fn try_reopen(&mut self) -> rusty_leveldb::Result<()> {
        self.db = None;
        match DB::open(DBNAME, self.opts.clone()) {
            Ok(db) => {
                self.db = Some(db);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn reopen(&mut self) {
        self.try_reopen().expect("reopen failed");
    }

    fn repair(&mut self) {
        self.db = None;
        rusty_leveldb::repair_db(DBNAME, self.opts.clone()).expect("repair failed");
    }

    fn build(&self, n: u64) {
        let db = self.db.as_ref().unwrap();
        for i in 0..n {
            let mut batch = rusty_leveldb::WriteBatch::default();
            batch.put(&key(i), &value(i));
            db.write(batch, i == n - 1).unwrap();
        }
    }

    /// Iterates the whole DB and counts how many keys are present with the
    /// correct value. Returns (correct, `bad_values`). Asserts min<=correct<=max.
    fn check(&self, min_expected: u64, max_expected: u64) {
        let db = self.db.as_ref().unwrap();
        let mut next_expected: u64 = 0;
        let mut missed: u64 = 0;
        let mut bad_keys = 0u64;
        let mut bad_values = 0u64;
        let mut correct: u64 = 0;

        let mut iter = db.new_iter().unwrap();
        iter.seek_to_first();
        while iter.valid() {
            let (k, v) = iter.current().unwrap();
            iter.next();
            if k.is_empty() || k == b"~" {
                continue;
            }
            let ks = String::from_utf8_lossy(&k);
            let parsed: Option<u64> = ks.trim_start_matches('0').parse().ok().or_else(|| {
                // All-zero key parses to 0.
                if ks.chars().all(|c| c == '0') {
                    Some(0)
                } else {
                    None
                }
            });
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
                _ => {
                    bad_keys += 1;
                }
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

    fn compact_mem(&self) {
        let db = self.db.as_ref().unwrap();
        db.flush().unwrap();
        db.maybe_compact().unwrap();
    }

    fn compact_all(&self) {
        let db = self.db.as_ref().unwrap();
        db.compact_range(None, None).unwrap();
    }

    /// Corrupts `bytes_to_corrupt` bytes at `offset` (negative = from EOF) of the
    /// latest file of the given type, by `XORing` each with 0x80. Returns the file's name.
    fn corrupt(&self, filetype: FileType, offset: i64, bytes_to_corrupt: usize) -> String {
        // Pick the latest (highest-numbered) matching file.
        let mut picked: Option<(u64, String)> = None;
        for child in self.env.children(Path::new(DBNAME)).unwrap() {
            let name = child.to_string_lossy().to_string();
            let num = match filetype {
                FileType::Log => name
                    .strip_suffix(".log")
                    .and_then(|s| s.parse::<u64>().ok()),
                FileType::Table => name
                    .strip_suffix(".ldb")
                    .and_then(|s| s.parse::<u64>().ok()),
                FileType::Descriptor => name
                    .strip_prefix("MANIFEST-")
                    .and_then(|s| s.parse::<u64>().ok()),
            };
            if let Some(n) = num {
                if picked.as_ref().is_none_or(|(pn, _)| n > *pn) {
                    picked = Some((n, name));
                }
            }
        }
        let (_, fname) = picked.expect("no file of requested type to corrupt");
        let path = Path::new(DBNAME).join(&fname);

        // Read the whole file.
        let mut contents = vec![];
        self.env
            .open_sequential_file(&path)
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        let file_size = i64::try_from(contents.len()).unwrap();

        let mut offset = offset;
        if offset < 0 {
            if -offset > file_size {
                offset = 0;
            } else {
                offset += file_size;
            }
        }
        if offset > file_size {
            offset = file_size;
        }
        let offset = usize::try_from(offset).unwrap();
        let mut bytes = bytes_to_corrupt;
        if offset + bytes > contents.len() {
            bytes = contents.len() - offset;
        }
        for b in contents.iter_mut().skip(offset).take(bytes) {
            *b ^= 0x80;
        }

        // Rewrite (open_writable_file truncates).
        {
            use std::io::Write;
            let mut f = self.env.open_writable_file(&path).unwrap();
            f.write_all(&contents).unwrap();
            f.flush().unwrap();
        }
        fname
    }
}

// --- Tests ------------------------------------------------------------------

#[test]
fn recovery() {
    let mut c = Corrupter::new();
    c.build(100);
    c.check(100, 100);
    c.corrupt(FileType::Log, 19, 1); // WriteBatch tag for first record
    c.corrupt(FileType::Log, 32 * 1024 + 1000, 1); // Somewhere in the second block
    c.reopen();
    // The 64 records in the first two log blocks are lost; exactly 36 survive
    // -- our WAL recovery matches the C++ Check(36, 36) precisely.
    c.check(36, 36);
}

#[test]
fn recover_write_error() {
    let mut c = Corrupter::new();
    c.env
        .faults
        .writable_file_error
        .store(true, Ordering::SeqCst);
    assert!(c.try_reopen().is_err());
}

#[test]
fn new_file_error_during_write() {
    let mut c = Corrupter::new();
    let faults = c.env.faults.clone();
    // Do enough writing to force minor compaction.
    faults.writable_file_error.store(true, Ordering::SeqCst);
    let num = 3 + Options::default().write_buffer_size / VALUE_SIZE;
    let mut status = Ok(());
    for _ in 0..num {
        let mut batch = WriteBatch::default();
        batch.put(b"a", &value(100));
        status = c.db.as_ref().unwrap().write(batch, false);
        if status.is_err() {
            break;
        }
    }
    assert!(status.is_err());
    assert!(faults.num_writable_file_errors.load(Ordering::SeqCst) >= 1);
    faults.writable_file_error.store(false, Ordering::SeqCst);
    c.reopen();
}

#[test]
fn wal_corruption_fails_open_only_with_paranoid_checks() {
    let mut c = Corrupter::new();
    c.build(100);
    c.db = None;
    c.corrupt(FileType::Log, -1, 1); // Payload of the last record

    c.opts.paranoid_checks = true;
    let err = c
        .try_reopen()
        .expect_err("paranoid reopen must fail with a corrupt WAL record");
    assert_eq!(err.code, StatusCode::Corruption, "{err}");

    c.opts.paranoid_checks = false;
    c.reopen();
    c.check(99, 99);
    let mut info_log = String::new();
    c.env
        .open_sequential_file(&Path::new(DBNAME).join("LOG"))
        .unwrap()
        .read_to_string(&mut info_log)
        .unwrap();
    assert!(
        info_log.contains("(ignoring error)") && info_log.contains("checksum mismatch"),
        "dropped WAL bytes must be logged: {info_log}"
    );
}

#[test]
fn sequence_number_recovery() {
    let mut c = Corrupter::new();
    {
        let db = c.db.as_ref().unwrap();
        db.put(b"foo", b"v1").unwrap();
        db.put(b"foo", b"v2").unwrap();
        db.put(b"foo", b"v3").unwrap();
        db.put(b"foo", b"v4").unwrap();
        db.put(b"foo", b"v5").unwrap();
    }
    c.repair();
    c.reopen();
    assert_eq!(
        c.db.as_ref().unwrap().get(b"foo").as_deref(),
        Some(&b"v5"[..])
    );
    // If the sequence number was not recovered properly, this write would be
    // hidden by an earlier one.
    c.db.as_ref().unwrap().put(b"foo", b"v6").unwrap();
    assert_eq!(
        c.db.as_ref().unwrap().get(b"foo").as_deref(),
        Some(&b"v6"[..])
    );
    c.reopen();
    assert_eq!(
        c.db.as_ref().unwrap().get(b"foo").as_deref(),
        Some(&b"v6"[..])
    );
}

#[test]
fn missing_descriptor() {
    let mut c = Corrupter::new();
    c.build(1000);
    c.repair();
    c.reopen();
    c.check(1000, 1000);
}

#[test]
fn corrupted_descriptor() {
    let mut c = Corrupter::new();
    c.db.as_ref().unwrap().put(b"foo", b"hello").unwrap();
    c.compact_mem();
    c.compact_all();

    c.corrupt(FileType::Descriptor, 0, 1000);
    assert!(
        c.try_reopen().is_err(),
        "reopen must fail with corrupted descriptor"
    );

    c.repair();
    c.reopen();
    assert_eq!(
        c.db.as_ref().unwrap().get(b"foo").as_deref(),
        Some(&b"hello"[..])
    );
}

// The edit adding the flushed table is the MANIFEST's last record, and the WAL holding "foo" is
// gone. Skipping the corrupt edit would open a DB that silently lost the table.
#[test]
fn corrupted_descriptor_last_record() {
    let mut c = Corrupter::new();
    c.db.as_ref().unwrap().put(b"foo", b"hello").unwrap();
    c.compact_mem();
    c.db = None;

    c.corrupt(FileType::Descriptor, -1, 1);
    let err = c
        .try_reopen()
        .expect_err("reopen must fail with a corrupt MANIFEST record");
    assert_eq!(err.code, StatusCode::Corruption, "{err}");
    assert!(err.err.contains("checksum mismatch"), "{err}");
}

#[test]
fn table_file() {
    let mut c = Corrupter::new();
    // C++ Check() reads with default ReadOptions, which skip block checksums;
    // with them verified, iteration stops at the corrupt block instead.
    c.opts.verify_checksums = false;
    c.reopen();
    c.build(100);
    c.compact_mem();
    c.compact_all();

    c.corrupt(FileType::Table, 100, 1);
    // Matches the C++ Check(90, 99): the flipped byte garbles one value.
    c.check(90, 99);
}

/// Returns how many entries `iter` yields in the given direction before it becomes invalid.
fn count_entries(iter: &mut rusty_leveldb::DBIterator, forward: bool) -> u64 {
    let mut n = 0;
    if forward {
        iter.seek_to_first();
    } else {
        iter.seek_to_last();
    }
    while iter.valid() {
        n += 1;
        if forward {
            iter.next();
        } else {
            iter.prev();
        }
    }
    n
}

// With block checksums verified (the default), iteration stops at the corrupt
// block and reports it, instead of skipping its keys unannounced.
#[test]
fn table_file_iteration_reports_corruption() {
    let mut c = Corrupter::new();
    c.build(100);
    c.compact_mem();
    c.compact_all();
    let mut iter = c.db.as_ref().unwrap().new_iter().unwrap();
    assert_eq!(count_entries(&mut iter, true), 100);
    assert!(iter.status().is_ok());
    drop(iter);

    c.corrupt(FileType::Table, i64::try_from(50 * VALUE_SIZE).unwrap(), 1);
    c.reopen();
    let db = c.db.as_ref().unwrap();
    for forward in [true, false] {
        let mut iter = db.new_iter().unwrap();
        let n = count_entries(&mut iter, forward);
        assert!(0 < n && n < 100, "{n} entries before the corrupt block");
        let err = iter
            .status()
            .expect_err("the corrupt block must be reported");
        assert_eq!(err.code, StatusCode::Corruption, "{err}");

        // The error is sticky.
        assert_eq!(count_entries(&mut iter, forward), 0);
        assert!(iter.status().is_err());
    }
}

// Old values of every key in a deeper level, new ones in a table whose middle is corrupt. An
// iterator that skipped the damaged block would yield the old values of its keys as current.
#[test]
fn iteration_never_yields_stale_versions() {
    let mut c = Corrupter::new();
    {
        let db = c.db.as_ref().unwrap();
        for i in 0..100 {
            db.put(&key(i), &[b'o'; 500]).unwrap();
        }
        db.flush().unwrap();
        db.compact_range(None, None).unwrap();
        for i in 0..100 {
            db.put(&key(i), &[b'n'; 500]).unwrap();
        }
        db.flush().unwrap();
    }
    c.corrupt(FileType::Table, 20000, 1);
    c.reopen();
    let db = c.db.as_ref().unwrap();
    for forward in [true, false] {
        let mut iter = db.new_iter().unwrap();
        if forward {
            iter.seek_to_first();
        } else {
            iter.seek_to_last();
        }
        while iter.valid() {
            let (k, v) = iter.current().unwrap();
            assert_eq!(v[0], b'n', "stale value of {k:?} (forward: {forward})");
            if forward {
                iter.next();
            } else {
                iter.prev();
            }
        }
        assert_eq!(iter.status().unwrap_err().code, StatusCode::Corruption);
    }
}

// Many versions of one key spanning several blocks, the block with the newest ones corrupt.
// Reverse iteration meets the oldest versions first; when it stops at the damaged block it must
// not yield the newest version it has seen, which is not the key's current value.
#[test]
fn reverse_iteration_does_not_yield_key_cut_short() {
    let mut c = Corrupter::new();
    c.opts.block_size = 4096;
    c.reopen();
    {
        let db = c.db.as_ref().unwrap();
        for v in 0..20u8 {
            db.put(b"k", &[b'a' + v; VALUE_SIZE]).unwrap();
        }
        db.flush().unwrap();
    }
    c.corrupt(FileType::Table, 100, 1);
    c.reopen();

    let mut iter = c.db.as_ref().unwrap().new_iter().unwrap();
    iter.seek_to_last();
    assert_eq!(iter.current().map(|(k, v)| (k, v[0])), None);
    assert_eq!(iter.status().unwrap_err().code, StatusCode::Corruption);
}

#[test]
fn try_next_reports_the_read_error() {
    let mut c = Corrupter::new();
    c.build(100);
    c.compact_mem();
    c.corrupt(FileType::Table, i64::try_from(50 * VALUE_SIZE).unwrap(), 1);
    c.reopen();

    let mut iter = c.db.as_ref().unwrap().new_iter().unwrap();
    let mut n = 0;
    let err = loop {
        match iter.try_next() {
            Ok(Some(_)) => n += 1,
            Ok(None) => panic!("the read error must be reported"),
            Err(e) => break e,
        }
    };
    assert!(0 < n && n < 100, "{n} entries before the error");
    assert_eq!(err.code, StatusCode::Corruption, "{err}");
    assert_eq!(iter.try_next().unwrap_err(), err);
}

#[test]
fn entries_yields_the_read_error_once() {
    let mut c = Corrupter::new();
    c.build(100);
    c.compact_mem();
    c.corrupt(FileType::Table, i64::try_from(50 * VALUE_SIZE).unwrap(), 1);
    c.reopen();

    let mut entries = c.db.as_ref().unwrap().new_iter().unwrap().entries();
    let n = entries
        .by_ref()
        .take_while(std::result::Result::is_ok)
        .count();
    assert!(0 < n && n < 100, "{n} entries before the error");
    // `take_while` consumed the error; the iterator is fused after it.
    assert!(entries.next().is_none());

    let all: Vec<_> =
        c.db.as_ref()
            .unwrap()
            .new_iter()
            .unwrap()
            .entries()
            .collect();
    let (err, ok) = all.split_last().unwrap();
    assert!(ok.iter().all(std::result::Result::is_ok));
    let err = err.as_ref().unwrap_err();
    assert_eq!(err.code, StatusCode::Corruption, "{err}");
}

#[test]
fn table_file_index_data() {
    let mut c = Corrupter::new();
    c.build(10000); // Enough to build multiple tables.
    c.compact_mem();

    c.corrupt(FileType::Table, -2000, 500);
    c.reopen();
    c.check(5000, 9999);
}

#[test]
fn table_file_repair() {
    let mut c = Corrupter::new();
    c.opts.block_size = 2 * VALUE_SIZE;
    c.opts.paranoid_checks = true;
    c.reopen();
    c.build(100);
    c.compact_mem();
    c.compact_all();

    let damaged = c.corrupt(FileType::Table, 100, 1);
    c.repair();
    // The damaged table was rebuilt from its readable entries and archived.
    let archived = Path::new(DBNAME).join("lost").join(&damaged);
    assert!(c.env.exists(&archived).unwrap());
    c.reopen();
    // Matches the C++ Check(95, 99).
    c.check(95, 99);
}

fn table_files(c: &Corrupter) -> Vec<String> {
    let mut tables: Vec<String> = c
        .env
        .children(Path::new(DBNAME))
        .unwrap()
        .into_iter()
        .filter(|f| f.extension().is_some_and(|ext| ext == "ldb"))
        .map(|f| f.to_string_lossy().into_owned())
        .collect();
    tables.sort();
    tables
}

#[test]
fn compaction_input_error() {
    let mut c = Corrupter::new();
    // As in table_file: C++ reads, compactions included, skip block checksums
    // unless paranoid_checks is set, so the corruption only garbles a value.
    c.opts.verify_checksums = false;
    c.reopen();
    c.build(10);
    c.compact_mem();
    // The flushed table is pushed down to the deepest level a memtable flush may reach.
    let db = c.db.as_ref().unwrap();
    assert_eq!(
        db.get_property("leveldb.num-files-at-level2").as_deref(),
        Some("1")
    );

    c.corrupt(FileType::Table, 100, 1);
    c.check(5, 9);

    // Force compactions by writing lots of values.
    c.build(10000);
    c.check(10000, 10000);
}

fn compaction_input_error_paranoid(verify_checksums: bool) {
    let mut c = Corrupter::new();
    c.opts.paranoid_checks = true;
    c.opts.verify_checksums = verify_checksums;
    c.opts.write_buffer_size = 512 << 10;
    c.reopen();

    // Make multiple inputs so we need to compact.
    for _ in 0..2 {
        c.build(10);
        c.compact_mem();
        c.corrupt(FileType::Table, 100, 1);
    }
    let db = c.db.as_ref().unwrap();
    let err = db
        .compact_range(None, None)
        .expect_err("compacting a corrupt table must fail");
    assert_eq!(err.code, StatusCode::Corruption, "{err}");

    // Write must fail because of corrupted table.
    assert!(
        db.put(&key(5), &value(5)).is_err(),
        "write did not fail in corrupted paranoid db"
    );
}

#[test]
fn compaction_input_error_paranoid_verifies_checksums() {
    // paranoid_checks verifies compaction inputs even when reads skip checksums.
    compaction_input_error_paranoid(false);
}

#[test]
fn compaction_input_error_paranoid_default_checksums() {
    compaction_input_error_paranoid(true);
}

// A compaction over a block that cannot be read must fail, keeping its inputs and installing
// nothing. Treating the block as the end of the input used to replace the table with one missing
// the block's keys (and every key after it), so the data was gone for good.
#[test]
fn compaction_input_error_keeps_inputs() {
    let mut c = Corrupter::new();
    // Two overlapping tables, so that compact_range merges them.
    for _ in 0..2 {
        c.build(100);
        c.compact_mem();
    }
    c.corrupt(FileType::Table, i64::try_from(50 * VALUE_SIZE).unwrap(), 1);
    c.reopen();
    let tables = table_files(&c);
    assert_eq!(tables.len(), 2);

    let db = c.db.as_ref().unwrap();
    let err = db
        .compact_range(None, None)
        .expect_err("compacting a corrupt table must fail");
    assert_eq!(err.code, StatusCode::Corruption, "{err}");
    assert_eq!(table_files(&c), tables);
    // The error is latched, as for any failed background compaction.
    assert_eq!(db.put(b"k", b"v").unwrap_err(), err);

    // Only the keys in the corrupt block are unreadable.
    c.reopen();
    let db = c.db.as_ref().unwrap();
    let readable = (0..100).filter(|&i| db.get(&key(i)).is_some()).count();
    assert!(readable >= 95, "only {readable} keys readable");
}

// The open's initial compaction failing on a corrupt input is latched like a
// background one: the database opens and stays readable, but writes fail.
#[test]
fn compaction_input_error_during_open() {
    let mut c = Corrupter::new();
    c.opts.compaction_mode = CompactionMode::Manual;
    c.reopen();
    // Enough overlapping flushes to leave four tables in level 0.
    for _ in 0..6 {
        c.build(10);
        c.db.as_ref().unwrap().flush().unwrap();
    }
    c.corrupt(FileType::Table, 100, 1);
    let tables = table_files(&c);

    c.reopen();
    assert_eq!(table_files(&c), tables);
    let db = c.db.as_ref().unwrap();
    assert_eq!(db.get(&key(9)).as_deref(), Some(value(9).as_slice()));
    let err = db.put(&key(5), &value(5)).unwrap_err();
    assert_eq!(err.code, StatusCode::Corruption, "{err}");
}

#[test]
fn unrelated_keys() {
    let c = Corrupter::new();
    c.build(10);
    c.compact_mem();
    c.corrupt(FileType::Table, 100, 1);

    // A write/read of an unrelated key must still work despite the corruption.
    let db = c.db.as_ref().unwrap();
    db.put(&key(1000), &value(1000)).unwrap();
    assert_eq!(db.get(&key(1000)).as_deref(), Some(value(1000).as_slice()));
    c.compact_mem();
    assert_eq!(
        c.db.as_ref().unwrap().get(&key(1000)).as_deref(),
        Some(value(1000).as_slice())
    );
}
