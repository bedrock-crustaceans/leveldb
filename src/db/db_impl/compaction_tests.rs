//! Compaction tests that need `DBInner` internals (per-level file counts, live files).

use super::*;

use crate::env::mem_env::MemEnv;
use crate::env::RandomAccess;
use crate::options;
use crate::util::types::NUM_LEVELS;

use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};

fn files_per_level(db: &DB) -> Vec<usize> {
    let v = db.current();
    let v = v.read();
    Level::all().map(|l| v.num_level_files(l)).collect()
}

/// `FilesPerLevel` from `db_test.cc`: comma-separated counts, trailing empty levels omitted.
fn files_per_level_string(db: &DB) -> String {
    let counts: Vec<String> = files_per_level(db)
        .iter()
        .map(ToString::to_string)
        .collect();
    let last = counts.iter().rposition(|n| n != "0").map_or(0, |i| i + 1);
    counts[..last].join(",")
}

/// `MakeTables` from `db_test.cc`: `n` single-flush tables, each spanning `small..=large`.
fn make_tables(db: &DB, n: usize, small: &[u8], large: &[u8]) {
    for _ in 0..n {
        db.put(small, b"begin").unwrap();
        db.put(large, b"end").unwrap();
        db.flush().unwrap();
    }
}

/// A deterministic, incompressible 200-byte value.
// Each byte is bits 33..41 of the generator state; the cast drops the higher bits on purpose.
#[allow(clippy::cast_possible_truncation)]
fn value(i: usize) -> Vec<u8> {
    let mut x = (i as u64)
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (0..200)
        .map(|_| {
            x = x
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (x >> 33) as u8
        })
        .collect()
}

fn small_file_options(mode: CompactionMode) -> Options {
    let mut opt = options::for_test();
    opt.log = None;
    opt.compaction_mode = mode;
    opt.max_file_size = 1024;
    opt
}

/// C++ `CompactRange` runs `TEST_CompactRange(level, begin, end)` per level, each from the
/// original `begin`. Carrying the last L0 piece's largest key into the L1 pass would skip every
/// L1 file below it.
#[test]
fn test_compact_range_restarts_each_level_from_begin() {
    let db = DB::open("carry", small_file_options(CompactionMode::Manual)).unwrap();
    // A file spanning the whole key space lands at L2.
    db.put(b"a000", b"x").unwrap();
    db.put(b"z999", b"x").unwrap();
    db.flush().unwrap();
    // Overlaps only L2, so it lands at L1.
    for i in 0..200 {
        db.put(format!("b{i:03}").as_bytes(), &value(i)).unwrap();
    }
    db.flush().unwrap();
    // Two L0 files; the newest reaches up to y000, past every L1 file.
    for i in 100..150 {
        db.put(format!("b{i:03}").as_bytes(), &value(i + 1000))
            .unwrap();
    }
    db.put(b"y000", b"y0").unwrap();
    db.flush().unwrap();
    for i in 120..130 {
        db.put(format!("b{i:03}").as_bytes(), &value(i + 2000))
            .unwrap();
    }
    db.put(b"y000", b"y").unwrap();
    db.flush().unwrap();
    assert_eq!(&files_per_level(&db)[..3], &[2, 1, 1]);

    db.compact_range(Some(&b"b000"[..]), Some(&b"z999"[..]))
        .unwrap();

    let levels = files_per_level(&db);
    assert_eq!(levels[0], 0);
    assert_eq!(
        levels[1], 0,
        "L1 files in the range were skipped: {levels:?}"
    );
}

/// Port of `db_test.cc` `ManualCompaction`.
#[test]
fn test_compact_range_manual_compaction() {
    let mut opt = options::for_test();
    opt.compaction_mode = CompactionMode::Inline;
    let db = DB::open("manual", opt).unwrap();

    make_tables(&db, 3, b"p", b"q");
    assert_eq!(files_per_level_string(&db), "1,1,1");

    // Compaction range falls before files.
    db.compact_range(Some(&b""[..]), Some(&b"c"[..])).unwrap();
    assert_eq!(files_per_level_string(&db), "1,1,1");

    // Compaction range falls after files.
    db.compact_range(Some(&b"r"[..]), Some(&b"z"[..])).unwrap();
    assert_eq!(files_per_level_string(&db), "1,1,1");

    // Compaction range overlaps files.
    db.compact_range(Some(&b"p1"[..]), Some(&b"p9"[..]))
        .unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");

    // Populate a different range.
    make_tables(&db, 3, b"c", b"e");
    assert_eq!(files_per_level_string(&db), "1,1,2");

    // Compact just the new range.
    db.compact_range(Some(&b"b"[..]), Some(&b"f"[..])).unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,2");

    // Compact all.
    make_tables(&db, 1, b"a", b"z");
    assert_eq!(files_per_level_string(&db), "0,1,2");
    db.compact_range(None, None).unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");
}

/// C++ only compacts levels shallower than the deepest one holding data in the range.
#[test]
fn test_compact_range_keeps_deepest_level_in_place() {
    let db = DB::open("deepest", small_file_options(CompactionMode::Manual)).unwrap();
    db.put(b"a000", b"x").unwrap();
    db.flush().unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");

    db.compact_range(Some(&b"a000"[..]), Some(&b"a999"[..]))
        .unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");
}

/// C++ charges a compaction's stats to the level it writes, not the level it starts from.
#[test]
fn test_compaction_stats_charged_to_output_level() {
    let db = DB::open("cstats", small_file_options(CompactionMode::Manual)).unwrap();
    make_tables(&db, 2, b"a", b"z");
    assert_eq!(files_per_level_string(&db), "0,1,1");

    db.compact_range(None, None).unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");
    let core = db.core.lock();
    assert_eq!(core.cstats[Level::of(1)].read, 0, "{:?}", core.cstats);
    assert!(core.cstats[Level::of(2)].read > 0, "{:?}", core.cstats);
}

/// Port of `db_test.cc` `FilesDeletedAfterCompaction`.
#[test]
fn test_compact_range_deletes_obsolete_files() {
    let mut opt = options::for_test();
    opt.compaction_mode = CompactionMode::Inline;
    let env = opt.env.clone();
    let db = DB::open("deleted", opt).unwrap();
    let count_files = || env.children(Path::new("deleted")).unwrap().len();

    db.put(b"foo", b"v2").unwrap();
    db.compact_range(Some(&b"a"[..]), Some(&b"z"[..])).unwrap();
    let num_files = count_files();
    for _ in 0..10 {
        db.put(b"foo", b"v2").unwrap();
        db.compact_range(Some(&b"a"[..]), Some(&b"z"[..])).unwrap();
    }
    assert_eq!(count_files(), num_files);
}

/// Randomized model check: puts, deletes and snapshots interleaved with compaction, compared
/// against a `BTreeMap`. In `Inline`/`Manual` mode zero-budget `compact_step` calls park a
/// compaction mid-merge between steps.
fn check_against_model(mode: CompactionMode, seed: u64) {
    use std::collections::BTreeMap;
    type Model = BTreeMap<Vec<u8>, Vec<u8>>;

    const STEPS: usize = 3000;
    const KEYS: usize = 150;
    let key = |i: usize| format!("k{i:03}").into_bytes();

    let mut opt = small_file_options(mode);
    opt.write_buffer_size = 2048;
    let db = DB::open("model", opt).unwrap();
    let mut rng = seed;
    let mut next = || {
        rng = rng
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (rng >> 33) as usize
    };
    let mut model = Model::new();
    let mut snapshots: Vec<(Snapshot, Model)> = vec![];
    let check_snapshots = |db: &DB, snapshots: &[(Snapshot, Model)]| {
        for (snapshot, expected) in snapshots {
            for i in 0..KEYS {
                assert_eq!(
                    db.get_at(snapshot, &key(i)).unwrap(),
                    expected.get(&key(i)).cloned()
                );
            }
        }
    };

    for step in 0..STEPS {
        let k = key(next() % KEYS);
        match next() % 10 {
            0..=5 => {
                let v = format!("v{}-{}", step, "x".repeat(next() % 60)).into_bytes();
                db.put(&k, &v).unwrap();
                model.insert(k, v);
            }
            6..=7 => {
                db.delete(&k).unwrap();
                model.remove(&k);
            }
            8 if snapshots.len() < 4 => snapshots.push((db.get_snapshot(), model.clone())),
            8 => {
                snapshots.remove(next() % snapshots.len());
            }
            _ if mode != CompactionMode::Background => {
                db.compact_step(Duration::ZERO).unwrap();
            }
            _ => {}
        }
        if step % 500 == 499 {
            check_snapshots(&db, &snapshots);
            for i in 0..KEYS {
                assert_eq!(db.get(&key(i)), model.get(&key(i)).cloned(), "step {step}");
            }
        }
    }

    if mode == CompactionMode::Background {
        db.maybe_compact().unwrap();
    } else {
        while db.compact_step(Duration::from_millis(5)).unwrap() {}
    }
    check_snapshots(&db, &snapshots);
    let mut it = db.new_iter().unwrap();
    let mut contents = Model::new();
    while let Some((k, v)) = it.try_next().unwrap() {
        contents.insert(k, v);
    }
    assert_eq!(contents, model);
}

#[test]
fn test_compaction_model_manual_compact_step() {
    for seed in 1..4 {
        check_against_model(CompactionMode::Manual, seed);
    }
}

#[test]
fn test_compaction_model_inline_compact_step() {
    for seed in 1..4 {
        check_against_model(CompactionMode::Inline, seed);
    }
}

#[test]
fn test_compaction_model_background() {
    for seed in 1..3 {
        check_against_model(CompactionMode::Background, seed);
    }
}

/// While armed, writes to table files fail once `budget` bytes have been written. While
/// `no_space` is set they are silently dropped instead (C++ `SpecialEnv::no_space_`).
struct TableWriteFaultEnv {
    inner: MemEnv,
    armed: Arc<AtomicBool>,
    budget: Arc<AtomicUsize>,
    no_space: Arc<AtomicBool>,
}

struct TableWriteFaultFile {
    inner: Box<dyn WritableFile + Send + Sync>,
    armed: Arc<AtomicBool>,
    budget: Arc<AtomicUsize>,
    no_space: Arc<AtomicBool>,
}

impl Write for TableWriteFaultFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.no_space.load(AtomicOrdering::SeqCst) {
            return Ok(buf.len());
        }
        if self.armed.load(AtomicOrdering::SeqCst) {
            let left = self.budget.load(AtomicOrdering::SeqCst);
            if buf.len() > left {
                return Err(io::Error::other("injected table write fault"));
            }
            self.budget.store(left - buf.len(), AtomicOrdering::SeqCst);
        }
        self.inner.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl WritableFile for TableWriteFaultFile {
    fn sync(&mut self) -> Result<()> {
        self.inner.sync()
    }
}

impl Env for TableWriteFaultEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        self.inner.open_sequential_file(p)
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        self.inner.open_random_access_file(p)
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        let f = self.inner.open_writable_file(p)?;
        if p.extension().is_some_and(|e| e == "ldb") {
            Ok(Box::new(TableWriteFaultFile {
                inner: f,
                armed: self.armed.clone(),
                budget: self.budget.clone(),
                no_space: self.no_space.clone(),
            }))
        } else {
            Ok(f)
        }
    }
    fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        self.inner.open_appendable_file(p)
    }
    fn exists(&self, p: &Path) -> Result<bool> {
        self.inner.exists(p)
    }
    fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
        self.inner.children(p)
    }
    fn size_of(&self, p: &Path) -> Result<usize> {
        self.inner.size_of(p)
    }
    fn delete(&self, p: &Path) -> Result<()> {
        self.inner.delete(p)
    }
    fn mkdir(&self, p: &Path) -> Result<()> {
        self.inner.mkdir(p)
    }
    fn rmdir(&self, p: &Path) -> Result<()> {
        self.inner.rmdir(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> Result<()> {
        self.inner.rename(a, b)
    }
    fn lock(&self, p: &Path) -> Result<FileLock> {
        self.inner.lock(p)
    }
    fn unlock(&self, l: FileLock) -> Result<()> {
        self.inner.unlock(l)
    }
    fn new_logger(&self, p: &Path) -> Result<Logger> {
        self.inner.new_logger(p)
    }
    fn micros(&self) -> u64 {
        self.inner.micros()
    }
    fn sleep_for(&self, d: std::time::Duration) {
        self.inner.sleep_for(d);
    }
    fn sync_directory(&self, p: &Path) -> Result<()> {
        self.inner.sync_directory(p)
    }
}

struct FaultyDb {
    db: DB,
    env: Arc<dyn Env + Send + Sync>,
    armed: Arc<AtomicBool>,
    budget: Arc<AtomicUsize>,
}

impl FaultyDb {
    fn open(mode: CompactionMode) -> FaultyDb {
        let armed = Arc::new(AtomicBool::new(false));
        let budget = Arc::new(AtomicUsize::new(0));
        let mut opt = options::for_test();
        opt.log = None;
        opt.compaction_mode = mode;
        opt.max_file_size = 4096;
        opt.env = Arc::new(TableWriteFaultEnv {
            inner: MemEnv::new(),
            armed: armed.clone(),
            budget: budget.clone(),
            no_space: Arc::new(AtomicBool::new(false)),
        });
        FaultyDb {
            db: DB::open("fault", opt.clone()).unwrap(),
            env: opt.env,
            armed,
            budget,
        }
    }

    /// Runs `f` with table writes failing after `budget` bytes.
    fn with_fault<T>(&self, budget: usize, f: impl FnOnce(&DB) -> T) -> T {
        self.budget.store(budget, AtomicOrdering::SeqCst);
        self.armed.store(true, AtomicOrdering::SeqCst);
        let r = f(&self.db);
        self.armed.store(false, AtomicOrdering::SeqCst);
        r
    }

    fn table_files(&self) -> usize {
        self.env
            .children(Path::new("fault"))
            .unwrap()
            .iter()
            .filter(|p| p.extension().is_some_and(|e| e == "ldb"))
            .count()
    }

    /// The partial table is gone, no pending-output marker leaked, the error is latched, and all
    /// previously written data is still readable.
    fn assert_failed_cleanly(&self, tables_before: usize, keys: std::ops::Range<usize>) {
        assert_eq!(self.table_files(), tables_before, "partial table leaked");
        let live = self.db.vset.write().live_files().len();
        assert_eq!(
            live,
            files_per_level(&self.db).iter().sum::<usize>(),
            "pending output leaked"
        );
        assert!(
            self.db.put(b"later", b"x").is_err(),
            "writes must fail after a bg error"
        );
        for i in keys {
            assert_eq!(self.db.get(format!("k{i:04}").as_bytes()), Some(value(i)));
        }
    }
}

/// C++ deletes the outputs of a failed compaction, latches the error and keeps the inputs.
#[test]
fn test_compaction_output_write_failure() {
    for mode in [CompactionMode::Manual, CompactionMode::Background] {
        let f = FaultyDb::open(mode);
        for i in 0..400 {
            f.db.put(format!("k{i:04}").as_bytes(), &value(i)).unwrap();
        }
        f.db.flush().unwrap();
        f.db.put(b"k0000", b"new").unwrap();
        f.db.put(b"k0399", b"new").unwrap();
        f.db.flush().unwrap();
        let tables_before = f.table_files();

        // Each ~4 KiB output fits in its 8 KiB BufWriter and reaches the file in one write when
        // it is finished, so 9000 bytes let about two outputs through before the next one fails.
        let r = f.with_fault(9000, |db| {
            db.compact_range(Some(&b"k0000"[..]), Some(&b"k9999"[..]))
        });

        assert!(r.is_err(), "{mode:?}");
        f.assert_failed_cleanly(tables_before, 1..399);
    }
}

/// C++ `BuildTable` deletes the partial file of a failed memtable flush and latches the error.
#[test]
fn test_memtable_flush_write_failure() {
    for mode in [CompactionMode::Manual, CompactionMode::Background] {
        let f = FaultyDb::open(mode);
        for i in 0..400 {
            f.db.put(format!("k{i:04}").as_bytes(), &value(i)).unwrap();
        }
        let tables_before = f.table_files();

        let r = f.with_fault(9000, DB::flush);

        assert!(r.is_err(), "{mode:?}");
        f.assert_failed_cleanly(tables_before, 0..400);
    }
}

fn table_files(db: &DB, name: &str) -> Vec<PathBuf> {
    let mut tables: Vec<PathBuf> = db
        .opt
        .env
        .children(Path::new(name))
        .unwrap()
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "ldb"))
        .collect();
    tables.sort();
    tables
}

/// Opens a `Manual`-mode database whose level 0 is due for compaction, with a corrupt block in
/// its newest table.
fn db_with_corrupt_l0_table(name: &str) -> DB {
    let mut opt = options::for_test();
    opt.log = None;
    opt.compaction_mode = CompactionMode::Manual;
    let db = DB::open(name, opt.clone()).unwrap();
    // The first two flushes are placed in levels 2 and 1; the other four overlap them.
    for _ in 0..6 {
        for i in 0..200 {
            db.put(format!("k{i:04}").as_bytes(), &value(i)).unwrap();
        }
        db.flush().unwrap();
    }
    assert_eq!(files_per_level(&db)[0], 4);

    let newest = Path::new(name).join(table_files(&db, name).pop().unwrap());
    let mut contents = vec![];
    opt.env
        .open_sequential_file(&newest)
        .unwrap()
        .read_to_end(&mut contents)
        .unwrap();
    let mid = contents.len() / 2;
    contents[mid] ^= 0x80;
    let mut f = opt.env.open_writable_file(&newest).unwrap();
    f.write_all(&contents).unwrap();
    f.flush().unwrap();
    db
}

/// A compaction whose input stops at a read error fails, whether it runs in one go or in
/// `compact_step` slices: its outputs are deleted, its inputs kept, and the error latched.
/// Treating the error as the end of the input would drop the rest of the input for good.
#[test]
fn test_compaction_input_error() {
    for stepped in [false, true] {
        let db = db_with_corrupt_l0_table("corrupt_input");
        let levels = files_per_level(&db);
        let tables = table_files(&db, "corrupt_input");

        let r = if stepped {
            loop {
                match db.compact_step(Duration::ZERO) {
                    Ok(true) => {}
                    r => break r.map(|_| ()),
                }
            }
        } else {
            db.maybe_compact()
        };

        let e = r.expect_err("the compaction must fail");
        assert_eq!(e.code, StatusCode::Corruption, "{e}");
        assert_eq!(files_per_level(&db), levels);
        assert_eq!(table_files(&db, "corrupt_input"), tables);
        assert_eq!(db.put(b"later", b"x").unwrap_err(), e);
    }
}

// --- db_test.cc ports that need a single-level TEST_CompactRange or AllEntriesFor -------------

/// The C++ default options, with compactions run inline.
fn cpp_options() -> Options {
    let mut opt = options::for_test();
    opt.log = None;
    opt.compaction_mode = CompactionMode::Inline;
    opt
}

/// C++ `TEST_CompactRange(level, begin, end)`: compacts the files of `level` overlapping the range
/// into `level + 1`, without flushing the memtable. `Inline`/`Manual` mode only.
fn compact_level(db: &DB, level: usize, begin: Option<&[u8]>, end: Option<&[u8]>) -> Result<()> {
    assert!(level + 1 < NUM_LEVELS);
    assert_ne!(db.opt.compaction_mode, CompactionMode::Background);
    let begin = begin.map(|k| InternalKeyBuf::new(k, SequenceNumber::MAX, ValueType::TypeValue));
    let end = end.map(|k| InternalKeyBuf::new(k, SequenceNumber::of(0), ValueType::TypeDeletion));
    let mut result = Ok(());
    let core = db.core.lock();
    let _core = db.with_driver_lease(core, |mut core| {
        let level = Level::of(level);
        let manual = ManualCompaction::new(core.next_manual_id, level, level, begin, end);
        core.next_manual_id += 1;
        core.manual = Some(manual);
        result = loop {
            if let Some(e) = &core.bg_error {
                break Err(e.clone());
            }
            if !core.manual_pending() {
                break Ok(());
            }
            core = db.background_compaction(core);
        };
        core.manual = None;
        core
    });
    result
}

/// C++ `AllEntriesFor`: every version of `user_key` in the memtable and tables, newest first.
fn all_entries_for(db: &DB, user_key: &[u8]) -> String {
    let (mut iter, _version) = db.merge_iterators().unwrap();
    iter.seek(
        LookupKey::new(user_key, SequenceNumber::MAX)
            .internal_key()
            .as_bytes(),
    );
    let mut entries = vec![];
    while let Some((ikey, value)) = iter.current() {
        let ParsedInternalKey {
            user_key: ukey,
            value_type: typ,
            ..
        } = InternalKey::from_bytes(&ikey).parse().unwrap();
        if ukey.as_bytes() != user_key {
            break;
        }
        entries.push(match typ {
            ValueType::TypeValue => String::from_utf8(value).unwrap(),
            ValueType::TypeDeletion => "DEL".to_string(),
        });
        iter.advance();
    }
    if entries.is_empty() {
        "[ ]".to_string()
    } else {
        format!("[ {} ]", entries.join(", "))
    }
}

/// C++ `TEST_MaxNextLevelOverlappingBytes`.
fn max_next_level_overlapping_bytes(db: &DB) -> usize {
    let v = db.current();
    let v = v.read();
    let mut max = 0;
    for level in Level::all().skip(1) {
        let Some(next) = level.next() else {
            break;
        };
        for f in &v.files[level] {
            let overlap: usize = v
                .overlapping_inputs(next, Some(&f.smallest), Some(&f.largest))
                .iter()
                .map(|o| o.size)
                .sum();
            max = max.max(overlap);
        }
    }
    max
}

/// C++ `test::RandomString`: `len` printable bytes.
fn random_string(seed: &mut u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|_| {
            *seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            b' ' + ((*seed >> 33) % 95) as u8
        })
        .collect()
}

fn cpp_key(i: usize) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

fn approximate_size(db: &DB, start: &[u8], limit: &[u8]) -> u64 {
    db.get_approximate_sizes(&[(start, limit)])[0]
}

#[test]
fn test_get_encounters_empty_level() {
    // Arrange for sstable A in level 0, nothing in level 1 and sstable B in level 2, then do
    // enough Gets to trigger a seek compaction of A. A bug would mark that compaction as
    // occurring at level 1 instead of level 0.
    let db = DB::open("empty_level", cpp_options()).unwrap();
    let mut compaction_count = 0;
    while files_per_level(&db)[0] == 0 || files_per_level(&db)[2] == 0 {
        assert!(compaction_count <= 100, "could not fill levels 0 and 2");
        compaction_count += 1;
        db.put(b"a", b"begin").unwrap();
        db.put(b"z", b"end").unwrap();
        db.flush().unwrap();
    }

    // Clear level 1 if necessary.
    compact_level(&db, 1, None, None).unwrap();
    assert_eq!(&files_per_level(&db)[..3], &[1, 0, 1]);

    for _ in 0..1000 {
        assert_eq!(db.get(b"missing"), None);
    }
    // C++ waits for the background compaction; here it runs inline.
    db.maybe_compact().unwrap();
    assert_eq!(files_per_level(&db)[0], 0);
}

#[test]
fn test_hidden_values_are_removed() {
    let db = DB::open("hidden_values", cpp_options()).unwrap();
    let mut seed = 301;
    make_tables(&db, NUM_LEVELS, b"a", b"z");

    let big = random_string(&mut seed, 50000);
    db.put(b"foo", &big).unwrap();
    db.put(b"pastfoo", b"v").unwrap();
    let snapshot = db.get_snapshot();
    db.put(b"foo", b"tiny").unwrap();
    db.put(b"pastfoo2", b"v2").unwrap(); // Advance sequence number one more.

    db.flush().unwrap();
    assert!(files_per_level(&db)[0] > 0);

    assert_eq!(db.get_at(&snapshot, b"foo").unwrap(), Some(big.clone()));
    let size = approximate_size(&db, b"", b"pastfoo");
    assert!((50000..=60000).contains(&size), "{size}");
    drop(snapshot);
    assert_eq!(
        all_entries_for(&db, b"foo"),
        format!("[ tiny, {} ]", String::from_utf8(big).unwrap())
    );
    compact_level(&db, 0, None, Some(b"x")).unwrap();
    assert_eq!(all_entries_for(&db, b"foo"), "[ tiny ]");
    assert_eq!(files_per_level(&db)[0], 0);
    assert!(files_per_level(&db)[1] >= 1);
    compact_level(&db, 1, None, Some(b"x")).unwrap();
    assert_eq!(all_entries_for(&db, b"foo"), "[ tiny ]");

    let size = approximate_size(&db, b"", b"pastfoo");
    assert!(size <= 1000, "{size}");
}

/// The deepest level a memtable flush may be placed in (C++ `config::kMaxMemCompactLevel`).
const MAX_MEM_COMPACT_LEVEL: usize = 2;

/// Places "foo" => v1 in the last level a flush reaches and a table spanning a..z one level up.
fn deletion_markers_setup(name: &str) -> DB {
    let db = DB::open(name, cpp_options()).unwrap();
    let last = MAX_MEM_COMPACT_LEVEL;
    db.put(b"foo", b"v1").unwrap();
    db.flush().unwrap();
    assert_eq!(files_per_level(&db)[last], 1); // foo => v1 is now in the last level.

    // Place a table at level last-1 to prevent merging with the preceding mutation.
    db.put(b"a", b"begin").unwrap();
    db.put(b"z", b"end").unwrap();
    db.flush().unwrap();
    assert_eq!(files_per_level(&db)[last], 1);
    assert_eq!(files_per_level(&db)[last - 1], 1);
    db
}

#[test]
fn test_deletion_markers1() {
    let db = deletion_markers_setup("deletion_markers1");
    let last = MAX_MEM_COMPACT_LEVEL;

    db.delete(b"foo").unwrap();
    db.put(b"foo", b"v2").unwrap();
    assert_eq!(all_entries_for(&db, b"foo"), "[ v2, DEL, v1 ]");
    db.flush().unwrap(); // Moves to level last-2.
    assert_eq!(all_entries_for(&db, b"foo"), "[ v2, DEL, v1 ]");
    compact_level(&db, last - 2, None, Some(b"z")).unwrap();
    // DEL eliminated, but v1 remains because we aren't compacting that level (DEL can be
    // eliminated because v2 hides v1).
    assert_eq!(all_entries_for(&db, b"foo"), "[ v2, v1 ]");
    compact_level(&db, last - 1, None, None).unwrap();
    // Merging last-1 with last, so we are the base level for "foo": DEL is removed (as is v1).
    assert_eq!(all_entries_for(&db, b"foo"), "[ v2 ]");
}

#[test]
fn test_deletion_markers2() {
    let db = deletion_markers_setup("deletion_markers2");
    let last = MAX_MEM_COMPACT_LEVEL;

    db.delete(b"foo").unwrap();
    assert_eq!(all_entries_for(&db, b"foo"), "[ DEL, v1 ]");
    db.flush().unwrap(); // Moves to level last-2.
    assert_eq!(all_entries_for(&db, b"foo"), "[ DEL, v1 ]");
    compact_level(&db, last - 2, None, None).unwrap();
    // DEL kept: the "last" file overlaps.
    assert_eq!(all_entries_for(&db, b"foo"), "[ DEL, v1 ]");
    compact_level(&db, last - 1, None, None).unwrap();
    // Merging last-1 with last, so we are the base level for "foo": DEL is removed (as is v1).
    assert_eq!(all_entries_for(&db, b"foo"), "[ ]");
}

#[test]
fn test_overlap_in_level0() {
    let db = DB::open("overlap_l0", cpp_options()).unwrap();

    // Fill levels 1 and 2 to disable the pushing of new memtables to levels > 0.
    db.put(b"100", b"v100").unwrap();
    db.put(b"999", b"v999").unwrap();
    db.flush().unwrap();
    db.delete(b"100").unwrap();
    db.delete(b"999").unwrap();
    db.flush().unwrap();
    assert_eq!(files_per_level_string(&db), "0,1,1");

    // Make files spanning the following ranges in level-0:
    //  files[0]  200 .. 900
    //  files[1]  300 .. 500
    // Note that files are sorted by smallest key.
    db.put(b"300", b"v300").unwrap();
    db.put(b"500", b"v500").unwrap();
    db.flush().unwrap();
    db.put(b"200", b"v200").unwrap();
    db.put(b"600", b"v600").unwrap();
    db.put(b"900", b"v900").unwrap();
    db.flush().unwrap();
    assert_eq!(files_per_level_string(&db), "2,1,1");

    // Compact away the placeholder files we created initially.
    compact_level(&db, 1, None, None).unwrap();
    compact_level(&db, 2, None, None).unwrap();
    assert_eq!(files_per_level_string(&db), "2");

    // Do a memtable compaction. Before the bug-fix, the compaction would not detect the overlap
    // with level-0 files and would incorrectly place the deletion in a deeper level.
    db.delete(b"600").unwrap();
    db.flush().unwrap();
    assert_eq!(files_per_level_string(&db), "3");
    assert_eq!(db.get(b"600"), None);
}

/// Scaled down 50x from C++ (100 MB of "B" values in 2 MB files): 2 MB in 40 KB files keeps the
/// same 50 files of "B" and the same 10-file grandparent overlap limit.
#[test]
fn test_sparse_merge() {
    const MAX_FILE_SIZE: usize = 40 * 1024;
    let mut opt = cpp_options();
    opt.compressor = None;
    opt.max_file_size = MAX_FILE_SIZE;
    let db = DB::open("sparse_merge", opt).unwrap();

    make_tables(&db, NUM_LEVELS, b"A", b"Z");

    // Suppose there is a small amount of data with prefix A, a large amount with prefix B and a
    // small amount with prefix C, and that recent updates have made small changes to all three
    // prefixes. Check that we do not do a compaction that merges all of B in one shot.
    let value = vec![b'x'; 1000];
    db.put(b"A", b"va").unwrap();
    for i in 0..2000 {
        db.put(format!("B{i:010}").as_bytes(), &value).unwrap();
    }
    db.put(b"C", b"vc").unwrap();
    db.flush().unwrap();
    compact_level(&db, 0, None, None).unwrap();

    // Make sparse update.
    db.put(b"A", b"va2").unwrap();
    db.put(b"B100", b"bvalue2").unwrap();
    db.put(b"C", b"vc2").unwrap();
    db.flush().unwrap();

    // Compactions should not cause us to create a situation where a file overlaps too much data
    // at the next level.
    let limit = 10 * MAX_FILE_SIZE;
    assert!(max_next_level_overlapping_bytes(&db) <= limit);
    compact_level(&db, 0, None, None).unwrap();
    assert!(max_next_level_overlapping_bytes(&db) <= limit);
    compact_level(&db, 1, None, None).unwrap();
    assert!(max_next_level_overlapping_bytes(&db) <= limit);
}

#[test]
fn test_approximate_sizes() {
    const N: usize = 80;
    const S1: u64 = 100_000;
    const S2: u64 = 105_000; // Allow some expansion from metadata.
    let mut opt = cpp_options();
    opt.write_buffer_size = 100_000_000; // Large write buffer.
    opt.compressor = None;
    let between = |db: &DB, start: &[u8], limit: &[u8], lo: u64, hi: u64| {
        let size = approximate_size(db, start, limit);
        assert!(
            (lo..=hi).contains(&size),
            "size({:?}, {:?}) = {size}, not in [{lo}, {hi}]",
            String::from_utf8_lossy(start),
            String::from_utf8_lossy(limit)
        );
    };
    let suffixed = |i: usize| [cpp_key(i), b".suffix".to_vec()].concat();

    let db = DB::open("approximate_sizes", opt.clone()).unwrap();
    between(&db, b"", b"xyz", 0, 0);
    drop(db);
    let db = DB::open("approximate_sizes", opt.clone()).unwrap();
    between(&db, b"", b"xyz", 0, 0);

    // Write 8MB (80 values, each 100K).
    assert_eq!(files_per_level(&db)[0], 0);
    let mut seed = 301;
    for i in 0..N {
        db.put(
            &cpp_key(i),
            &random_string(&mut seed, usize::try_from(S1).unwrap()),
        )
        .unwrap();
    }
    // 0 because get_approximate_sizes() does not account for memtable space.
    between(&db, b"", &cpp_key(50), 0, 0);
    drop(db);

    // Check sizes across recovery by reopening a few times.
    for _ in 0..3 {
        let db = DB::open("approximate_sizes", opt.clone()).unwrap();
        for compact_start in (0..N).step_by(10) {
            for i in (0..N).step_by(10) {
                let n = i as u64;
                between(&db, b"", &cpp_key(i), S1 * n, S2 * n);
                between(&db, b"", &suffixed(i), S1 * (n + 1), S2 * (n + 1));
                between(&db, &cpp_key(i), &cpp_key(i + 10), S1 * 10, S2 * 10);
            }
            between(&db, b"", &cpp_key(50), S1 * 50, S2 * 50);
            between(&db, b"", &suffixed(50), S1 * 50, S2 * 50);

            let (start, end) = (cpp_key(compact_start), cpp_key(compact_start + 9));
            compact_level(&db, 0, Some(&start), Some(&end)).unwrap();
        }
        assert_eq!(files_per_level(&db)[0], 0);
        assert!(files_per_level(&db)[1] > 0);
    }
}

#[test]
fn test_no_space() {
    let no_space = Arc::new(AtomicBool::new(false));
    let mut opt = cpp_options();
    opt.env = Arc::new(TableWriteFaultEnv {
        inner: MemEnv::new(),
        armed: Arc::new(AtomicBool::new(false)),
        budget: Arc::new(AtomicUsize::new(0)),
        no_space: no_space.clone(),
    });
    let env = opt.env.clone();
    let count_files = || env.children(Path::new("no_space")).unwrap().len();
    let db = DB::open("no_space", opt).unwrap();

    db.put(b"foo", b"v1").unwrap();
    assert_eq!(db.get(b"foo").as_deref(), Some(&b"v1"[..]));
    db.compact_range(Some(&b"a"[..]), Some(&b"z"[..])).unwrap();
    let num_files = count_files();

    // Force out-of-space errors.
    no_space.store(true, AtomicOrdering::SeqCst);
    for _ in 0..10 {
        for level in 0..NUM_LEVELS - 1 {
            let _ = compact_level(&db, level, None, None);
        }
    }
    no_space.store(false, AtomicOrdering::SeqCst);
    assert!(count_files() < num_files + 3);
    // Not in C++: the dropped writes must not have cost us the data.
    assert_eq!(db.get(b"foo").as_deref(), Some(&b"v1"[..]));
}

// --- entries that do not parse, or that LevelDB never writes --------------------------------------

/// Opens `name` in `Manual` mode, holding `a` and `z` in a level-0 table.
fn open_a_z(name: &str, filter: bool) -> (DB, Options) {
    let mut opt = options::for_test();
    opt.log = None;
    opt.compaction_mode = CompactionMode::Manual;
    if !filter {
        opt.filter_policy = None;
    }
    let db = DB::open(name, opt.clone()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"z", b"2").unwrap();
    db.flush().unwrap();
    (db, opt)
}

/// Adds a level-0 table holding the single raw entry `key` -> `value`, as a damaged or foreign
/// table could, bypassing the write path. The file's bounds span every key of these tests.
fn add_raw_table(db: &DB, opt: &Options, name: &str, key: &[u8], value: &[u8]) {
    let num = db.vset.write().new_file_number().unwrap();
    let f = opt
        .env
        .open_writable_file(&table_file_name(name, num))
        .unwrap();
    let mut topt = opt.clone();
    // A filter policy cannot hash a key too short for a tag.
    topt.filter_policy = None;
    let mut tb = TableBuilder::new(topt, f);
    tb.add(key, value).unwrap();
    let size = tb.finish().unwrap();
    let mut ve = VersionEdit::new();
    ve.add_file(
        Level::ZERO,
        NewFile {
            num,
            size,
            smallest: InternalKeyBuf::new(b"", SequenceNumber::MAX, ValueType::TypeValue),
            largest: InternalKeyBuf::new(b"\xff", SequenceNumber::ZERO, ValueType::TypeDeletion),
        },
    );
    db.vset.write().log_and_apply(ve).unwrap();
}

/// Every raw key in the tables and memtables.
fn raw_keys(db: &DB) -> Vec<Vec<u8>> {
    let (mut iter, _version) = db.merge_iterators().unwrap();
    let mut keys = vec![];
    while iter.advance() {
        keys.push(iter.current().unwrap().0);
    }
    iter.status().unwrap();
    keys
}

/// An internal key with the unknown type byte 0x42.
fn unknown_type_key(ukey: &[u8], seq: u64) -> Vec<u8> {
    let mut key = ukey.to_vec();
    key.extend_from_slice(&((seq << 8) | 0x42).to_le_bytes());
    key
}

// A key too short for a tag is dropped by compaction: it cannot bound an output table (the
// MANIFEST would reject it on reopen) and a filter policy cannot hash it.
fn compaction_drops_short_key(filter: bool) {
    let name = if filter { "short_key_f" } else { "short_key" };
    let (db, opt) = open_a_z(name, filter);
    add_raw_table(&db, &opt, name, b"\x00", b"bad");
    db.compact_range(None, None).unwrap();
    assert!(!raw_keys(&db).contains(&b"\x00".to_vec()));
    drop(db);

    let db = DB::open(name, opt).unwrap();
    assert_eq!(db.get(b"a").as_deref(), Some(&b"1"[..]));
    assert_eq!(db.get(b"z").as_deref(), Some(&b"2"[..]));
}

#[test]
fn test_compaction_drops_short_key() {
    compaction_drops_short_key(false);
}

#[test]
fn test_compaction_drops_short_key_with_filter_policy() {
    compaction_drops_short_key(true);
}

// A key with an unknown type byte is kept, as in LevelDB, and does not hide the older versions of
// its user key; reads report it as corruption.
#[test]
fn test_compaction_keeps_unknown_type_key() {
    let name = "unknown_type";
    let (db, opt) = open_a_z(name, true);
    db.put(b"m", b"old").unwrap();
    db.flush().unwrap();
    // The newest version of m, once another write makes sequence number 4 visible.
    let corrupt = unknown_type_key(b"m", 4);
    add_raw_table(&db, &opt, name, &corrupt, b"bad");
    db.put(b"b", b"3").unwrap();
    db.compact_range(None, None).unwrap();
    let keys = raw_keys(&db);
    assert!(keys.contains(&corrupt));
    let older = keys
        .iter()
        .filter(|k| InternalKey::from_bytes(k).user_key().as_bytes() == b"m")
        .count();
    assert_eq!(older, 2, "the corrupt entry hid the older version");
    drop(db);

    let db = DB::open(name, opt).unwrap();
    assert_eq!(db.try_get(b"m").unwrap_err().code, StatusCode::Corruption);
    assert_eq!(db.get(b"a").as_deref(), Some(&b"1"[..]));
}

// LevelDB never writes sequence number 0, but it is a valid entry: compaction used to drop it.
#[test]
fn test_compaction_keeps_sequence_zero() {
    let name = "seq_zero";
    let (db, opt) = open_a_z(name, true);
    let key = InternalKeyBuf::new(b"m", SequenceNumber::ZERO, ValueType::TypeValue);
    add_raw_table(&db, &opt, name, key.as_bytes(), b"zero");
    db.compact_range(None, None).unwrap();
    assert!(raw_keys(&db).contains(&key.as_bytes().to_vec()));
    drop(db);

    let db = DB::open(name, opt).unwrap();
    assert_eq!(db.get(b"m").as_deref(), Some(&b"zero"[..]));
}
