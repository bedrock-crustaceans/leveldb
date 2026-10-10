//! Compaction tests that need `DBInner` internals (per-level file counts, live files).

use super::*;

use crate::env::mem_env::MemEnv;
use crate::env::{Logger, RandomAccess};
use crate::options;

use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};

fn files_per_level(db: &DB) -> Vec<usize> {
    let v = db.current();
    let v = v.read();
    (0..NUM_LEVELS).map(|l| v.num_level_files(l)).collect()
}

/// `FilesPerLevel` from db_test.cc: comma-separated counts, trailing empty levels omitted.
fn files_per_level_string(db: &DB) -> String {
    let counts: Vec<String> = files_per_level(db).iter().map(|n| n.to_string()).collect();
    let last = counts.iter().rposition(|n| n != "0").map_or(0, |i| i + 1);
    counts[..last].join(",")
}

/// `MakeTables` from db_test.cc: `n` single-flush tables, each spanning `small..=large`.
fn make_tables(db: &DB, n: usize, small: &[u8], large: &[u8]) {
    for _ in 0..n {
        db.put(small, b"begin").unwrap();
        db.put(large, b"end").unwrap();
        db.flush().unwrap();
    }
}

/// A deterministic, incompressible 200-byte value.
fn value(i: usize) -> Vec<u8> {
    let mut x = (i as u64)
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (0..200)
        .map(|_| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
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
        db.put(format!("b{:03}", i).as_bytes(), &value(i)).unwrap();
    }
    db.flush().unwrap();
    // Two L0 files; the newest reaches up to y000, past every L1 file.
    for i in 100..150 {
        db.put(format!("b{:03}", i).as_bytes(), &value(i + 1000))
            .unwrap();
    }
    db.put(b"y000", b"y0").unwrap();
    db.flush().unwrap();
    for i in 120..130 {
        db.put(format!("b{:03}", i).as_bytes(), &value(i + 2000))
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
        "L1 files in the range were skipped: {:?}",
        levels
    );
}

/// Port of db_test.cc `ManualCompaction`.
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
    assert_eq!(core.cstats[1].read, 0, "{:?}", core.cstats);
    assert!(core.cstats[2].read > 0, "{:?}", core.cstats);
}

/// Port of db_test.cc `FilesDeletedAfterCompaction`.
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
    let key = |i: usize| format!("k{:03}", i).into_bytes();

    let mut opt = small_file_options(mode);
    opt.write_buffer_size = 2048;
    let db = DB::open("model", opt).unwrap();
    let mut rng = seed;
    let mut next = || {
        rng = rng
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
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
                assert_eq!(
                    db.get(&key(i)),
                    model.get(&key(i)).cloned(),
                    "step {}",
                    step
                );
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
    while let Some((k, v)) = it.next() {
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

/// While armed, writes to table files fail once `budget` bytes have been written.
struct TableWriteFaultEnv {
    inner: MemEnv,
    armed: Arc<AtomicBool>,
    budget: Arc<AtomicUsize>,
}

struct TableWriteFaultFile {
    inner: Box<dyn WritableFile + Send + Sync>,
    armed: Arc<AtomicBool>,
    budget: Arc<AtomicUsize>,
}

impl Write for TableWriteFaultFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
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
    fn sleep_for(&self, micros: u32) {
        self.inner.sleep_for(micros)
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
            assert_eq!(self.db.get(format!("k{:04}", i).as_bytes()), Some(value(i)));
        }
    }
}

/// C++ deletes the outputs of a failed compaction, latches the error and keeps the inputs.
#[test]
fn test_compaction_output_write_failure() {
    for mode in [CompactionMode::Manual, CompactionMode::Background] {
        let f = FaultyDb::open(mode);
        for i in 0..400 {
            f.db.put(format!("k{:04}", i).as_bytes(), &value(i))
                .unwrap();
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

        assert!(r.is_err(), "{:?}", mode);
        f.assert_failed_cleanly(tables_before, 1..399);
    }
}

/// C++ `BuildTable` deletes the partial file of a failed memtable flush and latches the error.
#[test]
fn test_memtable_flush_write_failure() {
    for mode in [CompactionMode::Manual, CompactionMode::Background] {
        let f = FaultyDb::open(mode);
        for i in 0..400 {
            f.db.put(format!("k{:04}", i).as_bytes(), &value(i))
                .unwrap();
        }
        let tables_before = f.table_files();

        let r = f.with_fault(9000, |db| db.flush());

        assert!(r.is_err(), "{:?}", mode);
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
            db.put(format!("k{:04}", i).as_bytes(), &value(i)).unwrap();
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
                    Ok(true) => continue,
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
