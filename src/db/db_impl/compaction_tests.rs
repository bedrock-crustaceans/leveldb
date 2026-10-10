//! Compaction tests that need `DBInner` internals (per-level file counts).

use super::*;

use crate::options;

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

    db.compact_range(b"b000", b"z999").unwrap();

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
    db.compact_range(b"", b"c").unwrap();
    assert_eq!(files_per_level_string(&db), "1,1,1");

    // Compaction range falls after files.
    db.compact_range(b"r", b"z").unwrap();
    assert_eq!(files_per_level_string(&db), "1,1,1");

    // Compaction range overlaps files.
    db.compact_range(b"p1", b"p9").unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");

    // Populate a different range.
    make_tables(&db, 3, b"c", b"e");
    assert_eq!(files_per_level_string(&db), "1,1,2");

    // Compact just the new range.
    db.compact_range(b"b", b"f").unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,2");

    // Compact all.
    make_tables(&db, 1, b"a", b"z");
    assert_eq!(files_per_level_string(&db), "0,1,2");
    db.compact_range(b"", &[0xff; 16]).unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");
}

/// C++ only compacts levels shallower than the deepest one holding data in the range.
#[test]
fn test_compact_range_keeps_deepest_level_in_place() {
    let db = DB::open("deepest", small_file_options(CompactionMode::Manual)).unwrap();
    db.put(b"a000", b"x").unwrap();
    db.flush().unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");

    db.compact_range(b"a000", b"a999").unwrap();
    assert_eq!(files_per_level_string(&db), "0,0,1");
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
    db.compact_range(b"a", b"z").unwrap();
    let num_files = count_files();
    for _ in 0..10 {
        db.put(b"foo", b"v2").unwrap();
        db.compact_range(b"a", b"z").unwrap();
    }
    assert_eq!(count_files(), num_files);
}
