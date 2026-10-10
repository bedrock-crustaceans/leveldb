//! Compaction tests that need `DBInner` internals (per-level file counts).

use super::*;

use crate::options;

fn files_per_level(db: &DB) -> Vec<usize> {
    let v = db.current();
    let v = v.read();
    (0..NUM_LEVELS).map(|l| v.num_level_files(l)).collect()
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
