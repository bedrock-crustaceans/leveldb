//! `DB::get_property`, LevelDB's `GetProperty`.

use std::fmt::Write as _;
use std::sync::Arc;

use rusty_leveldb::{CompactionMode, DB, MemEnv, Options};

const NUM_LEVELS: usize = 7;

fn open(mode: CompactionMode) -> DB {
    let opt = Options {
        env: Arc::new(MemEnv::new()),
        compaction_mode: mode,
        ..Options::default()
    };
    DB::open("db", opt).unwrap()
}

fn files_at(db: &DB, level: usize) -> usize {
    db.get_property(&format!("leveldb.num-files-at-level{level}"))
        .unwrap()
        .parse()
        .unwrap()
}

/// `FilesPerLevel` from `db_test.cc`: comma-separated counts, trailing empty levels omitted.
fn files_per_level(db: &DB) -> String {
    let counts: Vec<String> = (0..NUM_LEVELS)
        .map(|l| files_at(db, l).to_string())
        .collect();
    let last = counts.iter().rposition(|n| n != "0").map_or(0, |i| i + 1);
    counts[..last].join(",")
}

/// Writes a table spanning `a..=z` and flushes it.
fn flush_overlapping_table(db: &DB) {
    db.put(b"a", b"begin").unwrap();
    db.put(b"z", b"end").unwrap();
    db.flush().unwrap();
}

/// A deterministic, incompressible value.
fn value(i: usize, len: usize) -> Vec<u8> {
    let mut x = (i as u64)
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (0..len)
        .map(|_| {
            x = x
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            u8::try_from((x >> 33) & 0xff).unwrap()
        })
        .collect()
}

#[test]
fn num_files_at_level_tracks_flushes_and_compaction() {
    let db = open(CompactionMode::Manual);
    assert_eq!(files_per_level(&db), "");

    // Each flush lands one level shallower than the overlapping table before it, as in C++.
    flush_overlapping_table(&db);
    assert_eq!(files_per_level(&db), "0,0,1");
    flush_overlapping_table(&db);
    assert_eq!(files_per_level(&db), "0,1,1");
    flush_overlapping_table(&db);
    assert_eq!(files_per_level(&db), "1,1,1");

    // Manual mode never compacts on its own, so L0 grows past the compaction trigger.
    for _ in 0..4 {
        flush_overlapping_table(&db);
    }
    assert_eq!(files_per_level(&db), "5,1,1");

    db.compact_range(None, None).unwrap();
    assert_eq!(files_per_level(&db), "0,0,1");
}

#[test]
fn num_files_at_level_accepts_only_a_level_number() {
    let db = open(CompactionMode::Manual);
    flush_overlapping_table(&db);

    assert_eq!(
        db.get_property("leveldb.num-files-at-level2").as_deref(),
        Some("1")
    );
    assert_eq!(
        db.get_property("leveldb.num-files-at-level6").as_deref(),
        Some("0")
    );
    assert_eq!(
        db.get_property("leveldb.num-files-at-level002").as_deref(),
        Some("1")
    );
    for name in [
        "leveldb.num-files-at-level",
        "leveldb.num-files-at-level7",
        "leveldb.num-files-at-level+2",
        "leveldb.num-files-at-level-2",
        "leveldb.num-files-at-level 2",
        "leveldb.num-files-at-level2 ",
        "leveldb.num-files-at-level2x",
        "leveldb.num-files-at-level99999999999999999999999",
        "num-files-at-level2",
    ] {
        assert_eq!(db.get_property(name), None, "{name}");
    }
}

#[test]
fn unknown_property_is_none() {
    let db = open(CompactionMode::Manual);
    for name in [
        "",
        "leveldb.",
        "leveldb.foo",
        "leveldb.stats ",
        "leveldb.Stats",
        "stats",
        "rocksdb.stats",
    ] {
        assert_eq!(db.get_property(name), None, "{name:?}");
    }
}

/// Parses the rows of `leveldb.stats` into (level, files, size, time, read, write).
fn stats_rows(stats: &str) -> Vec<(usize, usize, f64, f64, f64, f64)> {
    let mut lines = stats.lines();
    assert_eq!(
        lines.next(),
        Some("                               Compactions")
    );
    assert_eq!(
        lines.next(),
        Some("Level  Files Size(MB) Time(sec) Read(MB) Write(MB)")
    );
    assert_eq!(
        lines.next(),
        Some("--------------------------------------------------")
    );
    lines
        .map(|line| {
            let cols: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(cols.len(), 6, "{line:?}");
            (
                cols[0].parse().unwrap(),
                cols[1].parse().unwrap(),
                cols[2].parse().unwrap(),
                cols[3].parse().unwrap(),
                cols[4].parse().unwrap(),
                cols[5].parse().unwrap(),
            )
        })
        .collect()
}

#[test]
fn stats_lists_levels_with_files_or_compaction_time() {
    let db = open(CompactionMode::Manual);
    assert!(stats_rows(&db.get_property("leveldb.stats").unwrap()).is_empty());

    // Over 2 MiB of incompressible data, so the size and write columns round to non-zero.
    for i in 0..2200 {
        db.put(format!("key{i:06}").as_bytes(), &value(i, 1000))
            .unwrap();
    }
    db.flush().unwrap();

    let rows = stats_rows(&db.get_property("leveldb.stats").unwrap());
    assert!(!rows.is_empty());
    for &(level, files, ..) in &rows {
        assert_eq!(files, files_at(&db, level), "level {level}");
    }
    let total_files: usize = rows.iter().map(|r| r.1).sum();
    assert_eq!(total_files, (0..NUM_LEVELS).map(|l| files_at(&db, l)).sum());
    let (_, _, size, _, read, written) = rows.iter().find(|r| r.1 > 0).copied().unwrap();
    assert!(size >= 2.0, "{rows:?}");
    assert!(written >= 2.0, "{rows:?}");
    assert!(
        read.abs() < f64::EPSILON,
        "a memtable flush reads no tables: {rows:?}"
    );
}

/// C++ charges a compaction to the level it writes, not the level it starts from.
#[test]
fn stats_charge_a_compaction_to_its_output_level() {
    let db = open(CompactionMode::Manual);
    // Two overlapping 1.2 MiB tables: the first is flushed to L2, the second to L1.
    for round in 0..2 {
        for i in 0..1200 {
            db.put(
                format!("key{i:06}").as_bytes(),
                &value(round * 1200 + i, 1000),
            )
            .unwrap();
        }
        db.flush().unwrap();
    }
    assert_eq!(files_per_level(&db), "0,1,1");

    db.compact_range(None, None).unwrap();
    assert_eq!(files_per_level(&db), "0,0,1");

    let rows = stats_rows(&db.get_property("leveldb.stats").unwrap());
    let read = |level| rows.iter().find(|r| r.0 == level).map(|r| r.4);
    assert_eq!(read(1), Some(0.0), "{rows:?}");
    assert!(read(2).unwrap() >= 2.0, "{rows:?}");
}

#[test]
fn sstables_lists_every_level_and_the_flushed_file() {
    let db = open(CompactionMode::Manual);
    let empty = db.get_property("leveldb.sstables").unwrap();
    let expected = (0..NUM_LEVELS).fold(String::new(), |mut out, l| {
        writeln!(out, "--- level {l} ---").unwrap();
        out
    });
    assert_eq!(empty, expected);

    db.put(b"a", b"1").unwrap();
    db.put(b"z\x01", b"2").unwrap();
    db.flush().unwrap();

    let sstables = db.get_property("leveldb.sstables").unwrap();
    let lines: Vec<&str> = sstables.lines().collect();
    assert_eq!(lines.len(), NUM_LEVELS + 1, "{sstables}");
    assert_eq!(lines[0], "--- level 0 ---");
    assert_eq!(lines[1], "--- level 1 ---");
    assert_eq!(lines[2], "--- level 2 ---");
    // " <number>:<size>['<smallest>' @ <seq> : <type> .. '<largest>' @ <seq> : <type>]", with
    // non-printable bytes escaped as \xNN.
    let file = lines[3];
    let (num, rest) = file.strip_prefix(' ').unwrap().split_once(':').unwrap();
    let (size, range) = rest.split_once('[').unwrap();
    assert!(num.parse::<u64>().unwrap() > 0, "{file}");
    assert!(size.parse::<u64>().unwrap() > 0, "{file}");
    assert_eq!(range, "'a' @ 1 : 1 .. 'z\\x01' @ 2 : 1]", "{file}");
    assert_eq!(lines[4], "--- level 3 ---");
}

#[test]
fn approximate_memory_usage_counts_memtable_and_block_cache() {
    let db = open(CompactionMode::Manual);
    let usage = |db: &DB| -> usize {
        db.get_property("leveldb.approximate-memory-usage")
            .unwrap()
            .parse()
            .unwrap()
    };

    let empty = usage(&db);
    for i in 0..1000 {
        db.put(format!("key{i:06}").as_bytes(), &value(i, 100))
            .unwrap();
    }
    let filled = usage(&db);
    assert!(filled >= empty + 100 * 1000, "{empty} -> {filled}");

    db.flush().unwrap();
    let flushed = usage(&db);
    assert!(flushed < filled, "{filled} -> {flushed}");

    // Reading the table loads its blocks into the block cache.
    for i in 0..1000 {
        assert!(db.get(format!("key{i:06}").as_bytes()).is_some());
    }
    let cached = usage(&db);
    assert!(cached >= flushed + 100 * 1000, "{flushed} -> {cached}");
}
