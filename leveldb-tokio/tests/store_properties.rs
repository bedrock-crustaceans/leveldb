use std::fmt::Write as _;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options, Property};

const NUM_LEVELS: usize = 7;

async fn open() -> Db {
    let opt = Options::default().create_if_missing(true);
    Db::open_with(MemFiles::new(), opt).await.unwrap()
}

async fn property(db: &Db, name: &str) -> Option<String> {
    db.property_raw(name).await.unwrap()
}

async fn files_at(db: &Db, level: usize) -> usize {
    property(db, &format!("leveldb.num-files-at-level{level}"))
        .await
        .unwrap()
        .parse()
        .unwrap()
}

async fn all_files_at(db: &Db) -> Vec<usize> {
    let mut counts = Vec::new();
    for level in 0..NUM_LEVELS {
        counts.push(files_at(db, level).await);
    }
    counts
}

async fn files_per_level(db: &Db) -> String {
    let counts: Vec<String> = all_files_at(db)
        .await
        .iter()
        .map(ToString::to_string)
        .collect();
    let last = counts.iter().rposition(|n| n != "0").map_or(0, |i| i + 1);
    counts[..last].join(",")
}

async fn flush_overlapping_table(db: &Db) {
    db.put(b"a", b"begin").await.unwrap();
    db.put(b"z", b"end").await.unwrap();
    db.flush().await.unwrap();
}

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

#[tokio::test]
async fn num_files_at_level_tracks_flushes_and_compaction() {
    let db = open().await;
    assert_eq!(files_per_level(&db).await, "");

    flush_overlapping_table(&db).await;
    assert_eq!(files_per_level(&db).await, "0,0,1");
    flush_overlapping_table(&db).await;
    assert_eq!(files_per_level(&db).await, "0,1,1");
    flush_overlapping_table(&db).await;
    assert_eq!(files_per_level(&db).await, "1,1,1");

    for _ in 0..4 {
        flush_overlapping_table(&db).await;
    }
    db.wait_idle().await.unwrap();
    assert!(files_at(&db, 0).await < 4, "{}", files_per_level(&db).await);

    db.compact_range(None, None).await.unwrap();
    assert_eq!(files_per_level(&db).await, "0,0,1");
}

#[tokio::test]
async fn num_files_at_level_accepts_only_a_level_number() {
    let db = open().await;
    flush_overlapping_table(&db).await;

    assert_eq!(
        property(&db, "leveldb.num-files-at-level2")
            .await
            .as_deref(),
        Some("1")
    );
    assert_eq!(
        property(&db, "leveldb.num-files-at-level6")
            .await
            .as_deref(),
        Some("0")
    );
    assert_eq!(
        property(&db, "leveldb.num-files-at-level002")
            .await
            .as_deref(),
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
        assert_eq!(property(&db, name).await, None, "{name}");
    }
}

#[tokio::test]
async fn unknown_property_is_none() {
    let db = open().await;
    for name in [
        "",
        "leveldb.",
        "leveldb.foo",
        "leveldb.stats ",
        "leveldb.Stats",
        "stats",
        "rocksdb.stats",
    ] {
        assert_eq!(property(&db, name).await, None, "{name:?}");
    }
}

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

#[tokio::test]
async fn stats_lists_levels_with_files_or_compaction_time() {
    let db = open().await;
    assert_eq!(
        stats_rows(&property(&db, "leveldb.stats").await.unwrap()).len(),
        0
    );

    for i in 0..2200 {
        db.put(format!("key{i:06}").as_bytes(), value(i, 1000))
            .await
            .unwrap();
    }
    db.flush().await.unwrap();

    let rows = stats_rows(&property(&db, "leveldb.stats").await.unwrap());
    assert_ne!(rows.len(), 0);
    for &(level, files, ..) in &rows {
        assert_eq!(files, files_at(&db, level).await, "level {level}");
    }
    let total_files: usize = rows.iter().map(|r| r.1).sum();
    assert_eq!(total_files, all_files_at(&db).await.iter().sum::<usize>());
    let (_, _, size, _, read, written) = rows.iter().find(|r| r.1 > 0).copied().unwrap();
    assert!(size >= 2.0, "{rows:?}");
    assert!(written >= 2.0, "{rows:?}");
    assert!(
        read.abs() < f64::EPSILON,
        "a memtable flush reads no tables: {rows:?}"
    );
}

#[tokio::test]
async fn stats_charge_a_compaction_to_its_output_level() {
    let db = open().await;
    for round in 0..2 {
        for i in 0..1200 {
            db.put(
                format!("key{i:06}").as_bytes(),
                value(round * 1200 + i, 1000),
            )
            .await
            .unwrap();
        }
        db.flush().await.unwrap();
    }
    db.compact_range(None, None).await.unwrap();
    db.wait_idle().await.unwrap();

    let rows = stats_rows(&property(&db, "leveldb.stats").await.unwrap());
    let read: f64 = rows.iter().map(|r| r.4).sum();
    assert!(read >= 2.0, "the compaction read both tables: {rows:?}");
    let deepest_with_read = rows
        .iter()
        .filter(|r| r.4 > 0.0)
        .map(|r| r.0)
        .max()
        .unwrap();
    let deepest_with_files = rows.iter().filter(|r| r.1 > 0).map(|r| r.0).max().unwrap();
    assert_eq!(deepest_with_read, deepest_with_files, "{rows:?}");
}

#[tokio::test]
async fn sstables_lists_every_level_and_the_flushed_file() {
    let db = open().await;
    let empty = property(&db, "leveldb.sstables").await.unwrap();
    let expected = (0..NUM_LEVELS).fold(String::new(), |mut out, l| {
        writeln!(out, "--- level {l} ---").unwrap();
        out
    });
    assert_eq!(empty, expected);

    db.put(b"a", b"1").await.unwrap();
    db.put(b"z\x01", b"2").await.unwrap();
    db.flush().await.unwrap();

    let sstables = property(&db, "leveldb.sstables").await.unwrap();
    let lines: Vec<&str> = sstables.lines().collect();
    assert_eq!(lines.len(), NUM_LEVELS + 1, "{sstables}");
    assert_eq!(lines[0], "--- level 0 ---");
    assert_eq!(lines[1], "--- level 1 ---");
    assert_eq!(lines[2], "--- level 2 ---");
    let file = lines[3];
    let (num, rest) = file.strip_prefix(' ').unwrap().split_once(':').unwrap();
    let (size, range) = rest.split_once('[').unwrap();
    assert!(num.parse::<u64>().unwrap() > 0, "{file}");
    assert!(size.parse::<u64>().unwrap() > 0, "{file}");
    assert_eq!(range, "'a' @ 1 : 1 .. 'z\\x01' @ 2 : 1]", "{file}");
    assert_eq!(lines[4], "--- level 3 ---");
}

async fn usage(db: &Db) -> usize {
    property(db, "leveldb.approximate-memory-usage")
        .await
        .unwrap()
        .parse()
        .unwrap()
}

#[tokio::test]
async fn approximate_memory_usage_counts_memtable_and_block_cache() {
    let db = open().await;

    let empty = usage(&db).await;
    for i in 0..1000 {
        db.put(format!("key{i:06}").as_bytes(), value(i, 100))
            .await
            .unwrap();
    }
    let filled = usage(&db).await;
    assert!(filled >= empty + 100 * 1000, "{empty} -> {filled}");

    db.flush().await.unwrap();
    let flushed = usage(&db).await;
    assert!(flushed < filled, "{filled} -> {flushed}");

    for i in 0..1000 {
        assert!(
            db.get(format!("key{i:06}").as_bytes())
                .await
                .unwrap()
                .is_some()
        );
    }
    let cached = usage(&db).await;
    assert!(cached >= flushed + 100 * 1000, "{flushed} -> {cached}");
}

#[tokio::test]
async fn typed_properties_answer_like_their_names() {
    let db = open().await;
    db.put("k", "v").await.unwrap();
    db.flush().await.unwrap();
    for (typed, name) in [
        (Property::NumFilesAtLevel(0), "leveldb.num-files-at-level0"),
        (Property::SsTables, "leveldb.sstables"),
        (
            Property::ApproximateMemoryUsage,
            "leveldb.approximate-memory-usage",
        ),
    ] {
        assert_eq!(typed.name(), name);
        assert_eq!(
            db.property(typed).await.unwrap(),
            db.property_raw(name).await.unwrap()
        );
    }
    assert!(db.property(Property::Stats).await.unwrap().is_some());
    assert!(db.property(Property::BlockCache).await.unwrap().is_some());
    assert_eq!(
        db.property(Property::NumFilesAtLevel(99)).await.unwrap(),
        None
    );
}
