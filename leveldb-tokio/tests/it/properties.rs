use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options, Property};

const LEVELS: usize = 7;
const STATS_HEADER: [&str; 3] = [
    "                               Compactions",
    "Level  Files Size(MB) Time(sec) Read(MB) Write(MB)",
    "--------------------------------------------------",
];

struct Probe {
    db: Db,
}

#[derive(Debug, Clone, Copy)]
struct StatsRow {
    level: usize,
    files: usize,
    size_mb: f64,
    read_mb: f64,
    write_mb: f64,
}

impl Probe {
    async fn new() -> Probe {
        let opts = Options::default().create_if_missing(true);
        let db = Db::open_with(MemFiles::new(), opts).await.unwrap();
        Probe { db }
    }

    async fn raw(&self, name: &str) -> Option<String> {
        self.db.property_raw(name).await.unwrap()
    }

    async fn number(&self, name: &str) -> usize {
        self.raw(name).await.unwrap().parse().unwrap()
    }

    async fn files_at(&self, level: usize) -> usize {
        self.number(&format!("leveldb.num-files-at-level{level}"))
            .await
    }

    async fn level_counts(&self) -> Vec<usize> {
        let mut counts = Vec::with_capacity(LEVELS);
        for level in 0..LEVELS {
            counts.push(self.files_at(level).await);
        }
        counts
    }

    async fn shape(&self) -> String {
        let counts = self.level_counts().await;
        let used = counts.iter().rposition(|&n| n > 0).map_or(0, |i| i + 1);
        let words: Vec<String> = counts[..used].iter().map(usize::to_string).collect();
        words.join(",")
    }

    async fn flush_spanning_table(&self) {
        self.db.put(b"a", b"begin").await.unwrap();
        self.db.put(b"z", b"end").await.unwrap();
        self.db.flush().await.unwrap();
    }

    async fn stats(&self) -> Vec<StatsRow> {
        parse_stats(&self.raw("leveldb.stats").await.unwrap())
    }

    async fn bulk_load(&self, rows: usize, seed: usize) {
        for n in 0..rows {
            self.db
                .put(format!("key{n:06}").as_bytes(), noise(seed + n, 1000))
                .await
                .unwrap();
        }
        self.db.flush().await.unwrap();
    }
}

fn noise(seed: usize, len: usize) -> Vec<u8> {
    let mut state = seed as u64 ^ 0xdead_beef_cafe_f00d;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[3]
        })
        .collect()
}

fn parse_stats(text: &str) -> Vec<StatsRow> {
    let mut lines = text.lines();
    for expected in STATS_HEADER {
        assert_eq!(lines.next(), Some(expected));
    }
    lines
        .map(|line| {
            let cols: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(cols.len(), 6, "malformed stats row {line:?}");
            StatsRow {
                level: cols[0].parse().unwrap(),
                files: cols[1].parse().unwrap(),
                size_mb: cols[2].parse().unwrap(),
                read_mb: cols[4].parse().unwrap(),
                write_mb: cols[5].parse().unwrap(),
            }
        })
        .collect()
}

#[tokio::test]
async fn file_counts_follow_flushes_then_compaction() {
    let p = Probe::new().await;
    assert_eq!(p.shape().await, "");

    for expected in ["0,0,1", "0,1,1", "1,1,1"] {
        p.flush_spanning_table().await;
        assert_eq!(p.shape().await, expected);
    }

    for _ in 0..4 {
        p.flush_spanning_table().await;
    }
    p.db.wait_idle().await.unwrap();
    assert!(p.files_at(0).await < 4, "{}", p.shape().await);

    p.db.compact_range(None, None).await.unwrap();
    assert_eq!(p.shape().await, "0,0,1");
}

#[tokio::test]
async fn level_property_parses_digits_strictly() {
    let p = Probe::new().await;
    p.flush_spanning_table().await;

    let accepted = [
        ("leveldb.num-files-at-level2", "1"),
        ("leveldb.num-files-at-level6", "0"),
        ("leveldb.num-files-at-level002", "1"),
    ];
    for (name, count) in accepted {
        assert_eq!(p.raw(name).await.as_deref(), Some(count), "{name}");
    }

    let bad_suffixes = [
        "",
        "7",
        "+2",
        "-2",
        " 2",
        "2 ",
        "2x",
        "99999999999999999999999",
    ];
    let mut rejected: Vec<String> = bad_suffixes
        .iter()
        .map(|tail| format!("leveldb.num-files-at-level{tail}"))
        .collect();
    rejected.push("num-files-at-level2".into());
    for name in &rejected {
        assert_eq!(p.raw(name).await, None, "{name}");
    }
}

#[tokio::test]
async fn unrecognised_property_names_yield_none() {
    let p = Probe::new().await;
    let names = [
        "",
        "leveldb.",
        "leveldb.foo",
        "leveldb.stats ",
        "leveldb.Stats",
        "stats",
        "rocksdb.stats",
    ];
    for name in names.iter().copied() {
        assert_eq!(p.raw(name).await, None, "{name:?}");
    }
}

#[tokio::test]
async fn stats_report_flushed_tables() {
    let p = Probe::new().await;
    assert!(p.stats().await.is_empty());

    p.bulk_load(2200, 0).await;

    let rows = p.stats().await;
    assert!(!rows.is_empty());
    for row in &rows {
        assert_eq!(
            row.files,
            p.files_at(row.level).await,
            "level {}",
            row.level
        );
    }
    let listed: usize = rows.iter().map(|r| r.files).sum();
    assert_eq!(listed, p.level_counts().await.iter().sum::<usize>());

    let populated = rows.iter().find(|r| r.files > 0).unwrap();
    assert!(populated.size_mb >= 2.0, "{rows:?}");
    assert!(populated.write_mb >= 2.0, "{rows:?}");
    assert!(
        populated.read_mb.abs() < f64::EPSILON,
        "flush read tables: {rows:?}"
    );
}

#[tokio::test]
async fn stats_attribute_compaction_reads_to_output_level() {
    let p = Probe::new().await;
    p.bulk_load(1200, 0).await;
    p.bulk_load(1200, 1200).await;
    p.db.compact_range(None, None).await.unwrap();
    p.db.wait_idle().await.unwrap();

    let rows = p.stats().await;
    let total_read: f64 = rows.iter().map(|r| r.read_mb).sum();
    assert!(total_read >= 2.0, "{rows:?}");

    let deepest = |keep: fn(&StatsRow) -> bool| {
        rows.iter()
            .filter(|r| keep(r))
            .map(|r| r.level)
            .max()
            .unwrap()
    };
    assert_eq!(
        deepest(|r| r.read_mb > 0.0),
        deepest(|r| r.files > 0),
        "{rows:?}"
    );
}

#[tokio::test]
async fn sstables_dump_has_a_header_per_level() {
    let p = Probe::new().await;
    let blank: Vec<String> = (0..LEVELS).map(|l| format!("--- level {l} ---")).collect();
    assert_eq!(
        p.raw("leveldb.sstables").await.unwrap(),
        blank.join("\n") + "\n"
    );

    p.db.put(b"a", b"1").await.unwrap();
    p.db.put(b"z\x01", b"2").await.unwrap();
    p.db.flush().await.unwrap();

    let dump = p.raw("leveldb.sstables").await.unwrap();
    let lines: Vec<&str> = dump.lines().collect();
    assert_eq!(lines.len(), LEVELS + 1, "{dump}");
    assert_eq!(lines[..3], blank[..3]);
    assert_eq!(lines[4], blank[3]);

    let entry = lines[3];
    let (number, tail) = entry.trim_start().split_once(':').unwrap();
    let (bytes, bounds) = tail.split_once('[').unwrap();
    assert!(number.parse::<u64>().unwrap() > 0, "{entry}");
    assert!(bytes.parse::<u64>().unwrap() > 0, "{entry}");
    assert_eq!(bounds, "'a' @ 1 : 1 .. 'z\\x01' @ 2 : 1]", "{entry}");
}

#[tokio::test]
async fn memory_usage_grows_with_memtable_and_block_cache() {
    let p = Probe::new().await;
    let usage = || p.number("leveldb.approximate-memory-usage");

    let baseline = usage().await;
    for n in 0..1000 {
        p.db.put(format!("key{n:06}").as_bytes(), noise(n, 100))
            .await
            .unwrap();
    }
    let buffered = usage().await;
    assert!(buffered >= baseline + 100_000, "{baseline} -> {buffered}");

    p.db.flush().await.unwrap();
    let flushed = usage().await;
    assert!(flushed < buffered, "{buffered} -> {flushed}");

    for n in 0..1000 {
        let hit = p.db.get(format!("key{n:06}").as_bytes()).await.unwrap();
        assert!(hit.is_some());
    }
    let warmed = usage().await;
    assert!(warmed >= flushed + 100_000, "{flushed} -> {warmed}");
}

#[tokio::test]
async fn typed_and_raw_property_lookups_agree() {
    let p = Probe::new().await;
    p.db.put("k", "v").await.unwrap();
    p.db.flush().await.unwrap();

    let pairs = [
        (Property::NumFilesAtLevel(0), "leveldb.num-files-at-level0"),
        (Property::SsTables, "leveldb.sstables"),
        (
            Property::ApproximateMemoryUsage,
            "leveldb.approximate-memory-usage",
        ),
    ];
    for (typed, raw_name) in pairs {
        assert_eq!(typed.to_string(), raw_name);
        assert_eq!(p.db.property(typed).await.unwrap(), p.raw(raw_name).await);
    }
    for present in [Property::Stats, Property::BlockCache] {
        assert!(p.db.property(present).await.unwrap().is_some());
    }
    assert_eq!(
        p.db.property(Property::NumFilesAtLevel(99)).await.unwrap(),
        None
    );
}
