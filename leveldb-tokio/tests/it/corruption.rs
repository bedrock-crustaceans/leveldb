use std::ops::RangeInclusive;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use crate::support::rng::SplitMix;
use crate::support::special_io::{Faults, SpecialIo};
use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{
    Cursor, Db, Entry, Error, ErrorKind, Options, Property, Result, WriteBatch, WriteOptions,
};

const PAYLOAD: usize = 1000;
const MID_BLOCK: i64 = 50_000;

fn payload(n: u64) -> Vec<u8> {
    let mut rng = SplitMix::new(n);
    (0..PAYLOAD)
        .map(|_| rng.next_u64().to_le_bytes()[0])
        .collect()
}

fn numeric_key(n: u64) -> Vec<u8> {
    format!("{n:016}").into_bytes()
}

#[derive(Clone, Copy)]
enum Kind {
    Log,
    Table,
    Manifest,
}

fn serial_of(id: FileId, kind: Kind) -> Option<u64> {
    match (id, kind) {
        (FileId::Log(n), Kind::Log)
        | (FileId::Table(n), Kind::Table)
        | (FileId::Manifest(n), Kind::Manifest) => Some(n.get()),
        _ => None,
    }
}

#[derive(Clone, Copy)]
enum Dir {
    Forward,
    Backward,
}

const BOTH: [Dir; 2] = [Dir::Forward, Dir::Backward];

impl Dir {
    async fn start(self, cur: &Cursor) -> Result<Option<Entry>> {
        match self {
            Dir::Forward => cur.seek_to_first().await,
            Dir::Backward => cur.seek_to_last().await,
        }
    }

    async fn step(self, cur: &Cursor) -> Result<Option<Entry>> {
        match self {
            Dir::Forward => cur.advance().await,
            Dir::Backward => cur.prev().await,
        }
    }
}

async fn walk(cur: &Cursor, dir: Dir) -> (usize, Option<Error>) {
    let mut seen = 0;
    let mut res = dir.start(cur).await;
    loop {
        match res {
            Ok(Some(_)) => seen += 1,
            Ok(None) => return (seen, None),
            Err(e) => return (seen, Some(e)),
        }
        res = dir.step(cur).await;
    }
}

fn strict_opts() -> Options {
    Options::default()
        .create_if_missing(true)
        .no_compression()
        .verify_checksums(true)
}

struct Lab {
    mem: MemFiles,
    faults: Arc<Faults>,
    db: Option<Db>,
    opts: Options,
}

#[derive(Default, Debug)]
struct Audit {
    intact: u64,
    wrong_value: u64,
    junk_keys: u64,
    gaps: u64,
}

impl Lab {
    async fn new() -> Lab {
        let mut lab = Lab {
            mem: MemFiles::new(),
            faults: Arc::new(Faults::default()),
            db: None,
            opts: strict_opts(),
        };
        lab.reopen().await;
        lab
    }

    async fn with_opts(tweak: impl FnOnce(Options) -> Options) -> Lab {
        let mut lab = Lab::new().await;
        lab.opts = tweak(lab.opts.clone());
        lab.reopen().await;
        lab
    }

    fn db(&self) -> &Db {
        self.db.as_ref().unwrap()
    }

    fn set_opts(&mut self, tweak: impl FnOnce(Options) -> Options) {
        self.opts = tweak(self.opts.clone());
    }

    async fn shut(&mut self) {
        self.db = None;
        while self.mem.lock().is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn try_reopen(&mut self) -> Result<()> {
        self.shut().await;
        let db = loop {
            let io = SpecialIo {
                base: self.mem.clone(),
                faults: self.faults.clone(),
            };
            match Db::open_with(io, self.opts.clone()).await {
                Err(e) if e.kind() == ErrorKind::Locked => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                res => break res?,
            }
        };
        self.db = Some(db);
        Ok(())
    }

    async fn reopen(&mut self) {
        self.try_reopen().await.expect("reopen failed");
    }

    async fn load(&self, count: u64) {
        for n in 0..count {
            let mut wb = WriteBatch::default();
            wb.put(numeric_key(n), payload(n));
            let opts = WriteOptions::default().sync(n + 1 == count);
            self.db().write_with(wb, opts).await.unwrap();
        }
    }

    async fn settle_memtable(&self) {
        self.db().flush().await.unwrap();
        self.db().wait_idle().await.unwrap();
    }

    async fn settle_everything(&self) {
        self.settle_memtable().await;
        self.db().compact_all().await.unwrap();
    }

    async fn audit(&self) -> Audit {
        let mut report = Audit::default();
        let mut next_id = 0u64;
        let cur = self.db().cursor().await.unwrap();
        let mut at = cur.seek_to_first().await.unwrap_or(None);
        while let Some((k, v)) = at {
            at = cur.advance().await.unwrap_or(None);
            if k.is_empty() || k == b"~"[..] {
                continue;
            }
            let id = std::str::from_utf8(&k)
                .ok()
                .and_then(|s| s.parse::<u64>().ok());
            match id {
                Some(id) if id >= next_id => {
                    report.gaps += id - next_id;
                    next_id = id + 1;
                    if v == payload(id) {
                        report.intact += 1;
                    } else {
                        report.wrong_value += 1;
                    }
                }
                _ => report.junk_keys += 1,
            }
        }
        report
    }

    async fn expect_intact(&self, range: RangeInclusive<u64>) {
        let report = self.audit().await;
        assert!(range.contains(&report.intact), "{range:?} vs {report:?}");
    }

    fn table_serials(&self) -> Vec<u64> {
        let mut serials: Vec<u64> = self
            .mem
            .files()
            .keys()
            .filter_map(|id| serial_of(*id, Kind::Table))
            .collect();
        serials.sort_unstable();
        serials
    }

    fn damage(&self, kind: Kind, at: i64, len: usize) {
        let (_, id) = self
            .mem
            .files()
            .keys()
            .filter_map(|id| serial_of(*id, kind).map(|n| (n, *id)))
            .max_by_key(|(n, _)| *n)
            .expect("no file of that kind to damage");
        let mut bytes = self.mem.read_file(id).unwrap();
        let size = i64::try_from(bytes.len()).unwrap();
        let from = if at >= 0 {
            at.min(size)
        } else if -at > size {
            0
        } else {
            size + at
        };
        let from = usize::try_from(from).unwrap();
        let end = (from + len).min(bytes.len());
        for b in &mut bytes[from..end] {
            *b ^= 0x80;
        }
        self.mem.write_file(id, bytes);
    }
}

#[tokio::test]
async fn damaged_wal_records_drop_only_their_batches() {
    let mut lab = Lab::new().await;
    lab.load(100).await;
    lab.expect_intact(100..=100).await;
    lab.shut().await;
    lab.damage(Kind::Log, 19, 1);
    lab.damage(Kind::Log, 32 * 1024 + 1000, 1);
    lab.reopen().await;
    lab.expect_intact(36..=36).await;
}

#[tokio::test]
async fn open_fails_when_files_cannot_be_created() {
    let mut lab = Lab::new().await;
    lab.faults.fail_create.store(true, SeqCst);
    assert!(lab.try_reopen().await.is_err());
}

#[tokio::test]
async fn write_path_reports_file_creation_failures() {
    let mut lab = Lab::new().await;
    lab.faults.fail_create.store(true, SeqCst);
    let attempts = 3 + (4 << 20) / PAYLOAD;
    let mut outcome = Ok(());
    for _ in 0..attempts {
        let mut wb = WriteBatch::default();
        wb.put(b"a", payload(100));
        outcome = lab.db().write(wb).await;
        if outcome.is_err() {
            break;
        }
    }
    if outcome.is_ok() {
        outcome = lab.db().wait_idle().await;
    }
    assert!(outcome.is_err());
    assert!(lab.faults.create_failures.load(SeqCst) >= 1);
    lab.faults.fail_create.store(false, SeqCst);
    lab.reopen().await;
}

#[tokio::test]
async fn lenient_open_skips_a_damaged_wal_tail() {
    let mut lab = Lab::new().await;
    lab.load(100).await;
    lab.shut().await;
    lab.damage(Kind::Log, -1, 1);
    lab.reopen().await;
    lab.expect_intact(99..=99).await;
}

#[tokio::test]
async fn paranoid_open_rejects_a_damaged_wal_tail() {
    let mut lab = Lab::new().await;
    lab.load(100).await;
    lab.shut().await;
    lab.damage(Kind::Log, -1, 1);

    lab.set_opts(|o| o.paranoid_checks(true));
    let err = lab.try_reopen().await.expect_err("paranoid open must fail");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");

    lab.set_opts(|o| o.paranoid_checks(false));
    lab.reopen().await;
    lab.expect_intact(99..=99).await;
}

#[tokio::test]
async fn sequence_numbers_resume_after_reopen() {
    let mut lab = Lab::new().await;
    for v in ["v1", "v2", "v3", "v4", "v5"] {
        lab.db().put(b"foo", v).await.unwrap();
    }
    for (latest, next) in [("v5", Some("v6")), ("v6", None)] {
        lab.reopen().await;
        let got = lab.db().get(b"foo").await.unwrap();
        assert_eq!(got.as_deref(), Some(latest.as_bytes()));
        if let Some(next) = next {
            lab.db().put(b"foo", next).await.unwrap();
            let got = lab.db().get(b"foo").await.unwrap();
            assert_eq!(got.as_deref(), Some(next.as_bytes()));
        }
    }
}

#[tokio::test]
async fn trashed_manifest_prefix_prevents_open() {
    let mut lab = Lab::new().await;
    lab.db().put(b"foo", b"hello").await.unwrap();
    lab.settle_everything().await;

    lab.shut().await;
    lab.damage(Kind::Manifest, 0, 1000);
    assert!(lab.try_reopen().await.is_err());
}

#[tokio::test]
async fn damaged_last_manifest_record_is_a_checksum_error() {
    let mut lab = Lab::new().await;
    lab.db().put(b"foo", b"hello").await.unwrap();
    lab.settle_memtable().await;
    lab.shut().await;

    lab.damage(Kind::Manifest, -1, 1);
    let err = lab.try_reopen().await.expect_err("open must fail");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
    assert!(err.message().contains("checksum mismatch"), "{err}");
}

#[tokio::test]
async fn unchecked_reads_lose_a_few_entries_to_a_flipped_table_byte() {
    let mut lab = Lab::with_opts(|o| o.verify_checksums(false)).await;
    lab.load(100).await;
    lab.settle_everything().await;

    lab.shut().await;
    lab.damage(Kind::Table, 100, 1);
    lab.reopen().await;
    lab.expect_intact(90..=99).await;
}

#[tokio::test]
async fn scans_stop_with_corruption_error_in_both_directions() {
    let mut lab = Lab::new().await;
    lab.load(100).await;
    lab.settle_everything().await;
    let cur = lab.db().cursor().await.unwrap();
    assert_eq!(walk(&cur, Dir::Forward).await.0, 100);
    drop(cur);

    lab.shut().await;
    lab.damage(Kind::Table, MID_BLOCK, 1);
    lab.reopen().await;
    for dir in BOTH {
        let cur = lab.db().cursor().await.unwrap();
        let (seen, err) = walk(&cur, dir).await;
        assert!(
            (1..100).contains(&seen),
            "{seen} entries before the bad block"
        );
        let err = err.expect("corruption must surface");
        assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
        assert!(
            !matches!(dir.step(&cur).await, Ok(Some(_))),
            "entry after error"
        );
    }
}

#[tokio::test]
async fn scans_never_surface_shadowed_values() {
    let mut lab = Lab::new().await;
    for generation in *b"on" {
        for n in 0..100 {
            lab.db()
                .put(numeric_key(n), [generation; 500])
                .await
                .unwrap();
        }
        lab.db().flush().await.unwrap();
        if generation == b'o' {
            lab.db().compact_all().await.unwrap();
        }
    }
    lab.db().wait_idle().await.unwrap();
    lab.shut().await;
    lab.damage(Kind::Table, 20000, 1);
    lab.reopen().await;

    for dir in BOTH {
        let cur = lab.db().cursor().await.unwrap();
        let mut res = dir.start(&cur).await;
        let err = loop {
            match res {
                Ok(Some((k, v))) => assert_eq!(v[0], b'n', "stale {k:?} going {}", dir as u8),
                Ok(None) => panic!("corruption must surface"),
                Err(e) => break e,
            }
            res = dir.step(&cur).await;
        };
        assert_eq!(err.kind(), ErrorKind::Corruption);
    }
}

#[tokio::test]
async fn backward_seek_over_a_bad_block_errors_instead_of_truncating_keys() {
    let mut lab = Lab::with_opts(|o| o.block_size(4096)).await;
    for generation in 0..20u8 {
        lab.db()
            .put(b"k", [b'a' + generation; PAYLOAD])
            .await
            .unwrap();
    }
    lab.settle_memtable().await;
    lab.shut().await;
    lab.damage(Kind::Table, 100, 1);
    lab.reopen().await;

    let cur = lab.db().cursor().await.unwrap();
    let err = cur
        .seek_to_last()
        .await
        .expect_err("corruption must surface");
    assert_eq!(err.kind(), ErrorKind::Corruption);
}

#[tokio::test]
async fn advance_surfaces_a_mid_scan_read_error() {
    let mut lab = Lab::new().await;
    lab.load(100).await;
    lab.settle_memtable().await;
    lab.shut().await;
    lab.damage(Kind::Table, MID_BLOCK, 1);
    lab.reopen().await;

    let cur = lab.db().cursor().await.unwrap();
    let (seen, err) = walk(&cur, Dir::Forward).await;
    assert!((1..100).contains(&seen), "{seen} entries before the error");
    let err = err.expect("read error must surface");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
}

#[tokio::test]
async fn damaged_table_index_region_loses_a_block_range() {
    let mut lab = Lab::new().await;
    lab.load(10_000).await;
    lab.settle_memtable().await;

    lab.shut().await;
    lab.damage(Kind::Table, -2000, 500);
    lab.reopen().await;
    lab.expect_intact(5000..=9999).await;
}

#[tokio::test]
async fn compaction_tolerates_unchecked_corrupt_input() {
    let mut lab = Lab::with_opts(|o| o.verify_checksums(false)).await;
    lab.load(10).await;
    lab.settle_memtable().await;
    let level2 = lab
        .db()
        .property(Property::NumFilesAtLevel(2))
        .await
        .unwrap();
    assert_eq!(level2.as_deref(), Some("1"));

    lab.shut().await;
    lab.damage(Kind::Table, 100, 1);
    lab.reopen().await;
    lab.expect_intact(5..=9).await;

    lab.load(10_000).await;
    lab.db().wait_idle().await.unwrap();
    lab.expect_intact(10_000..=10_000).await;
}

async fn compact_a_damaged_table(change: impl FnOnce(Options) -> Options) -> (Lab, Result<()>) {
    let mut lab = Lab::new().await;
    lab.set_opts(|o| change(o.verify_checksums(false).no_compression()));
    lab.reopen().await;
    for _ in 0..2 {
        lab.load(10).await;
        lab.settle_memtable().await;
        lab.shut().await;
        lab.damage(Kind::Table, 100, 1);
        lab.reopen().await;
    }
    let result = lab.db().compact_all().await;
    (lab, result)
}

#[tokio::test]
async fn compactions_verify_checksums_by_default() {
    let (lab, result) = compact_a_damaged_table(|o| o).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Corruption);
    assert!(lab.db().put(numeric_key(5), payload(5)).await.is_err());
}

#[tokio::test]
async fn compactions_that_do_not_verify_keep_the_database_writable() {
    let (lab, result) = compact_a_damaged_table(|o| o.verify_compactions(false)).await;
    result.unwrap();
    lab.db().put(numeric_key(5), payload(5)).await.unwrap();
}

async fn paranoid_compaction_poisons_db(verify: bool) {
    let mut lab = Lab::new().await;
    lab.set_opts(|o| {
        o.paranoid_checks(true)
            .verify_checksums(verify)
            .write_buffer_size(512 << 10)
    });
    lab.reopen().await;

    for _ in 0..2 {
        lab.load(10).await;
        lab.settle_memtable().await;
        lab.shut().await;
        lab.damage(Kind::Table, 100, 1);
        lab.reopen().await;
    }
    let err = lab
        .db()
        .compact_all()
        .await
        .expect_err("corrupt compaction input must fail");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
    assert!(lab.db().put(numeric_key(5), payload(5)).await.is_err());
}

#[tokio::test]
async fn paranoid_db_rejects_writes_after_failed_compaction() {
    for verify in [false, true] {
        paranoid_compaction_poisons_db(verify).await;
    }
}

#[tokio::test]
async fn failed_compaction_leaves_input_tables_in_place() {
    let mut lab = Lab::new().await;
    for _ in 0..2 {
        lab.load(100).await;
        lab.settle_memtable().await;
    }
    lab.shut().await;
    lab.damage(Kind::Table, MID_BLOCK, 1);
    lab.reopen().await;
    let tables = lab.table_serials();
    assert_eq!(tables.len(), 2);

    let err = lab
        .db()
        .compact_all()
        .await
        .expect_err("corrupt compaction input must fail");
    assert_eq!(err.kind(), ErrorKind::Corruption, "{err}");
    assert_eq!(lab.table_serials(), tables);
    assert_eq!(lab.db().put(b"k", b"v").await.unwrap_err(), err);

    lab.reopen().await;
    let mut readable = 0;
    for n in 0..100 {
        readable += usize::from(matches!(lab.db().get(numeric_key(n)).await, Ok(Some(_))));
    }
    assert!(readable >= 95, "only {readable} keys readable");
}

#[tokio::test]
async fn keys_outside_the_damaged_block_stay_usable() {
    let mut lab = Lab::new().await;
    lab.load(10).await;
    lab.settle_memtable().await;
    lab.shut().await;
    lab.damage(Kind::Table, 100, 1);
    lab.reopen().await;

    let fresh = (numeric_key(1000), payload(1000));
    lab.db().put(&fresh.0, &fresh.1).await.unwrap();
    assert_eq!(lab.db().get(&fresh.0).await.unwrap(), Some(fresh.1.clone()));
    lab.settle_memtable().await;
    assert_eq!(lab.db().get(&fresh.0).await.unwrap(), Some(fresh.1));
}
