//! Port of upstream C++ LevelDB `db/db_test.cc` (public-API cases).
//!
//! The C++ fixture runs every case under a matrix of option configs via
//! `ChangeOptions()` (default / reuse / filter / uncompressed). We do not cycle
//! configs; each test picks the options relevant to what it exercises and runs
//! against a shared in-memory Env (reopen keeps the files). The harness Env is
//! `support::SpecialEnv`, the port of the C++ `SpecialEnv`, with no faults set
//! unless a test sets them.
//!
//! Mapping of C++ test internals to our public API:
//!   * `dbfull()->TEST_CompactMemTable()` -> `flush()` + `maybe_compact()`.
//!   * `Compact(a, b)` / `CompactRange(nullptr, nullptr)` -> `compact_range`.
//!   * `NumTableFilesAtLevel` -> `get_property("leveldb.num-files-at-level<N>")`;
//!     `TotalTableFiles` sums it over the levels.
//!   * `DelayMilliseconds` waiting for background compactions ->
//!     `maybe_compact()`, which in `Background` mode waits for quiescence.
//!   * `NewIterator` snapshots at creation, matching C++.
//!   * `ManifestWriteError` compacts with `compact_range` instead of
//!     `TEST_CompactRange(2)`; see the test.
//!   * `LogCloseError` injects a failing `Close()`, which our `Env` lacks; the
//!     port fails the creation of the next log instead.
//!
//! Cases ported in `src/db/db_impl/compaction_tests.rs`, most because they need
//! a single-level `TEST_CompactRange`, `AllEntriesFor` or
//! `TEST_MaxNextLevelOverlappingBytes`: `GetEncountersEmptyLevel`, `SparseMerge`
//! (scaled down), `ApproximateSizes`, `HiddenValuesAreRemoved`, DeletionMarkers1/2,
//! `OverlapInLevel0`, `NoSpace`, `ManualCompaction`, `FilesDeletedAfterCompaction`.
//!
//! Cases ported elsewhere: `GetMemUsage` in `tests/properties.rs`, `MultiThreaded`
//! in `tests/concurrency.rs`, Randomized in `tests/db_model.rs` plus the
//! iterator model in `tests/iterators.rs`.
//!
//! Not ported: `Fflush_Issue474` guards against `fflush(nullptr)` racing a closed
//! C stdio `FILE*`; there is no process-wide stdio flush to race here.

mod support;

use std::io::Write;
use std::num::NonZeroU8;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering as AtomicOrdering;

#[cfg(feature = "fs")]
use rusty_leveldb::PosixDiskEnv;
use rusty_leveldb::compressor::SnappyCompressor;
use rusty_leveldb::env::Env;
use rusty_leveldb::{
    BloomPolicy, Cmp, CompactionMode, CompressorId, CompressorList, DB, DBIterator, FilterPolicy,
    MemEnv, Options, StatusCode, WriteBatch,
};
use std::cmp::Ordering;
use support::SpecialEnv;

// --- deterministic random bytes (incompressible), like test::RandomString ---
struct Rnd(u64);
impl Rnd {
    fn new(seed: u64) -> Rnd {
        Rnd(seed
            .wrapping_mul(2_862_933_555_777_941_757)
            .wrapping_add(3_037_000_493))
    }
    fn byte(&mut self) -> u8 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        u8::try_from((self.0 >> 33) & 0xff).unwrap()
    }
    fn string(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.byte()).collect()
    }
}

fn dkey(i: usize) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

// --- iterator helpers -------------------------------------------------------

fn iter_status(iter: &DBIterator) -> String {
    match iter.current() {
        Some((k, v)) => format!(
            "{}->{}",
            String::from_utf8_lossy(&k),
            String::from_utf8_lossy(&v)
        ),
        None => "(invalid)".to_string(),
    }
}

// --- harness ----------------------------------------------------------------

/// C++ `config::kNumLevels`.
const LEVELS: usize = 7;
/// C++ `config::kL0_StopWritesTrigger`.
const L0_STOP_WRITES_TRIGGER: usize = 12;

struct Harness {
    env: Arc<SpecialEnv>,
    db: Option<DB>,
    opts: Options,
    name: String,
}

fn default_opts(env: Arc<dyn Env + Send + Sync>) -> Options {
    Options {
        env,
        create_if_missing: true,
        reuse_logs: false,
        reuse_manifest: false,
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    }
}

impl Harness {
    fn new(name: &str) -> Harness {
        Harness::with_opts(name, |o| o)
    }

    fn with_opts<F: FnOnce(Options) -> Options>(name: &str, f: F) -> Harness {
        let env = Arc::new(SpecialEnv::new(Arc::new(MemEnv::new())));
        let opts = f(default_opts(env.clone()));
        let db = DB::open(name, opts.clone()).unwrap();
        Harness {
            env,
            db: Some(db),
            opts,
            name: name.to_string(),
        }
    }

    fn db(&self) -> &DB {
        self.db.as_ref().unwrap()
    }

    fn put(&self, k: &[u8], v: &[u8]) {
        self.db().put(k, v).unwrap();
    }

    fn delete(&self, k: &[u8]) {
        self.db().delete(k).unwrap();
    }

    /// Get returning the sentinel "`NOT_FOUND`" when absent, like the C++ `Get()`.
    fn get(&self, k: &[u8]) -> String {
        match self.db().get(k) {
            Some(v) => String::from_utf8_lossy(&v).to_string(),
            None => "NOT_FOUND".to_string(),
        }
    }

    fn close(&mut self) {
        self.db = None;
    }

    fn try_reopen(&mut self) -> rusty_leveldb::Result<()> {
        self.db = None;
        self.db = Some(DB::open(&self.name, self.opts.clone())?);
        Ok(())
    }

    fn reopen(&mut self) {
        self.try_reopen().unwrap();
    }

    fn reopen_with(&mut self, f: impl FnOnce(&mut Options)) {
        f(&mut self.opts);
        self.reopen();
    }

    fn compact_mem(&self) {
        self.db().flush().unwrap();
        self.db().maybe_compact().unwrap();
    }

    fn compact(&self, start: &[u8], limit: &[u8]) {
        self.db().compact_range(Some(start), Some(limit)).unwrap();
    }

    /// C++ `CompactRange(nullptr, nullptr)`.
    fn compact_all(&self) {
        self.db().compact_range(None, None).unwrap();
    }

    fn num_files_at_level(&self, level: usize) -> usize {
        self.db()
            .get_property(&format!("leveldb.num-files-at-level{level}"))
            .unwrap()
            .parse()
            .unwrap()
    }

    fn files(&self) -> Vec<String> {
        self.env
            .base
            .children(Path::new(&self.name))
            .unwrap()
            .into_iter()
            .map(|c| c.to_string_lossy().into_owned())
            .collect()
    }

    fn total_table_files(&self) -> usize {
        (0..LEVELS).map(|l| self.num_files_at_level(l)).sum()
    }

    fn size(&self, start: &[u8], limit: &[u8]) -> u64 {
        self.db().get_approximate_sizes(&[(start, limit)])[0]
    }

    /// C++ `Contents()`: "(k->v)" for every entry, checking that a reverse scan agrees.
    fn contents(&self) -> String {
        let mut forward = vec![];
        let mut iter = self.db().new_iter().unwrap();
        iter.seek_to_first();
        while iter.valid() {
            forward.push(iter_status(&iter));
            iter.next();
        }
        let mut backward = vec![];
        iter.seek_to_last();
        while iter.valid() {
            backward.push(iter_status(&iter));
            iter.prev();
        }
        backward.reverse();
        assert_eq!(forward, backward);
        forward
            .iter()
            .flat_map(|e| ["(", e.as_str(), ")"])
            .collect()
    }
}

fn between(x: u64, lo: u64, hi: u64) -> bool {
    lo <= x && x <= hi
}

// --- basic get/put ----------------------------------------------------------

#[test]
fn empty() {
    let h = Harness::new("dbt_empty");
    assert_eq!(h.get(b"foo"), "NOT_FOUND");
}

#[test]
fn empty_key() {
    let h = Harness::new("dbt_empty_key");
    h.put(b"", b"v1");
    assert_eq!(h.get(b""), "v1");
    h.put(b"", b"v2");
    assert_eq!(h.get(b""), "v2");
}

#[test]
fn empty_value() {
    let h = Harness::new("dbt_empty_value");
    h.put(b"key", b"v1");
    assert_eq!(h.get(b"key"), "v1");
    h.put(b"key", b"");
    assert_eq!(h.get(b"key"), "");
    h.put(b"key", b"v2");
    assert_eq!(h.get(b"key"), "v2");
}

#[test]
fn read_write() {
    let h = Harness::new("dbt_read_write");
    h.put(b"foo", b"v1");
    assert_eq!(h.get(b"foo"), "v1");
    h.put(b"bar", b"v2");
    h.put(b"foo", b"v3");
    assert_eq!(h.get(b"foo"), "v3");
    assert_eq!(h.get(b"bar"), "v2");
}

#[test]
fn put_delete_get() {
    let h = Harness::new("dbt_put_delete_get");
    h.put(b"foo", b"v1");
    assert_eq!(h.get(b"foo"), "v1");
    h.put(b"foo", b"v2");
    assert_eq!(h.get(b"foo"), "v2");
    h.delete(b"foo");
    assert_eq!(h.get(b"foo"), "NOT_FOUND");
}

// Not in C++: `get_into` is this crate's buffer-reusing `get`.
#[test]
fn get_into_clears_buffer_on_miss() {
    let h = Harness::new("dbt_get_into_miss");
    h.put(b"foo", b"v1");
    let mut buf = Vec::new();
    assert!(h.db().get_into(b"foo", &mut buf).unwrap());
    assert_eq!(buf, b"v1");
    assert!(!h.db().get_into(b"missing", &mut buf).unwrap());
    assert!(buf.is_empty());
}

// Not in C++: `try_get` is `get` with read errors reported (see
// `reopen_with_different_compressor_reads_existing_tables` for the error case).
#[test]
fn try_get_found_and_missing() {
    let h = Harness::new("dbt_try_get");
    h.put(b"foo", b"v1");
    assert_eq!(h.db().try_get(b"foo"), Ok(Some(b"v1".to_vec())));
    assert_eq!(h.db().try_get(b"missing"), Ok(None));
    h.delete(b"foo");
    assert_eq!(h.db().try_get(b"foo"), Ok(None));
}

#[test]
fn get_from_immutable_layer() {
    let h = Harness::with_opts("dbt_get_imm", |o| Options {
        write_buffer_size: 100_000,
        ..o
    });
    h.put(b"foo", b"v1");
    assert_eq!(h.get(b"foo"), "v1");
    // Fill the memtable (forces it to become immutable / flush) and confirm the
    // earlier value is still visible across the layer transition.
    h.put(b"k1", &vec![b'x'; 100_000]);
    h.put(b"k2", &vec![b'y'; 100_000]);
    assert_eq!(h.get(b"foo"), "v1");
}

#[test]
fn get_from_versions() {
    let h = Harness::new("dbt_get_versions");
    h.put(b"foo", b"v1");
    h.compact_mem();
    assert_eq!(h.get(b"foo"), "v1");
}

// --- snapshots --------------------------------------------------------------

#[test]
fn get_snapshot() {
    let h = Harness::new("dbt_get_snapshot");
    for i in 0..2 {
        let key: Vec<u8> = if i == 0 {
            b"foo".to_vec()
        } else {
            vec![b'x'; 200]
        };
        h.put(&key, b"v1");
        let s1 = h.db().get_snapshot();
        h.put(&key, b"v2");
        assert_eq!(h.get(&key), "v2");
        assert_eq!(
            h.db().get_at(&s1, &key).unwrap().as_deref(),
            Some(&b"v1"[..])
        );
        h.compact_mem();
        assert_eq!(h.get(&key), "v2");
        assert_eq!(
            h.db().get_at(&s1, &key).unwrap().as_deref(),
            Some(&b"v1"[..])
        );
    }
}

#[test]
fn get_identical_snapshots() {
    let h = Harness::new("dbt_get_identical_snapshots");
    for i in 0..2 {
        let key: Vec<u8> = if i == 0 {
            b"foo".to_vec()
        } else {
            vec![b'x'; 200]
        };
        h.put(&key, b"v1");
        let s1 = h.db().get_snapshot();
        let s2 = h.db().get_snapshot();
        let s3 = h.db().get_snapshot();
        h.put(&key, b"v2");
        assert_eq!(h.get(&key), "v2");
        assert_eq!(
            h.db().get_at(&s1, &key).unwrap().as_deref(),
            Some(&b"v1"[..])
        );
        assert_eq!(
            h.db().get_at(&s2, &key).unwrap().as_deref(),
            Some(&b"v1"[..])
        );
        assert_eq!(
            h.db().get_at(&s3, &key).unwrap().as_deref(),
            Some(&b"v1"[..])
        );
        drop(s1);
        h.compact_mem();
        assert_eq!(h.get(&key), "v2");
        assert_eq!(
            h.db().get_at(&s2, &key).unwrap().as_deref(),
            Some(&b"v1"[..])
        );
        assert_eq!(
            h.db().get_at(&s3, &key).unwrap().as_deref(),
            Some(&b"v1"[..])
        );
    }
}

#[test]
fn snapshot() {
    let h = Harness::new("dbt_snapshot");
    h.put(b"foo", b"v1");
    let s1 = h.db().get_snapshot();
    h.put(b"foo", b"v2");
    let s2 = h.db().get_snapshot();
    h.put(b"foo", b"v3");
    let s3 = h.db().get_snapshot();
    h.put(b"foo", b"v4");
    assert_eq!(
        h.db().get_at(&s1, b"foo").unwrap().as_deref(),
        Some(&b"v1"[..])
    );
    assert_eq!(
        h.db().get_at(&s2, b"foo").unwrap().as_deref(),
        Some(&b"v2"[..])
    );
    assert_eq!(
        h.db().get_at(&s3, b"foo").unwrap().as_deref(),
        Some(&b"v3"[..])
    );
    assert_eq!(h.get(b"foo"), "v4");

    drop(s3);
    assert_eq!(
        h.db().get_at(&s1, b"foo").unwrap().as_deref(),
        Some(&b"v1"[..])
    );
    assert_eq!(
        h.db().get_at(&s2, b"foo").unwrap().as_deref(),
        Some(&b"v2"[..])
    );
    assert_eq!(h.get(b"foo"), "v4");

    drop(s1);
    assert_eq!(
        h.db().get_at(&s2, b"foo").unwrap().as_deref(),
        Some(&b"v2"[..])
    );
    assert_eq!(h.get(b"foo"), "v4");

    drop(s2);
    assert_eq!(h.get(b"foo"), "v4");
}

#[test]
fn iterate_over_empty_snapshot() {
    let h = Harness::new("dbt_iter_empty_snap");
    let snapshot = h.db().get_snapshot();
    h.put(b"foo", b"v1");
    h.put(b"foo", b"v2");

    let mut it1 = h.db().new_iter_at(&snapshot).unwrap();
    it1.seek_to_first();
    assert!(!it1.valid());
    drop(it1);

    h.compact_mem();

    let mut it2 = h.db().new_iter_at(&snapshot).unwrap();
    it2.seek_to_first();
    assert!(!it2.valid());
}

// A snapshot pins a sequence number in the database it came from only. Read on another database,
// its sequence number is meaningless, and that database's compactions may drop the versions it
// would see; it must be rejected rather than silently return wrong or missing data.
#[test]
fn snapshot_from_another_database_is_rejected() {
    let a = Harness::new("dbt_foreign_snap_a");
    let b = Harness::new("dbt_foreign_snap_b");
    a.put(b"k", b"old");
    a.put(b"k", b"new");
    b.put(b"x", b"1");
    let foreign = b.db().get_snapshot();

    let e = a.db().get_at(&foreign, b"k").unwrap_err();
    assert_eq!(e.code, StatusCode::InvalidArgument, "{e}");
    let e = a.db().new_iter_at(&foreign).err().unwrap();
    assert_eq!(e.code, StatusCode::InvalidArgument, "{e}");

    // The owner still accepts it.
    assert_eq!(b.db().get_at(&foreign, b"x").unwrap(), Some(b"1".to_vec()));
    assert!(b.db().new_iter_at(&foreign).is_ok());
}

// A reopened database is a different handle: a snapshot of the earlier handle is not pinned by
// the new one, so it is rejected too.
#[test]
fn snapshot_from_previous_handle_is_rejected() {
    let mut h = Harness::new("dbt_stale_snap");
    h.put(b"k", b"v");
    let stale = h.db().get_snapshot();
    h.reopen();

    let e = h.db().get_at(&stale, b"k").unwrap_err();
    assert_eq!(e.code, StatusCode::InvalidArgument, "{e}");
    let e = h.db().new_iter_at(&stale).err().unwrap();
    assert_eq!(e.code, StatusCode::InvalidArgument, "{e}");
}

// --- level / file selection -------------------------------------------------

#[test]
fn get_level0_ordering() {
    let h = Harness::new("dbt_level0_order");
    h.put(b"bar", b"b");
    h.put(b"foo", b"v1");
    h.compact_mem();
    h.put(b"foo", b"v2");
    h.compact_mem();
    assert_eq!(h.get(b"foo"), "v2");
}

#[test]
fn get_ordered_by_levels() {
    let h = Harness::new("dbt_ordered_by_levels");
    h.put(b"foo", b"v1");
    h.compact(b"a", b"z");
    assert_eq!(h.get(b"foo"), "v1");
    h.put(b"foo", b"v2");
    assert_eq!(h.get(b"foo"), "v2");
    h.compact_mem();
    assert_eq!(h.get(b"foo"), "v2");
}

#[test]
fn get_picks_correct_file() {
    let h = Harness::new("dbt_picks_correct_file");
    h.put(b"a", b"va");
    h.compact(b"a", b"b");
    h.put(b"x", b"vx");
    h.compact(b"x", b"y");
    h.put(b"f", b"vf");
    h.compact(b"f", b"g");
    assert_eq!(h.get(b"a"), "va");
    assert_eq!(h.get(b"f"), "vf");
    assert_eq!(h.get(b"x"), "vx");
}

// --- iterator matrix --------------------------------------------------------

#[test]
fn iter_empty() {
    let h = Harness::new("dbt_iter_empty");
    let mut iter = h.db().new_iter().unwrap();
    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek_to_last();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek(b"foo");
    assert_eq!(iter_status(&iter), "(invalid)");
}

#[test]
fn iter_single() {
    let h = Harness::new("dbt_iter_single");
    h.put(b"a", b"va");
    let mut iter = h.db().new_iter().unwrap();

    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.next();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek_to_last();
    assert_eq!(iter_status(&iter), "a->va");
    iter.next();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek_to_last();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek(b"");
    assert_eq!(iter_status(&iter), "a->va");
    iter.next();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek(b"a");
    assert_eq!(iter_status(&iter), "a->va");
    iter.next();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek(b"b");
    assert_eq!(iter_status(&iter), "(invalid)");
}

#[test]
fn iter_multi() {
    let h = Harness::new("dbt_iter_multi");
    h.put(b"a", b"va");
    h.put(b"b", b"vb");
    h.put(b"c", b"vc");
    let mut iter = h.db().new_iter().unwrap();

    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.next();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.next();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.next();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek_to_last();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.prev();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.prev();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek_to_last();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.next();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek(b"");
    assert_eq!(iter_status(&iter), "a->va");
    iter.seek(b"a");
    assert_eq!(iter_status(&iter), "a->va");
    iter.seek(b"ax");
    assert_eq!(iter_status(&iter), "b->vb");
    iter.seek(b"b");
    assert_eq!(iter_status(&iter), "b->vb");
    iter.seek(b"z");
    assert_eq!(iter_status(&iter), "(invalid)");

    // Switch from reverse to forward.
    iter.seek_to_last();
    iter.prev();
    iter.prev();
    iter.next();
    assert_eq!(iter_status(&iter), "b->vb");

    // Switch from forward to reverse.
    iter.seek_to_first();
    iter.next();
    iter.next();
    iter.prev();
    assert_eq!(iter_status(&iter), "b->vb");

    // Make sure iter stays at snapshot.
    h.put(b"a", b"va2");
    h.put(b"a2", b"va3");
    h.put(b"b", b"vb2");
    h.put(b"c", b"vc2");
    h.delete(b"b");
    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.next();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.next();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.next();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek_to_last();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.prev();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.prev();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");
}

/// A seek target that sorts between a data block's last key and the block's index separator
/// must land on the first key of the next block.
#[test]
fn iter_seek_between_blocks() {
    let h = Harness::with_opts("dbt_iter_seek_between_blocks", |o| Options {
        block_size: 1, // one entry per data block
        ..o
    });
    h.put(b"abc", b"v1");
    h.put(b"abz", b"v2");
    h.put(b"zzz", b"v3");
    h.compact_mem();

    // The separator after "abz" is the shorter "b".
    let mut iter = h.db().new_iter().unwrap();
    iter.seek(b"abzz");
    assert_eq!(iter_status(&iter), "zzz->v3");
}

/// Like LevelDB, an index separator replaces a block's last key only if it shortens the user key.
/// Between "b" and "f" the separator stays "b" rather than becoming "c", so "c" is located in
/// the second block.
#[test]
fn approximate_offset_past_unshortened_separator() {
    let h = Harness::with_opts("dbt_approx_offset_unshortened_sep", |o| Options {
        block_size: 1, // one entry per data block
        ..o
    });
    let mut rnd = Rnd::new(301);
    h.put(b"b", &rnd.string(1000));
    h.put(b"f", &rnd.string(1000));
    h.compact_mem();

    let size = h.size(b"", b"c");
    assert!(between(size, 1000, 1100), "{}", size);
}

/// A block size smaller than an empty block's size estimate once made the table builder write an
/// empty first data block, whose empty index key made the table unreadable from either end.
#[test]
fn iter_with_tiny_block_size() {
    let h = Harness::with_opts("dbt_iter_tiny_block_size", |o| Options {
        block_size: 1,
        ..o
    });
    h.put(b"b", b"vb");
    h.put(b"f", b"vf");
    h.compact_mem();
    h.put(b"c", b"vc");

    let mut iter = h.db().new_iter().unwrap();
    iter.seek_to_last();
    assert_eq!(iter_status(&iter), "f->vf");
    iter.prev();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.next();
    assert_eq!(iter_status(&iter), "f->vf");

    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.next();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.prev();
    assert_eq!(iter_status(&iter), "b->vb");
}

/// Block sizes around an empty block's size estimate (8 bytes) must not lose keys on flush.
#[test]
fn read_after_flush_with_tiny_block_sizes() {
    const N: usize = 10;
    for block_size in [0, 1, 7, 8, 9] {
        let h = Harness::with_opts(&format!("dbt_tiny_block_size_{block_size}"), |o| Options {
            block_size,
            ..o
        });
        for i in 0..N {
            h.put(&dkey(i), b"v");
        }
        h.compact_mem();

        for i in 0..N {
            assert_eq!(h.get(&dkey(i)), "v", "block_size {block_size} key {i}");
        }
        let mut iter = h.db().new_iter().unwrap();
        let mut scanned = 0;
        while iter.next() {
            scanned += 1;
        }
        assert_eq!(scanned, N, "block_size {block_size}");
        iter.seek_to_last();
        assert_eq!(
            iter.current().map(|(k, _)| k),
            Some(dkey(N - 1)),
            "block_size {block_size}"
        );
    }
}

#[test]
fn iter_small_and_large_mix() {
    let h = Harness::new("dbt_iter_mix");
    h.put(b"a", b"va");
    h.put(b"b", &vec![b'b'; 100_000]);
    h.put(b"c", b"vc");
    h.put(b"d", &vec![b'd'; 100_000]);
    h.put(b"e", &vec![b'e'; 100_000]);

    let big = |c: u8| {
        format!(
            "{}->{}",
            (c as char),
            String::from_utf8(vec![c; 100_000]).unwrap()
        )
    };

    let mut iter = h.db().new_iter().unwrap();
    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.next();
    assert_eq!(iter_status(&iter), big(b'b'));
    iter.next();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.next();
    assert_eq!(iter_status(&iter), big(b'd'));
    iter.next();
    assert_eq!(iter_status(&iter), big(b'e'));
    iter.next();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek_to_last();
    assert_eq!(iter_status(&iter), big(b'e'));
    iter.prev();
    assert_eq!(iter_status(&iter), big(b'd'));
    iter.prev();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.prev();
    assert_eq!(iter_status(&iter), big(b'b'));
    iter.prev();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");
}

#[test]
fn iter_multi_with_delete() {
    let h = Harness::new("dbt_iter_multi_delete");
    h.put(b"a", b"va");
    h.put(b"b", b"vb");
    h.put(b"c", b"vc");
    h.delete(b"b");
    assert_eq!(h.get(b"b"), "NOT_FOUND");

    let mut iter = h.db().new_iter().unwrap();
    iter.seek(b"c");
    assert_eq!(iter_status(&iter), "c->vc");
    iter.prev();
    assert_eq!(iter_status(&iter), "a->va");
}

/// REGRESSION (found + fixed by this port): `MergingIter`'s forward-to-reverse
/// direction switch (`update_direction`, `src/merging_iter.rs`) used to reposition
/// the non-current child iterators with `seek(key)` + `prev()`, and when a
/// child's seek landed past its end it fell back to "seek to last" via
/// `while advance() {}` -- but that loop terminates with the child INVALID
/// (past-end), so any child whose keys are all below the pivot key was dropped
/// from the reverse merge entirely. Concretely: with keys a,b,c in an SST and a
/// tombstone for b in the memtable, seek("c") then `prev()` yielded "b->vb"
/// instead of "a->va". The fix adds a real `seek_to_last()` primitive to
/// `LdbIterator` and uses it in `MergingIter::update_direction` (matching C++
/// table/merger.cc's Prev direction switch).
#[test]
fn iter_multi_with_delete_and_compaction() {
    let h = Harness::new("dbt_iter_multi_delete_compact");
    h.put(b"b", b"vb");
    h.put(b"c", b"vc");
    h.put(b"a", b"va");
    h.compact_mem();
    h.delete(b"b");
    assert_eq!(h.get(b"b"), "NOT_FOUND");

    let mut iter = h.db().new_iter().unwrap();
    iter.seek(b"c");
    assert_eq!(iter_status(&iter), "c->vc");
    iter.prev();
    assert_eq!(iter_status(&iter), "a->va");
    iter.seek(b"b");
    assert_eq!(iter_status(&iter), "c->vc");
}

#[test]
fn iterator_pins_ref() {
    let h = Harness::new("dbt_iter_pins_ref");
    h.put(b"foo", b"hello");
    // Iterator captures a snapshot of the current contents.
    let mut iter = h.db().new_iter().unwrap();

    // Write to force compactions.
    h.put(b"foo", b"newvalue1");
    for i in 0..100 {
        let mut v = dkey(i);
        v.extend_from_slice(&vec![b'v'; 100_000]);
        h.put(&dkey(i), &v);
    }
    h.put(b"foo", b"newvalue2");

    iter.seek_to_first();
    assert!(iter.valid());
    let (k, v) = iter.current().unwrap();
    assert_eq!(k, b"foo");
    assert_eq!(v, b"hello");
    iter.next();
    assert!(!iter.valid());
}

// --- recovery ---------------------------------------------------------------

#[test]
fn recover() {
    let mut h = Harness::new("dbt_recover");
    h.put(b"foo", b"v1");
    h.put(b"baz", b"v5");

    h.reopen();
    assert_eq!(h.get(b"foo"), "v1");
    assert_eq!(h.get(b"baz"), "v5");
    h.put(b"bar", b"v2");
    h.put(b"foo", b"v3");

    h.reopen();
    assert_eq!(h.get(b"foo"), "v3");
    h.put(b"foo", b"v4");
    assert_eq!(h.get(b"foo"), "v4");
    assert_eq!(h.get(b"bar"), "v2");
    assert_eq!(h.get(b"baz"), "v5");
}

#[test]
fn recovery_with_empty_log() {
    let mut h = Harness::new("dbt_recovery_empty_log");
    h.put(b"foo", b"v1");
    h.put(b"foo", b"v2");
    h.reopen();
    h.reopen();
    h.put(b"foo", b"v3");
    h.reopen();
    assert_eq!(h.get(b"foo"), "v3");
}

#[test]
fn recover_during_memtable_compaction() {
    let mut h = Harness::with_opts("dbt_recover_during_compact", |o| Options {
        write_buffer_size: 1_000_000,
        ..o
    });
    h.put(b"foo", b"v1"); // Goes to 1st log file.
    h.put(b"big1", &vec![b'x'; 10_000_000]); // Fills memtable.
    h.put(b"big2", &vec![b'y'; 1000]); // Triggers compaction.
    h.put(b"bar", b"v2"); // Goes to new log file.

    h.reopen();
    assert_eq!(h.get(b"foo"), "v1");
    assert_eq!(h.get(b"bar"), "v2");
    assert_eq!(h.db().get(b"big1").unwrap(), vec![b'x'; 10_000_000]);
    assert_eq!(h.db().get(b"big2").unwrap(), vec![b'y'; 1000]);
}

#[test]
fn minor_compactions_happen() {
    const N: usize = 500;
    let mut h = Harness::with_opts("dbt_minor_compactions", |o| Options {
        write_buffer_size: 10000,
        ..o
    });
    let starting = h.total_table_files();
    for i in 0..N {
        let mut v = dkey(i);
        v.extend_from_slice(&vec![b'v'; 1000]);
        h.put(&dkey(i), &v);
    }
    let ending = h.total_table_files();
    assert!(ending > starting, "minor compactions should create tables");

    for i in 0..N {
        let mut expect = dkey(i);
        expect.extend_from_slice(&vec![b'v'; 1000]);
        assert_eq!(h.db().get(&dkey(i)).unwrap(), expect);
    }
    h.reopen();
    for i in 0..N {
        let mut expect = dkey(i);
        expect.extend_from_slice(&vec![b'v'; 1000]);
        assert_eq!(h.db().get(&dkey(i)).unwrap(), expect);
    }
}

// --- approximate sizes ------------------------------------------------------

#[test]
fn approximate_sizes_mix_of_small_and_large() {
    let mut h = Harness::new("dbt_approx_mix");
    let mut rnd = Rnd::new(301);
    let big1 = rnd.string(100_000);
    h.put(&dkey(0), &rnd.string(10000));
    h.put(&dkey(1), &rnd.string(10000));
    h.put(&dkey(2), &big1);
    h.put(&dkey(3), &rnd.string(10000));
    h.put(&dkey(4), &big1);
    h.put(&dkey(5), &rnd.string(10000));
    h.put(&dkey(6), &rnd.string(300_000));
    h.put(&dkey(7), &rnd.string(10000));

    for _ in 0..3 {
        h.reopen();
        assert!(between(h.size(b"", &dkey(0)), 0, 0));
        assert!(between(h.size(b"", &dkey(1)), 10000, 11000));
        assert!(between(h.size(b"", &dkey(2)), 20000, 21000));
        assert!(between(h.size(b"", &dkey(3)), 120_000, 121_000));
        assert!(between(h.size(b"", &dkey(4)), 130_000, 131_000));
        assert!(between(h.size(b"", &dkey(5)), 230_000, 231_000));
        assert!(between(h.size(b"", &dkey(6)), 240_000, 241_000));
        assert!(between(h.size(b"", &dkey(7)), 540_000, 541_000));
        assert!(between(h.size(b"", &dkey(8)), 550_000, 560_000));
        assert!(between(h.size(&dkey(3), &dkey(5)), 110_000, 111_000));
        h.compact_all();
    }
}

// --- open options / destroy -------------------------------------------------

#[test]
fn db_open_options() {
    let env = Arc::new(MemEnv::new());
    let name = "dbt_open_options";

    // Does not exist, create_if_missing == false: error.
    let opts = Options {
        env: env.clone(),
        create_if_missing: false,
        reuse_logs: false,
        reuse_manifest: false,
        ..Options::default()
    };
    assert!(DB::open(name, opts).is_err());

    // create_if_missing == true: OK.
    let opts = Options {
        env: env.clone(),
        create_if_missing: true,
        reuse_logs: false,
        reuse_manifest: false,
        ..Options::default()
    };
    let db = DB::open(name, opts).unwrap();
    drop(db);

    // Exists, error_if_exists == true: error.
    let opts = Options {
        env: env.clone(),
        create_if_missing: false,
        error_if_exists: true,
        reuse_logs: false,
        reuse_manifest: false,
        ..Options::default()
    };
    assert!(DB::open(name, opts).is_err());

    // Exists, error_if_exists == false: OK.
    let opts = Options {
        env: env.clone(),
        create_if_missing: true,
        error_if_exists: false,
        reuse_logs: false,
        reuse_manifest: false,
        ..Options::default()
    };
    let db = DB::open(name, opts).unwrap();
    drop(db);
}

// Not in C++: there the compressor is a fixed enum; here a block is decoded by the compressor
// registered under its stored id, whatever `Options::compressor` writes new blocks with.
#[test]
fn reopen_with_different_compressor_reads_existing_tables() {
    let env = Arc::new(MemEnv::new());
    let name = "dbt_reopen_compressor";
    let opts_with = |compressor: Option<NonZeroU8>, list: CompressorList| Options {
        env: env.clone(),
        compressor,
        compressor_list: Arc::new(list),
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    };
    let value = vec![b'x'; 1000];

    let db = DB::open(
        name,
        opts_with(Some(SnappyCompressor::ID), CompressorList::default()),
    )
    .unwrap();
    db.put(b"key", &value).unwrap();
    db.flush().unwrap();
    drop(db);

    // Without snappy registered the table cannot be read, so the block really is compressed.
    let db = DB::open(name, opts_with(None, CompressorList::new())).unwrap();
    let mut buf = b"stale".to_vec();
    assert!(db.get_into(b"key", &mut buf).is_err());
    assert!(buf.is_empty());
    assert!(db.try_get(b"key").is_err());
    assert_eq!(db.get(b"key"), None);
    drop(db);

    let db = DB::open(name, opts_with(None, CompressorList::default())).unwrap();
    assert_eq!(db.get(b"key"), Some(value));
}

/// Replaces the CURRENT file of database `name` with `contents`.
fn overwrite_current(env: &MemEnv, name: &str, contents: &[u8]) {
    let mut f = env
        .open_writable_file(&Path::new(name).join("CURRENT"))
        .unwrap();
    f.write_all(contents).unwrap();
    f.flush().unwrap();
}

#[test]
fn db_open_reports_corrupt_current() {
    let env = Arc::new(MemEnv::new());
    let name = "dbt_open_corrupt_current";
    drop(DB::open(name, default_opts(env.clone())).unwrap());
    overwrite_current(&env, name, b"MANIFEST-000001");

    // A CURRENT without a trailing newline is corruption, not a missing database, and must not
    // be "repaired" by create_if_missing.
    let e = DB::open(name, default_opts(env.clone())).err().unwrap();
    assert_eq!(e.code, StatusCode::Corruption, "{e:?}");

    // error_if_exists only asks whether CURRENT exists, not whether it is readable.
    let opts = Options {
        error_if_exists: true,
        ..default_opts(env.clone())
    };
    let e = DB::open(name, opts).err().unwrap();
    assert_eq!(e.code, StatusCode::AlreadyExists, "{e:?}");
}

#[test]
fn db_open_missing_without_create_is_invalid_argument() {
    let env = Arc::new(MemEnv::new());
    let opts = Options {
        create_if_missing: false,
        ..default_opts(env)
    };
    let e = DB::open("dbt_open_missing", opts).err().unwrap();
    assert_eq!(e.code, StatusCode::InvalidArgument, "{e:?}");
}

#[test]
fn destroy_open_db() {
    let env = Arc::new(MemEnv::new());
    let name = "dbt_destroy_open";
    let opts = Options {
        env: env.clone(),
        create_if_missing: true,
        reuse_logs: false,
        reuse_manifest: false,
        ..Options::default()
    };
    let db = DB::open(name, opts.clone()).unwrap();

    // Must fail to destroy an open (locked) DB.
    assert!(rusty_leveldb::destroy_db(name, opts.clone()).is_err());

    drop(db);
    // Should succeed destroying a closed DB.
    rusty_leveldb::destroy_db(name, opts).unwrap();
    assert!(!env.exists(Path::new(name)).unwrap_or(false));
}

#[cfg(feature = "fs")]
#[test]
fn destroy_empty_dir() {
    let dir = std::env::temp_dir().join(format!(
        "rusty-leveldb-destroy-empty-dir-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let opts = Options {
        env: Arc::new(PosixDiskEnv::new()),
        ..Options::default()
    };
    rusty_leveldb::destroy_db(&dir, opts.clone()).unwrap();
    assert!(!dir.exists());
    // Destroying a database that does not exist succeeds as well.
    rusty_leveldb::destroy_db(&dir, opts).unwrap();
}

// --- locking / obsolete files -------------------------------------------------

#[test]
fn locking() {
    let env = Arc::new(MemEnv::new());
    let name = "dbt_locking";
    let db = DB::open(name, default_opts(env.clone())).unwrap();
    // A second open fails; repeating it checks the failed open did not release the first
    // handle's lock.
    for _ in 0..2 {
        let e = DB::open(name, default_opts(env.clone())).err().unwrap();
        assert_eq!(e.code, StatusCode::LockError, "{e:?}");
    }
    drop(db);
    DB::open(name, default_opts(env)).unwrap();
}

// Not in C++: dropping a closed handle must not release the lock a later handle holds.
#[test]
fn dropping_closed_handle_keeps_new_lock() {
    let env = Arc::new(MemEnv::new());
    let name = "dbt_closed_handle_lock";
    let db = DB::open(name, default_opts(env.clone())).unwrap();
    db.close().unwrap();
    let db2 = DB::open(name, default_opts(env.clone())).unwrap();
    drop(db);
    let e = DB::open(name, default_opts(env.clone())).err().unwrap();
    assert_eq!(e.code, StatusCode::LockError, "{e:?}");
    drop(db2);
    DB::open(name, default_opts(env)).unwrap();
}

#[test]
fn failed_open_releases_lock() {
    let env = Arc::new(MemEnv::new());
    let name = "dbt_failed_open_lock";
    drop(DB::open(name, default_opts(env.clone())).unwrap());
    let opts = Options {
        error_if_exists: true,
        ..default_opts(env.clone())
    };
    assert!(DB::open(name, opts).is_err());
    DB::open(name, default_opts(env)).unwrap();
}

fn create_file(env: &MemEnv, name: &str, file: &str) {
    let mut f = env.open_writable_file(&Path::new(name).join(file)).unwrap();
    f.write_all(b"junk").unwrap();
    f.flush().unwrap();
}

#[test]
fn open_deletes_obsolete_files_only() {
    let env = Arc::new(MemEnv::new());
    let name = "dbt_obsolete_files";
    {
        let db = DB::open(name, default_opts(env.clone())).unwrap();
        db.put(b"a", b"b").unwrap();
    }
    // default_opts sets reuse_manifest = false, so the live MANIFEST is newer than 000001.
    let obsolete = ["000098.ldb", "000099.dbtmp", "MANIFEST-000001"];
    // Not DB files: a file number must be an unsigned run of digits.
    let foreign = ["notes.txt", "+5.ldb", "+7.log"];
    for f in obsolete.iter().chain(&foreign) {
        create_file(&env, name, f);
    }

    let db = DB::open(name, default_opts(env.clone())).unwrap();
    let children: Vec<String> = env
        .children(Path::new(name))
        .unwrap()
        .iter()
        .map(|c| c.to_string_lossy().into_owned())
        .collect();
    for f in obsolete {
        assert!(!children.iter().any(|c| c == f), "{f} kept: {children:?}");
    }
    for f in foreign.iter().chain(&["LOCK", "LOG"]) {
        assert!(children.iter().any(|c| c == f), "{f} deleted: {children:?}");
    }
    assert_eq!(db.get(b"a").unwrap(), b"b");
}

#[test]
fn missing_sst_file() {
    for paranoid_checks in [true, false] {
        let env = Arc::new(MemEnv::new());
        let name = "dbt_missing_sst";
        let opts = Options {
            paranoid_checks,
            ..default_opts(env.clone())
        };
        {
            let db = DB::open(name, opts.clone()).unwrap();
            db.put(b"foo", b"bar").unwrap();
            db.flush().unwrap();
            db.maybe_compact().unwrap();
        }
        let tables: Vec<PathBuf> = env
            .children(Path::new(name))
            .unwrap()
            .into_iter()
            .filter(|c| c.extension().is_some_and(|e| e == "ldb"))
            .collect();
        assert!(!tables.is_empty());
        for t in tables {
            env.delete(&Path::new(name).join(t)).unwrap();
        }

        let e = DB::open(name, opts).expect_err("open must fail");
        assert!(e.to_string().contains("issing"), "{e:?}");
    }
}

#[test]
fn still_read_sst() {
    let mut h = Harness::new("dbt_still_read_sst");
    h.put(b"foo", b"bar");
    assert_eq!(h.get(b"foo"), "bar");
    h.compact_mem();
    assert_eq!(h.get(b"foo"), "bar");
    h.close();

    let dir = Path::new(&h.name).to_path_buf();
    let mut renamed = 0;
    for f in h.files() {
        if let Some(stem) = f.strip_suffix(".ldb") {
            h.env
                .base
                .rename(&dir.join(&f), &dir.join(format!("{stem}.sst")))
                .unwrap();
            renamed += 1;
        }
    }
    assert!(renamed > 0);

    h.reopen_with(|o| o.paranoid_checks = true);
    assert_eq!(h.get(b"foo"), "bar");
}

// --- compactions --------------------------------------------------------------

#[test]
fn recover_with_large_log() {
    let mut h = Harness::new("dbt_recover_large_log");
    h.put(b"big1", &vec![b'1'; 200_000]);
    h.put(b"big2", &vec![b'2'; 200_000]);
    h.put(b"small3", &[b'3'; 10]);
    h.put(b"small4", &[b'4'; 10]);
    assert_eq!(h.num_files_at_level(0), 0);

    // Reopening with a small write buffer must flush tables in the middle of the large log.
    h.reopen_with(|o| o.write_buffer_size = 100_000);
    assert_eq!(h.num_files_at_level(0), 3);
    assert_eq!(h.get(b"big1"), "1".repeat(200_000));
    assert_eq!(h.get(b"big2"), "2".repeat(200_000));
    assert_eq!(h.get(b"small3"), "3".repeat(10));
    assert_eq!(h.get(b"small4"), "4".repeat(10));
    assert!(h.num_files_at_level(0) > 1);
}

#[test]
fn compactions_generate_multiple_files() {
    let mut h = Harness::with_opts("dbt_multiple_files", |o| Options {
        write_buffer_size: 100_000_000,
        ..o
    });
    let mut rnd = Rnd::new(301);

    // Write 8MB (80 values, each 100K).
    assert_eq!(h.num_files_at_level(0), 0);
    let values: Vec<Vec<u8>> = (0..80)
        .map(|i| {
            let v = rnd.string(100_000);
            h.put(&dkey(i), &v);
            v
        })
        .collect();

    // Reopening moves updates to level-0. With nothing in deeper levels, compacting the whole
    // range compacts just level 0, like C++ `TEST_CompactRange(0, nullptr, nullptr)`.
    h.reopen();
    h.compact_all();

    assert_eq!(h.num_files_at_level(0), 0);
    assert!(h.num_files_at_level(1) > 1);
    for (i, v) in values.iter().enumerate() {
        assert_eq!(&h.db().get(&dkey(i)).unwrap(), v, "key {i}");
    }
}

#[test]
fn repeated_writes_to_same_key() {
    for mode in [CompactionMode::Inline, CompactionMode::Background] {
        let h = Harness::with_opts("dbt_repeated_writes", |o| Options {
            write_buffer_size: 100_000,
            compaction_mode: mode,
            ..o
        });
        // At most one file per level, except level 0 which may have up to
        // kL0_StopWritesTrigger files.
        let max_files = LEVELS + L0_STOP_WRITES_TRIGGER;
        let value = Rnd::new(301).string(2 * 100_000);
        for i in 0..5 * max_files {
            h.put(b"key", &value);
            let files = h.total_table_files();
            assert!(
                files <= max_files,
                "{mode:?}: {files} files after {} writes",
                i + 1
            );
        }
    }
}

#[test]
fn l0_compaction_bug_issue44_a() {
    let mut h = Harness::with_opts("dbt_issue44_a", |o| Options {
        compaction_mode: CompactionMode::Background,
        ..o
    });
    h.put(b"b", b"v");
    h.reopen();
    h.delete(b"b");
    h.delete(b"a");
    h.reopen();
    h.delete(b"a");
    h.reopen();
    h.put(b"a", b"v");
    h.reopen();
    h.reopen();
    assert_eq!(h.contents(), "(a->v)");
    h.db().maybe_compact().unwrap();
    assert_eq!(h.contents(), "(a->v)");
}

#[test]
fn l0_compaction_bug_issue44_b() {
    let mut h = Harness::with_opts("dbt_issue44_b", |o| Options {
        compaction_mode: CompactionMode::Background,
        ..o
    });
    h.put(b"", b"");
    h.reopen();
    h.delete(b"e");
    h.put(b"", b"");
    h.reopen();
    h.put(b"c", b"cv");
    h.reopen();
    h.put(b"", b"");
    h.reopen();
    h.put(b"", b"");
    h.db().maybe_compact().unwrap();
    h.reopen();
    h.put(b"d", b"dv");
    h.reopen();
    h.put(b"", b"");
    h.reopen();
    h.delete(b"d");
    h.delete(b"b");
    h.reopen();
    assert_eq!(h.contents(), "(->)(c->cv)");
    h.db().maybe_compact().unwrap();
    assert_eq!(h.contents(), "(->)(c->cv)");
}

// --- fault injection ------------------------------------------------------------

#[test]
fn manifest_write_error() {
    // Iteration 0 fails the MANIFEST sync, iteration 1 the MANIFEST write.
    for iter in 0..2 {
        let mut h = Harness::new("dbt_manifest_write_error");
        let faults = h.env.faults.clone();
        h.put(b"foo", b"bar");
        assert_eq!(h.get(b"foo"), "bar");
        h.db().flush().unwrap();
        // foo=>bar is now in the deepest level a memtable flush may reach.
        assert_eq!(h.num_files_at_level(2), 1);
        // C++ merges the lone L2 file down with TEST_CompactRange(2), which has no public
        // counterpart: compact_range leaves the deepest overlapping level in place. A second
        // copy, flushed to L1, gives compact_range a merging compaction into L2 instead.
        h.put(b"foo", b"bar");
        h.compact_mem();
        assert_eq!(h.get(b"foo"), "bar");

        let fault = if iter == 0 {
            &faults.manifest_sync_error
        } else {
            &faults.manifest_write_error
        };
        // Recording the compaction in the MANIFEST fails; the data must survive it.
        fault.store(true, AtomicOrdering::SeqCst);
        assert!(
            h.db()
                .compact_range(Some(&b"a"[..]), Some(&b"z"[..]))
                .is_err(),
            "iter {iter}"
        );
        assert_eq!(h.get(b"foo"), "bar");
        h.close();

        fault.store(false, AtomicOrdering::SeqCst);
        h.reopen();
        assert_eq!(h.get(b"foo"), "bar", "iter {iter}");
    }
}

#[test]
fn non_writable_file_system() {
    for mode in [CompactionMode::Inline, CompactionMode::Background] {
        let h = Harness::with_opts("dbt_non_writable", |o| Options {
            write_buffer_size: 1000,
            compaction_mode: mode,
            ..o
        });
        h.put(b"foo", b"v1");
        // Force errors for new files.
        h.env
            .faults
            .non_writable
            .store(true, AtomicOrdering::SeqCst);
        let big = vec![b'x'; 100_000];
        let errors = (0..20)
            .filter(|_| h.db().put(b"foo", &big).is_err())
            .count();
        assert!(errors > 0, "{mode:?}");
        h.env
            .faults
            .non_writable
            .store(false, AtomicOrdering::SeqCst);
    }
}

#[test]
fn write_sync_error() {
    let h = Harness::new("dbt_write_sync_error");
    let faults = &h.env.faults;
    let put = |k: &[u8], v: &[u8], sync: bool| {
        let mut batch = WriteBatch::default();
        batch.put(k, v);
        h.db().write(batch, sync)
    };

    // (a) Cause log sync calls to fail.
    faults.data_sync_error.store(true, AtomicOrdering::SeqCst);

    // (b) Normal write should succeed.
    put(b"k1", b"v1", false).unwrap();
    assert_eq!(h.get(b"k1"), "v1");

    // (c) Do a sync write; should fail.
    assert!(put(b"k2", b"v2", true).is_err());
    assert_eq!(h.get(b"k1"), "v1");
    assert_eq!(h.get(b"k2"), "NOT_FOUND");

    // (d) Make sync behave normally.
    faults.data_sync_error.store(false, AtomicOrdering::SeqCst);

    // (e) Do a non-sync write; should fail.
    assert!(put(b"k3", b"v3", false).is_err());
    assert_eq!(h.get(b"k1"), "v1");
    assert_eq!(h.get(b"k2"), "NOT_FOUND");
    assert_eq!(h.get(b"k3"), "NOT_FOUND");
}

/// Our `Env` has no `Close()` to fail, so the memtable switch fails creating the next log instead.
#[test]
fn log_close_error() {
    const VALUE_SIZE: usize = 20000;
    const WRITE_COUNT: usize = 10;
    let h = Harness::with_opts("dbt_log_close_error", |o| Options {
        write_buffer_size: VALUE_SIZE * WRITE_COUNT / 2,
        ..o
    });
    h.env
        .faults
        .writable_file_error
        .store(true, AtomicOrdering::SeqCst);

    let value = vec![b'x'; VALUE_SIZE];
    let mut status = Ok(());
    for i in 0..WRITE_COUNT {
        if status.is_ok() {
            status = h.db().put(&dkey(i), &value);
        }
    }
    assert!(
        status.is_err(),
        "succeeded even after the log switch failed"
    );
    // Future writes should also fail after an earlier error.
    assert!(
        h.db().put(b"hello", b"world").is_err(),
        "write succeeded after the log switch failed"
    );
}

#[test]
fn bloom_filter() {
    const N: usize = 10_000;
    let h = Harness::with_opts("dbt_bloom_filter", |o| Options {
        block_cache_capacity_bytes: 0, // Prevent cache hits.
        filter_policy: Some(Arc::new(BloomPolicy::new(10))),
        ..o
    });
    let faults = &h.env.faults;
    faults
        .count_random_reads
        .store(true, AtomicOrdering::SeqCst);

    // Populate multiple layers.
    for i in 0..N {
        h.put(&dkey(i), &dkey(i));
    }
    h.compact(b"a", b"z");
    for i in (0..N).step_by(100) {
        h.put(&dkey(i), &dkey(i));
    }
    h.compact_mem();

    // Lookup present keys. Should rarely read from the small sstable.
    faults.random_reads.store(0, AtomicOrdering::SeqCst);
    for i in 0..N {
        assert_eq!(h.get(&dkey(i)).as_bytes(), dkey(i));
    }
    let reads = faults.random_reads.load(AtomicOrdering::SeqCst);
    assert!(
        (N..=N + 2 * N / 100).contains(&reads),
        "{N} present => {reads} reads"
    );

    // Lookup missing keys. Should rarely read from either sstable.
    faults.random_reads.store(0, AtomicOrdering::SeqCst);
    for i in 0..N {
        let mut key = dkey(i);
        key.extend_from_slice(b".missing");
        assert_eq!(h.get(&key), "NOT_FOUND");
    }
    let reads = faults.random_reads.load(AtomicOrdering::SeqCst);
    assert!(reads <= 3 * N / 100, "{N} missing => {reads} reads");
}

// --- comparators ------------------------------------------------------------

/// A pluggable numeric comparator: keys look like "[<int>]" (decimal or 0x hex)
/// and compare by numeric value. Mirrors the C++ `CustomComparator` test.
struct NumberComparator;

impl NumberComparator {
    fn to_number(x: &[u8]) -> i64 {
        assert!(
            x.len() >= 2 && x[0] == b'[' && x[x.len() - 1] == b']',
            "bad key {x:?}"
        );
        let inner = std::str::from_utf8(&x[1..x.len() - 1]).unwrap();
        if let Some(hex) = inner
            .strip_prefix("0x")
            .or_else(|| inner.strip_prefix("0X"))
        {
            i64::from_str_radix(hex, 16).unwrap()
        } else {
            inner.parse::<i64>().unwrap()
        }
    }
}

impl Cmp for NumberComparator {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        Self::to_number(a).cmp(&Self::to_number(b))
    }
    fn find_shortest_sep(&self, from: &[u8], _to: &[u8]) -> Vec<u8> {
        from.to_vec()
    }
    fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
        key.to_vec()
    }
    fn id(&self) -> &'static str {
        "test.NumberComparator"
    }
}

/// No-op filter policy (bloom filters can't be used with a custom comparator
/// whose distinct byte encodings map to the same logical key).
struct NoFilter;
impl FilterPolicy for NoFilter {
    fn name(&self) -> &'static str {
        "leveldb.NoFilter"
    }
    fn create_filter(&self, _keys: &[&[u8]], _dst: &mut Vec<u8>) {}
    fn key_may_match(&self, _key: &[u8], _filter: &[u8]) -> bool {
        true
    }
}

#[test]
fn custom_comparator() {
    let env = Arc::new(MemEnv::new());
    let opts = Options {
        env,
        cmp: Arc::new(NumberComparator),
        filter_policy: Some(Arc::new(NoFilter)),
        create_if_missing: true,
        reuse_logs: false,
        reuse_manifest: false,
        write_buffer_size: 1000,
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    };
    let db = DB::open("dbt_custom_cmp", opts).unwrap();

    db.put(b"[10]", b"ten").unwrap();
    db.put(b"[0x14]", b"twenty").unwrap();
    for _ in 0..2 {
        assert_eq!(db.get(b"[10]").as_deref(), Some(&b"ten"[..]));
        assert_eq!(db.get(b"[0xa]").as_deref(), Some(&b"ten"[..]));
        assert_eq!(db.get(b"[20]").as_deref(), Some(&b"twenty"[..]));
        assert_eq!(db.get(b"[0x14]").as_deref(), Some(&b"twenty"[..]));
        assert_eq!(db.get(b"[15]"), None);
        assert_eq!(db.get(b"[0xf]"), None);
        db.compact_range(Some(&b"[0]"[..]), Some(&b"[9999]"[..]))
            .unwrap();
    }

    for run in 0..2 {
        for i in 0..1000 {
            let buf = format!("[{}]", i * 10).into_bytes();
            db.put(&buf, &buf).unwrap();
        }
        let _ = run;
        db.compact_range(Some(&b"[0]"[..]), Some(&b"[1000000]"[..]))
            .unwrap();
    }
}

/// REGRESSION (found + fixed by this port): `VersionSet::recover` now validates
/// the comparator name stored in the MANIFEST against the currently-configured
/// comparator on reopen, returning `InvalidArgument` on mismatch (matching C++
/// `VersionSet::Recover`). Previously it stored the name but never compared it, so
/// reopening with a differently-named comparator silently succeeded.
#[test]
fn comparator_check() {
    struct NewComparator;
    impl Cmp for NewComparator {
        fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
            a.cmp(b)
        }
        fn find_shortest_sep(&self, from: &[u8], _to: &[u8]) -> Vec<u8> {
            from.to_vec()
        }
        fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
            key.to_vec()
        }
        fn id(&self) -> &'static str {
            "leveldb.NewComparator"
        }
    }

    let env = Arc::new(MemEnv::new());
    let name = "dbt_comparator_check";
    {
        let db = DB::open(name, default_opts(env.clone())).unwrap();
        db.put(b"foo", b"bar").unwrap();
    }
    let opts = Options {
        cmp: Arc::new(NewComparator),
        ..default_opts(env.clone())
    };
    assert!(
        DB::open(name, opts).is_err(),
        "reopen with a different comparator must fail"
    );
}
