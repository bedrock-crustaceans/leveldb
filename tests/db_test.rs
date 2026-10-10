//! Port of the high-value subset of upstream C++ LevelDB `db/db_test.cc`.
//!
//! The C++ fixture runs every case under a matrix of option configs via
//! `ChangeOptions()` (default / reuse / filter / uncompressed). We do not cycle
//! configs; each test picks the options relevant to what it exercises and runs
//! against a shared `MemEnv` (reopen keeps the in-memory files).
//!
//! Mapping of C++ test internals to our public API:
//!   * `dbfull()->TEST_CompactMemTable()` -> `flush()` + `maybe_compact()`.
//!   * `dbfull()->TEST_CompactRange(level, a, b)` / `Compact(a, b)` ->
//!     `compact_range(a, b)`.
//!   * `NewIterator` snapshots at creation, matching C++.
//!   * `SeekToLast` has no direct equivalent (our `LdbIterator` exposes
//!     `seek_to_first`/`seek`/`prev`/`advance` but not seek-to-last), so it is
//!     emulated test-side by scanning to the final key and seeking to it -- the
//!     resulting position and direction state are identical.
//!   * `GetProperty` / `NumTableFilesAtLevel` -> `get_property`.
//!   * `TEST_NewInternalIterator` (AllEntriesFor) and single-level
//!     `TEST_CompactRange` are not public, so DeletionMarkers,
//!     GetEncountersEmptyLevel and OverlapInLevel0 are not ported here, and
//!     HiddenValuesAreRemoved is ported with approximate sizes standing in for
//!     AllEntriesFor. ManualCompaction is ported in
//!     `src/db/db_impl/compaction_tests.rs`. Total table-file count is obtained
//!     by listing `.ldb` children through the Env.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

use rusty_leveldb::compressor::{NoneCompressor, SnappyCompressor};
use rusty_leveldb::env::{Env, FileLock, Logger, RandomAccess, WritableFile};
use rusty_leveldb::{
    Cmp, CompactionMode, CompressorId, CompressorList, DBIterator, FilterPolicy, LdbIterator,
    MemEnv, Options, PosixDiskEnv, Result, Status, StatusCode, DB,
};
use std::cmp::Ordering;

// --- deterministic random bytes (incompressible), like test::RandomString ---
struct Rnd(u64);
impl Rnd {
    fn new(seed: u64) -> Rnd {
        Rnd(seed
            .wrapping_mul(2862933555777941757)
            .wrapping_add(3037000493))
    }
    fn byte(&mut self) -> u8 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as u8
    }
    fn string(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.byte()).collect()
    }
}

fn dkey(i: usize) -> Vec<u8> {
    format!("key{:06}", i).into_bytes()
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

/// Emulates SeekToLast: position at the final element. We scan the snapshot
/// forward to find the last key, then `seek` to it -- leaving the iterator at
/// the last element in Forward direction, exactly as a real SeekToLast would.
fn seek_to_last(iter: &mut DBIterator) {
    iter.seek_to_first();
    if !iter.valid() {
        return;
    }
    let mut last = iter.current().unwrap().0;
    loop {
        iter.advance();
        match iter.current() {
            Some((k, _)) => last = k,
            None => break,
        }
    }
    iter.seek(&last);
}

// --- harness ----------------------------------------------------------------

struct Harness {
    env: Arc<MemEnv>,
    db: Option<DB>,
    opts: Options,
    name: String,
}

fn default_opts(env: Arc<MemEnv>) -> Options {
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
        let env = Arc::new(MemEnv::new());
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

    /// Get returning the sentinel "NOT_FOUND" when absent, like the C++ Get().
    fn get(&self, k: &[u8]) -> String {
        match self.db().get(k) {
            Some(v) => String::from_utf8_lossy(&v).to_string(),
            None => "NOT_FOUND".to_string(),
        }
    }

    fn reopen(&mut self) {
        self.db = None;
        self.db = Some(DB::open(&self.name, self.opts.clone()).unwrap());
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

    /// C++ `FillLevels`: one overlapping table per level so later flushes land in level 0.
    fn fill_levels(&self, smallest: &[u8], largest: &[u8]) {
        const NUM_LEVELS: usize = 7;
        for _ in 0..NUM_LEVELS {
            self.put(smallest, b"begin");
            self.put(largest, b"end");
            self.compact_mem();
        }
    }

    fn total_table_files(&self) -> usize {
        self.env
            .children(Path::new(&self.name))
            .unwrap()
            .into_iter()
            .filter(|c| c.to_string_lossy().ends_with(".ldb"))
            .count()
    }

    fn size(&self, start: &[u8], limit: &[u8]) -> u64 {
        self.db().get_approximate_sizes(&[(start, limit)])[0]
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

#[test]
fn get_from_immutable_layer() {
    let h = Harness::with_opts("dbt_get_imm", |o| Options {
        write_buffer_size: 100000,
        ..o
    });
    h.put(b"foo", b"v1");
    assert_eq!(h.get(b"foo"), "v1");
    // Fill the memtable (forces it to become immutable / flush) and confirm the
    // earlier value is still visible across the layer transition.
    h.put(b"k1", &vec![b'x'; 100000]);
    h.put(b"k2", &vec![b'y'; 100000]);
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

    let mut it1 = h.db().new_iter_at(snapshot.clone()).unwrap();
    it1.seek_to_first();
    assert!(!it1.valid());
    drop(it1);

    h.compact_mem();

    let mut it2 = h.db().new_iter_at(snapshot).unwrap();
    it2.seek_to_first();
    assert!(!it2.valid());
}

/// HiddenValuesAreRemoved, observed through approximate sizes: compaction keeps a value shadowed
/// by a newer write while a snapshot can still read it, and drops it once the snapshot is released.
#[test]
fn hidden_values_are_removed() {
    let h = Harness::new("dbt_hidden_values");
    h.fill_levels(b"a", b"z");
    // A table outside the filled range lands at level 2, so compact_range (which stops above
    // the deepest populated level) still rewrites the levels holding "foo". C++ compacts
    // levels 0 and 1 explicitly instead.
    h.put(b"~", b"v");
    h.compact_mem();
    h.put(b"foo", &vec![b'x'; 100_000]);
    let snapshot = h.db().get_snapshot();
    h.put(b"foo", b"tiny");
    h.compact_mem();

    let hidden = h.db().get_at(&snapshot, b"foo").unwrap().unwrap();
    assert_eq!(hidden.len(), 100_000);
    let with_snapshot = h.size(b"a", b"z");
    drop(snapshot);
    h.compact_all();
    let without_snapshot = h.size(b"a", b"z");

    assert!(with_snapshot > 50_000, "{with_snapshot}");
    assert!(without_snapshot < 10_000, "{without_snapshot}");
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
    seek_to_last(&mut iter);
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
    iter.advance();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");

    seek_to_last(&mut iter);
    assert_eq!(iter_status(&iter), "a->va");
    iter.advance();
    assert_eq!(iter_status(&iter), "(invalid)");
    seek_to_last(&mut iter);
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek(b"");
    assert_eq!(iter_status(&iter), "a->va");
    iter.advance();
    assert_eq!(iter_status(&iter), "(invalid)");

    iter.seek(b"a");
    assert_eq!(iter_status(&iter), "a->va");
    iter.advance();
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
    iter.advance();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.advance();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.advance();
    assert_eq!(iter_status(&iter), "(invalid)");
    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");

    seek_to_last(&mut iter);
    assert_eq!(iter_status(&iter), "c->vc");
    iter.prev();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.prev();
    assert_eq!(iter_status(&iter), "a->va");
    iter.prev();
    assert_eq!(iter_status(&iter), "(invalid)");
    seek_to_last(&mut iter);
    assert_eq!(iter_status(&iter), "c->vc");
    iter.advance();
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
    seek_to_last(&mut iter);
    iter.prev();
    iter.prev();
    iter.advance();
    assert_eq!(iter_status(&iter), "b->vb");

    // Switch from forward to reverse.
    iter.seek_to_first();
    iter.advance();
    iter.advance();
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
    iter.advance();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.advance();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.advance();
    assert_eq!(iter_status(&iter), "(invalid)");
    seek_to_last(&mut iter);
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
    iter.advance();
    assert_eq!(iter_status(&iter), "f->vf");

    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "b->vb");
    iter.advance();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.prev();
    assert_eq!(iter_status(&iter), "b->vb");
}

/// Block sizes around an empty block's size estimate (8 bytes) must not lose keys on flush.
#[test]
fn read_after_flush_with_tiny_block_sizes() {
    const N: usize = 10;
    for block_size in [0, 1, 7, 8, 9] {
        let h = Harness::with_opts(&format!("dbt_tiny_block_size_{}", block_size), |o| {
            Options { block_size, ..o }
        });
        for i in 0..N {
            h.put(&dkey(i), b"v");
        }
        h.compact_mem();

        for i in 0..N {
            assert_eq!(h.get(&dkey(i)), "v", "block_size {} key {}", block_size, i);
        }
        let mut iter = h.db().new_iter().unwrap();
        let mut scanned = 0;
        while iter.advance() {
            scanned += 1;
        }
        assert_eq!(scanned, N, "block_size {}", block_size);
        iter.seek_to_last();
        assert_eq!(
            iter.current().map(|(k, _)| k),
            Some(dkey(N - 1)),
            "block_size {}",
            block_size
        );
    }
}

#[test]
fn iter_small_and_large_mix() {
    let h = Harness::new("dbt_iter_mix");
    h.put(b"a", b"va");
    h.put(b"b", &vec![b'b'; 100000]);
    h.put(b"c", b"vc");
    h.put(b"d", &vec![b'd'; 100000]);
    h.put(b"e", &vec![b'e'; 100000]);

    let big = |c: u8| {
        format!(
            "{}->{}",
            (c as char),
            String::from_utf8(vec![c; 100000]).unwrap()
        )
    };

    let mut iter = h.db().new_iter().unwrap();
    iter.seek_to_first();
    assert_eq!(iter_status(&iter), "a->va");
    iter.advance();
    assert_eq!(iter_status(&iter), big(b'b'));
    iter.advance();
    assert_eq!(iter_status(&iter), "c->vc");
    iter.advance();
    assert_eq!(iter_status(&iter), big(b'd'));
    iter.advance();
    assert_eq!(iter_status(&iter), big(b'e'));
    iter.advance();
    assert_eq!(iter_status(&iter), "(invalid)");

    seek_to_last(&mut iter);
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

/// REGRESSION (found + fixed by this port): MergingIter's forward-to-reverse
/// direction switch (`update_direction`, src/merging_iter.rs) used to reposition
/// the non-current child iterators with `seek(key)` + `prev()`, and when a
/// child's seek landed past its end it fell back to "seek to last" via
/// `while advance() {}` -- but that loop terminates with the child INVALID
/// (past-end), so any child whose keys are all below the pivot key was dropped
/// from the reverse merge entirely. Concretely: with keys a,b,c in an SST and a
/// tombstone for b in the memtable, seek("c") then prev() yielded "b->vb"
/// instead of "a->va". The fix adds a real seek_to_last() primitive to
/// LdbIterator and uses it in MergingIter::update_direction (matching C++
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
        v.extend_from_slice(&vec![b'v'; 100000]);
        h.put(&dkey(i), &v);
    }
    h.put(b"foo", b"newvalue2");

    iter.seek_to_first();
    assert!(iter.valid());
    let (k, v) = iter.current().unwrap();
    assert_eq!(k, b"foo");
    assert_eq!(v, b"hello");
    iter.advance();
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
        write_buffer_size: 1000000,
        ..o
    });
    h.put(b"foo", b"v1"); // Goes to 1st log file.
    h.put(b"big1", &vec![b'x'; 10000000]); // Fills memtable.
    h.put(b"big2", &vec![b'y'; 1000]); // Triggers compaction.
    h.put(b"bar", b"v2"); // Goes to new log file.

    h.reopen();
    assert_eq!(h.get(b"foo"), "v1");
    assert_eq!(h.get(b"bar"), "v2");
    assert_eq!(h.db().get(b"big1").unwrap(), vec![b'x'; 10000000]);
    assert_eq!(h.db().get(b"big2").unwrap(), vec![b'y'; 1000]);
}

#[test]
fn minor_compactions_happen() {
    let mut h = Harness::with_opts("dbt_minor_compactions", |o| Options {
        write_buffer_size: 10000,
        ..o
    });
    const N: usize = 500;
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
    let big1 = rnd.string(100000);
    h.put(&dkey(0), &rnd.string(10000));
    h.put(&dkey(1), &rnd.string(10000));
    h.put(&dkey(2), &big1);
    h.put(&dkey(3), &rnd.string(10000));
    h.put(&dkey(4), &big1);
    h.put(&dkey(5), &rnd.string(10000));
    h.put(&dkey(6), &rnd.string(300000));
    h.put(&dkey(7), &rnd.string(10000));

    for _ in 0..3 {
        h.reopen();
        assert!(between(h.size(b"", &dkey(0)), 0, 0));
        assert!(between(h.size(b"", &dkey(1)), 10000, 11000));
        assert!(between(h.size(b"", &dkey(2)), 20000, 21000));
        assert!(between(h.size(b"", &dkey(3)), 120000, 121000));
        assert!(between(h.size(b"", &dkey(4)), 130000, 131000));
        assert!(between(h.size(b"", &dkey(5)), 230000, 231000));
        assert!(between(h.size(b"", &dkey(6)), 240000, 241000));
        assert!(between(h.size(b"", &dkey(7)), 540000, 541000));
        assert!(between(h.size(b"", &dkey(8)), 550000, 560000));
        assert!(between(h.size(&dkey(3), &dkey(5)), 110000, 111000));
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
    let opts_with = |compressor: u8, list: CompressorList| Options {
        env: env.clone(),
        compressor,
        compressor_list: Arc::new(list),
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    };
    let value = vec![b'x'; 1000];

    let db = DB::open(
        name,
        opts_with(SnappyCompressor::ID, CompressorList::default()),
    )
    .unwrap();
    db.put(b"key", &value).unwrap();
    db.flush().unwrap();
    drop(db);

    // Without snappy registered the table cannot be read, so the block really is compressed.
    let mut none_only = CompressorList::new();
    none_only.set(NoneCompressor);
    let db = DB::open(name, opts_with(NoneCompressor::ID, none_only)).unwrap();
    let mut buf = b"stale".to_vec();
    assert!(db.get_into(b"key", &mut buf).is_err());
    assert!(buf.is_empty());
    drop(db);

    let db = DB::open(
        name,
        opts_with(NoneCompressor::ID, CompressorList::default()),
    )
    .unwrap();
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

        let e = DB::open(name, opts).err().expect("open must fail");
        assert!(e.to_string().contains("issing"), "{e:?}");
    }
}

// --- fault injection ------------------------------------------------------------

#[derive(Default)]
struct Faults {
    /// Fail creating log, table and MANIFEST files.
    new_file: AtomicBool,
    manifest_write: AtomicBool,
    manifest_sync: AtomicBool,
}

struct FaultFile {
    inner: Box<dyn WritableFile + Send + Sync>,
    is_manifest: bool,
    faults: Arc<Faults>,
}

impl FaultFile {
    fn write_fails(&self) -> bool {
        self.is_manifest && self.faults.manifest_write.load(AtomicOrdering::SeqCst)
    }
}

impl Write for FaultFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.write_fails() {
            return Err(std::io::Error::other("injected write error"));
        }
        self.inner.write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        if self.write_fails() {
            return Err(std::io::Error::other("injected flush error"));
        }
        self.inner.flush()
    }
}

impl WritableFile for FaultFile {
    fn sync(&mut self) -> Result<()> {
        if self.is_manifest && self.faults.manifest_sync.load(AtomicOrdering::SeqCst) {
            return Err(Status::new(StatusCode::IOError, "injected sync error"));
        }
        self.inner.sync()
    }
}

/// A `MemEnv` wrapper that injects write errors, like the C++ `SpecialEnv`.
struct FaultEnv {
    inner: MemEnv,
    faults: Arc<Faults>,
}

impl FaultEnv {
    fn wrap(
        &self,
        p: &Path,
        inner: Box<dyn WritableFile + Send + Sync>,
    ) -> Box<dyn WritableFile + Send + Sync> {
        let is_manifest = p
            .file_name()
            .is_some_and(|n| n.to_string_lossy().starts_with("MANIFEST"));
        Box::new(FaultFile {
            inner,
            is_manifest,
            faults: self.faults.clone(),
        })
    }
}

impl Env for FaultEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        self.inner.open_sequential_file(p)
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        self.inner.open_random_access_file(p)
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        let name = p.file_name().unwrap().to_string_lossy();
        let is_db_file =
            name.ends_with(".log") || name.ends_with(".ldb") || name.starts_with("MANIFEST");
        if is_db_file && self.faults.new_file.load(AtomicOrdering::SeqCst) {
            return Err(Status::new(StatusCode::IOError, "injected open error"));
        }
        let f = self.inner.open_writable_file(p)?;
        Ok(self.wrap(p, f))
    }
    fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        let f = self.inner.open_appendable_file(p)?;
        Ok(self.wrap(p, f))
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
    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.rename(from, to)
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

fn fault_opts() -> (Arc<Faults>, Options) {
    let faults = Arc::new(Faults::default());
    let env = FaultEnv {
        inner: MemEnv::new(),
        faults: faults.clone(),
    };
    let opts = Options {
        env: Arc::new(env),
        create_if_missing: true,
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    };
    (faults, opts)
}

#[test]
fn manifest_write_error() {
    // Iteration 0 fails the MANIFEST sync, iteration 1 the MANIFEST write.
    for iter in 0..2 {
        let (faults, opts) = fault_opts();
        let name = "dbt_manifest_write_error";
        let db = DB::open(name, opts.clone()).unwrap();
        db.put(b"foo", b"bar").unwrap();
        assert_eq!(db.get(b"foo").unwrap(), b"bar");
        db.flush().unwrap();
        // foo=>bar is now in the deepest level a memtable flush may reach.
        assert_eq!(
            db.get_property("leveldb.num-files-at-level2").as_deref(),
            Some("1")
        );
        // C++ merges the lone L2 file down with TEST_CompactRange(2), which has no public
        // counterpart: compact_range leaves the deepest overlapping level in place. A second
        // copy, flushed to L1, gives compact_range a merging compaction into L2 instead.
        db.put(b"foo", b"bar").unwrap();
        db.flush().unwrap();
        db.maybe_compact().unwrap();
        assert_eq!(db.get(b"foo").unwrap(), b"bar");

        let fault = if iter == 0 {
            &faults.manifest_sync
        } else {
            &faults.manifest_write
        };
        // Recording the compaction in the MANIFEST fails; the data must survive it.
        fault.store(true, AtomicOrdering::SeqCst);
        assert!(
            db.compact_range(Some(&b"a"[..]), Some(&b"z"[..])).is_err(),
            "iter {iter}"
        );
        assert_eq!(db.get(b"foo").unwrap(), b"bar");
        drop(db);

        fault.store(false, AtomicOrdering::SeqCst);
        let db = DB::open(name, opts).unwrap();
        assert_eq!(db.get(b"foo").unwrap(), b"bar", "iter {iter}");
    }
}

#[test]
fn recover_write_error() {
    let (faults, opts) = fault_opts();
    let name = "dbt_recover_write_error";
    drop(DB::open(name, opts.clone()).unwrap());
    faults.new_file.store(true, AtomicOrdering::SeqCst);
    assert!(DB::open(name, opts.clone()).is_err());
    faults.new_file.store(false, AtomicOrdering::SeqCst);
    DB::open(name, opts).unwrap();
}

// --- comparators ------------------------------------------------------------

/// A pluggable numeric comparator: keys look like "[<int>]" (decimal or 0x hex)
/// and compare by numeric value. Mirrors the C++ CustomComparator test.
struct NumberComparator;

impl NumberComparator {
    fn to_number(x: &[u8]) -> i64 {
        assert!(
            x.len() >= 2 && x[0] == b'[' && x[x.len() - 1] == b']',
            "bad key {:?}",
            x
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
    fn create_filter(&self, _keys: &[u8], _key_offsets: &[usize]) -> Vec<u8> {
        vec![]
    }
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
        filter_policy: Arc::new(NoFilter),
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
/// comparator on reopen, returning InvalidArgument on mismatch (matching C++
/// VersionSet::Recover). Previously it stored the name but never compared it, so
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
