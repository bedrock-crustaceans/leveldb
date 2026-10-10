//! DB-level iterator and snapshot behaviour: positioning across the memtable/table merge, read
//! sampling, and consistency across compaction, concurrent writes and DB close.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rusty_leveldb::env::Env;
use rusty_leveldb::{CompactionMode, LdbIterator, MemEnv, Options, DB};

const MODES: [CompactionMode; 2] = [CompactionMode::Inline, CompactionMode::Background];

type Entries = Vec<(Vec<u8>, Vec<u8>)>;

fn opts(env: Arc<MemEnv>, mode: CompactionMode) -> Options {
    Options {
        env,
        create_if_missing: true,
        compaction_mode: mode,
        ..Options::default()
    }
}

fn open(name: &str, mode: CompactionMode) -> DB {
    DB::open(name, opts(Arc::new(MemEnv::new()), mode)).unwrap()
}

fn current_key(it: &impl LdbIterator) -> Option<Vec<u8>> {
    it.current().map(|(k, _)| k)
}

fn entries_forward(it: &mut impl LdbIterator) -> Entries {
    let mut out = vec![];
    it.seek_to_first();
    while let Some(entry) = it.current() {
        out.push(entry);
        it.advance();
    }
    out
}

fn entries_backward(it: &mut impl LdbIterator) -> Entries {
    let mut out = vec![];
    it.seek_to_last();
    while let Some(entry) = it.current() {
        out.push(entry);
        it.prev();
    }
    out.reverse();
    out
}

fn table_files(env: &MemEnv, dbname: &str) -> HashSet<PathBuf> {
    env.children(Path::new(dbname))
        .unwrap()
        .into_iter()
        .filter(|c| c.to_string_lossy().ends_with(".ldb"))
        .collect()
}

fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    cond()
}

fn key(i: u32) -> Vec<u8> {
    format!("key{:04}", i).into_bytes()
}

/// Writes 100 keys to a table and 100 to the memtable.
fn fill_table_and_memtable(db: &DB) {
    for i in 0..100 {
        db.put(format!("a{:03}", i).as_bytes(), b"table").unwrap();
    }
    db.flush().unwrap();
    for i in 0..100 {
        db.put(format!("b{:03}", i).as_bytes(), b"mem").unwrap();
    }
}

fn assert_full_scans(mut it: impl LdbIterator) {
    assert_eq!(entries_forward(&mut it).len(), 200);
    assert_eq!(entries_backward(&mut it).len(), 200);
}

/// Opens a DB holding `a` and `c` in a table and `b` in the memtable, so every merge step crosses
/// between the two sources.
fn split_a_c_table_b_memtable() -> DB {
    let db = open("split", CompactionMode::Inline);
    db.put(b"a", b"1").unwrap();
    db.put(b"c", b"3").unwrap();
    db.flush().unwrap();
    db.put(b"b", b"2").unwrap();
    db
}

#[test]
fn prev_after_seek_following_seek_to_last() {
    let db = split_a_c_table_b_memtable();
    let mut it = db.new_iter().unwrap();
    it.seek_to_last();
    assert_eq!(current_key(&it), Some(b"c".to_vec()));
    it.seek(b"c");
    assert_eq!(current_key(&it), Some(b"c".to_vec()));
    assert!(it.prev());
    assert_eq!(current_key(&it), Some(b"b".to_vec()));
}

#[test]
fn prev_after_seek_following_prev() {
    let db = split_a_c_table_b_memtable();
    let mut it = db.new_iter().unwrap();
    it.seek(b"c");
    assert!(it.prev());
    assert_eq!(current_key(&it), Some(b"b".to_vec()));
    it.seek(b"c");
    assert_eq!(current_key(&it), Some(b"c".to_vec()));
    assert!(it.prev());
    assert_eq!(current_key(&it), Some(b"b".to_vec()));
}

/// A snapshot holds `k039`; afterwards `k038` is written and `k039` deleted. Seeking to `k038` at
/// the snapshot must land on `k039`, wherever the entries live.
#[test]
fn seek_at_snapshot_skips_newer_entries_in_every_layout() {
    // (flush before the newer writes, flush after them)
    for (flush_old, flush_new) in [(false, false), (false, true), (true, false), (true, true)] {
        let db = open("layout", CompactionMode::Inline);
        db.put(b"k039", b"v").unwrap();
        let snap = db.get_snapshot();
        if flush_old {
            db.flush().unwrap();
        }
        db.put(b"k038", b"x").unwrap();
        db.delete(b"k039").unwrap();
        if flush_new {
            db.flush().unwrap();
        }

        let mut it = db.new_iter_at(&snap).unwrap();
        it.seek(b"k038");
        assert_eq!(
            current_key(&it),
            Some(b"k039".to_vec()),
            "flush_old={flush_old} flush_new={flush_new}"
        );
    }
}

/// Iterating over keys that overlap several files charges read samples (one per ~1MB read on
/// average) against the first overlapping file. Once its seek budget (at least 100 seeks) runs out,
/// the iterator must schedule a compaction itself, without waiting for an unrelated write.
///
/// The compaction is detected by its output table: with no writes, nothing else creates one. The
/// table count is no signal, since the inputs stay on disk while an iterator still pins them.
#[test]
fn read_sampling_schedules_seek_compaction() {
    let env = Arc::new(MemEnv::new());
    let db = DB::open("sampling", opts(env.clone(), CompactionMode::Background)).unwrap();

    // Two L0 files covering the same key range: below the L0 compaction trigger, so only a seek
    // compaction can merge them. Each full scan reads ~2MB of keys and values.
    let val = vec![b'x'; 10_000];
    for _ in 0..2 {
        for i in 0..100 {
            db.put(format!("key{:03}", i).as_bytes(), &val).unwrap();
        }
        db.flush().unwrap();
    }
    let flushed = table_files(&env, "sampling");
    assert_eq!(flushed.len(), 2);

    // ~200 expected samples, twice the seek budget.
    for _ in 0..100 {
        let mut it = db.new_iter().unwrap();
        it.seek_to_first();
        while it.valid() {
            it.advance();
        }
    }

    assert!(
        wait_until(Duration::from_secs(5), || {
            !table_files(&env, "sampling").is_subset(&flushed)
        }),
        "read sampling did not trigger a seek compaction"
    );
    assert_eq!(entries_forward(&mut db.new_iter().unwrap()).len(), 100);
}

/// Iterators and snapshots taken before heavy overwrites, deletions and full compactions keep
/// seeing the state at their creation.
#[test]
fn iterators_and_snapshots_are_stable_across_compaction() {
    for mode in MODES {
        let db = DB::open(
            "stable",
            Options {
                write_buffer_size: 4 * 1024,
                ..opts(Arc::new(MemEnv::new()), mode)
            },
        )
        .unwrap();
        let mut model = BTreeMap::new();
        for i in 0..200 {
            let v = vec![b'a' + (i % 26) as u8; 100];
            db.put(&key(i), &v).unwrap();
            model.insert(key(i), v);
        }
        for i in (0..200).step_by(7) {
            db.delete(&key(i)).unwrap();
            model.remove(&key(i));
        }
        let expected: Entries = model.into_iter().collect();

        let snap = db.get_snapshot();
        let mut forward = db.new_iter().unwrap();
        let mut backward = db.new_iter().unwrap();
        for round in 0..3 {
            for i in 0..200 {
                if (i + round) % 3 == 0 {
                    db.delete(&key(i)).unwrap();
                } else {
                    db.put(&key(i), b"overwritten").unwrap();
                }
            }
            db.flush().unwrap();
            db.compact_range(None, None).unwrap();
        }

        assert_eq!(entries_forward(&mut forward), expected, "{mode:?}");
        assert_eq!(entries_backward(&mut backward), expected, "{mode:?}");
        let mut at_snap = db.new_iter_at(&snap).unwrap();
        assert_eq!(entries_forward(&mut at_snap), expected, "{mode:?}");
        for (k, v) in &expected {
            assert_eq!(db.get_at(&snap, k).unwrap().as_ref(), Some(v), "{mode:?}");
        }
        assert_eq!(db.get_at(&snap, &key(0)).unwrap(), None, "{mode:?}");
    }
}

/// Snapshots sharing a sequence number are tracked independently: releasing one must not let
/// compaction drop entries the other still needs.
#[test]
fn snapshots_with_equal_sequence_survive_compaction() {
    let db = open("equal_seq", CompactionMode::Inline);
    let empty = db.get_snapshot();
    db.put(b"a", b"1").unwrap();
    let first = db.get_snapshot();
    let second = db.get_snapshot();
    assert_eq!(first.sequence(), second.sequence());
    db.put(b"a", b"2").unwrap();
    db.delete(b"a").unwrap();

    drop(first);
    db.flush().unwrap();
    db.compact_range(None, None).unwrap();

    assert_eq!(db.get_at(&second, b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(db.get_at(&empty, b"a").unwrap(), None);
    assert_eq!(db.get(b"a"), None);
}

#[test]
fn iterator_outlives_dropped_db() {
    for mode in MODES {
        let db = open("dropped", mode);
        fill_table_and_memtable(&db);
        let it = db.new_iter().unwrap();
        drop(db);
        assert_full_scans(it);
    }
}

#[test]
fn iterator_outlives_closed_db() {
    for mode in MODES {
        let db = open("closed", mode);
        fill_table_and_memtable(&db);
        let it = db.new_iter().unwrap();
        db.close().unwrap();
        assert_full_scans(it);
    }
}

/// Releasing a snapshot after its DB is gone must neither panic nor deadlock.
#[test]
fn snapshot_outlives_dropped_db() {
    let db = open("snapshot_dropped", CompactionMode::Background);
    fill_table_and_memtable(&db);
    let snap = db.get_snapshot();
    drop(db);
    drop(snap);
}

/// While one thread appends keys in order, rotating memtables and triggering compactions, every
/// iterator must see exactly a prefix of them, identical in both directions.
#[test]
fn concurrent_iterators_see_a_consistent_prefix() {
    const WRITES: usize = 3000;
    let ordered_key = |i: usize| format!("k{:08}", i).into_bytes();

    for mode in MODES {
        let db = Arc::new(
            DB::open(
                "concurrent",
                Options {
                    write_buffer_size: 8 * 1024,
                    ..opts(Arc::new(MemEnv::new()), mode)
                },
            )
            .unwrap(),
        );
        let writer = {
            let db = db.clone();
            std::thread::spawn(move || {
                for i in 0..WRITES {
                    db.put(&ordered_key(i), &[b'v'; 64]).unwrap();
                }
            })
        };

        let mut rounds = 0;
        while !writer.is_finished() || rounds == 0 {
            rounds += 1;
            let mut it = db.new_iter().unwrap();
            let forward = entries_forward(&mut it);
            assert_eq!(
                forward,
                entries_backward(&mut it),
                "{mode:?} round {rounds}"
            );
            for (i, (k, _)) in forward.iter().enumerate() {
                assert_eq!(k, &ordered_key(i), "{mode:?} round {rounds}");
            }
        }
        writer.join().unwrap();
    }
}

// --- model check (db_test.cc Randomized compares iterators the same way) ----------------------

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

fn model_key(i: u64) -> Vec<u8> {
    format!("k{:03}", i).into_bytes()
}

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// Drives `iter` with random seek/seek_to_first/seek_to_last/advance/prev steps and checks every
/// position against `model`.
fn check_iterator_against_model(iter: &mut impl LdbIterator, model: &Model, rng: &mut Rng) {
    let keys: Vec<&Vec<u8>> = model.keys().collect();
    // `None` before the first entry, `Some(None)` once exhausted.
    let mut pos: Option<Option<usize>> = None;
    let mut ops = vec![];
    for _ in 0..300 {
        match rng.below(5) {
            0 => {
                iter.advance();
                // Advancing a fresh iterator starts at the first entry; an exhausted one stays so.
                pos = Some(match pos {
                    None => (!keys.is_empty()).then_some(0),
                    Some(p) => p.map(|p| p + 1).filter(|&p| p < keys.len()),
                });
                ops.push("advance".to_string());
            }
            1 => {
                iter.prev();
                pos = pos.map(|p| p.and_then(|p| p.checked_sub(1)));
                ops.push("prev".to_string());
            }
            2 => {
                let target = model_key(rng.below(44));
                iter.seek(&target);
                pos = Some(keys.iter().position(|k| **k >= target));
                ops.push(format!("seek {}", String::from_utf8_lossy(&target)));
            }
            3 => {
                iter.seek_to_first();
                pos = Some((!keys.is_empty()).then_some(0));
                ops.push("seek_to_first".to_string());
            }
            _ => {
                iter.seek_to_last();
                pos = Some(keys.len().checked_sub(1));
                ops.push("seek_to_last".to_string());
            }
        }
        let expected = pos
            .flatten()
            .map(|p| (keys[p].clone(), model[keys[p]].clone()));
        assert_eq!(iter.valid(), expected.is_some(), "after {:?}", ops);
        assert_eq!(iter.current(), expected, "after {:?}", ops);
    }
}

/// Random puts and deletes spread over the memtable and every table level, with a snapshot taken
/// half-way; iterators over the live DB and over the snapshot must match their models.
fn iterator_model(mode: CompactionMode, write_buffer_size: usize, seeds: std::ops::Range<u64>) {
    for seed in seeds {
        let db = DB::open(
            "iter_model",
            Options {
                write_buffer_size,
                ..opts(Arc::new(MemEnv::new()), mode)
            },
        )
        .unwrap();
        let mut rng = Rng(seed + 1);
        let mut model = Model::new();
        let mut snapshot = None;
        for round in 0..8 {
            if round == 4 {
                snapshot = Some((db.get_snapshot(), model.clone()));
            }
            for _ in 0..60 {
                let key = model_key(rng.below(40));
                if rng.below(3) == 0 {
                    db.delete(&key).unwrap();
                    model.remove(&key);
                } else {
                    let value = format!("v{}-{}", round, rng.below(1000)).into_bytes();
                    db.put(&key, &value).unwrap();
                    model.insert(key, value);
                }
            }
            match rng.below(3) {
                0 => {
                    db.flush().unwrap();
                    db.maybe_compact().unwrap();
                }
                1 => db.flush().unwrap(),
                _ => {}
            }
        }

        let mut iter = db.new_iter().unwrap();
        check_iterator_against_model(&mut iter, &model, &mut rng);
        let (snapshot, snapshot_model) = snapshot.unwrap();
        let mut iter = db.new_iter_at(&snapshot).unwrap();
        check_iterator_against_model(&mut iter, &snapshot_model, &mut rng);
    }
}

#[test]
fn iterator_model_inline() {
    iterator_model(CompactionMode::Inline, 4 << 20, 0..20);
}

#[test]
fn iterator_model_inline_small_write_buffer() {
    iterator_model(CompactionMode::Inline, 1024, 0..20);
}

#[test]
fn iterator_model_background_small_write_buffer() {
    iterator_model(CompactionMode::Background, 1024, 0..20);
}
