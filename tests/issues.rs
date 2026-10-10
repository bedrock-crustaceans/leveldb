//! Ports of the upstream C++ LevelDB `issues/*_test.cc` regression tests.
//!
//! These small suites each pin down a specific historical bug:
//!   * issue178 -- a manual compaction must not resurrect deleted data.
//!   * issue200 -- an iterator switching from backward to forward must not
//!     yield a mutation added after the iterator was created.
//!   * issue320 -- randomized put/delete/overwrite churn with live snapshots
//!     must always return the last-written value (the `AddBoundaryInputs` family
//!     of bugs).
//!
//! Adaptation notes:
//!   * The C++ tests use enormous iteration counts (issue178: 1.1M keys,
//!     issue320: 200k iterations) that are meant for a disk-backed DB. We run
//!     against `MemEnv` with a small `write_buffer_size` so that the same
//!     level-crossing / compaction behavior is exercised with far fewer keys
//!     (the bugs are structural, not count-dependent).
//!   * `NewIterator(ReadOptions)` in C++ implicitly captures the current
//!     sequence number; `DB::new_iter` does the same (it snapshots at
//!     creation), so issue200 ports directly.

use std::sync::Arc;

use rusty_leveldb::{CompactionMode, MemEnv, Options, Snapshot, WriteBatch, DB};

fn mem_options() -> (Arc<MemEnv>, Options) {
    let env = Arc::new(MemEnv::new());
    let opt = Options {
        env: env.clone(),
        // Small write buffer forces frequent memtable->L0 flushes so that even
        // a modest number of keys spans multiple files/levels, reproducing the
        // multi-level scenarios the C++ tests build with huge key counts.
        write_buffer_size: 10 * 1024,
        reuse_logs: false,
        reuse_manifest: false,
        create_if_missing: true,
        // Inline compaction makes compact_range effects synchronous and
        // deterministic, matching the C++ tests' assumptions.
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    };
    (env, opt)
}

// ---------------------------------------------------------------------------
// issue178: a manual compaction causes deleted data to reappear.
// ---------------------------------------------------------------------------

fn key1(i: usize) -> Vec<u8> {
    format!("my_key_{i}").into_bytes()
}

fn key2(i: usize) -> Vec<u8> {
    let mut k = key1(i);
    k.extend_from_slice(b"_xxx");
    k
}

#[test]
fn issue178_manual_compaction_keeps_deletes() {
    // Scaled down from 1.1M to a count that still spans several L0 files and
    // triggers a real cross-level compaction given the 10KiB write buffer.
    const NUM_KEYS: usize = 6000;

    let (_env, opt) = mem_options();
    let db = DB::open("leveldb_cbug_test", opt).unwrap();

    // Create first key range.
    let mut batch = WriteBatch::default();
    for i in 0..NUM_KEYS {
        batch.put(&key1(i), b"value for range 1 key");
    }
    db.write(batch, false).unwrap();

    // Create second key range.
    let mut batch = WriteBatch::default();
    for i in 0..NUM_KEYS {
        batch.put(&key2(i), b"value for range 2 key");
    }
    db.write(batch, false).unwrap();

    // Delete second key range.
    let mut batch = WriteBatch::default();
    for i in 0..NUM_KEYS {
        batch.delete(&key2(i));
    }
    db.write(batch, false).unwrap();

    // Compact the database over the first range (the line that used to make
    // the deleted second-range keys reappear).
    let start_key = key1(0);
    let end_key = key1(NUM_KEYS - 1);
    db.compact_range(Some(&start_key), Some(&end_key)).unwrap();

    // Count the keys: exactly the first range must survive.
    let mut num_keys = 0;
    let mut iter = db.new_iter().unwrap();
    iter.seek_to_first();
    while iter.valid() {
        num_keys += 1;
        iter.next();
    }
    assert_eq!(NUM_KEYS, num_keys, "Bad number of keys");
}

// ---------------------------------------------------------------------------
// issue200: backward->forward iterator direction switch.
// ---------------------------------------------------------------------------

#[test]
fn issue200_iterator_direction_switch() {
    let (_env, opt) = mem_options();
    let db = DB::open("leveldb_issue200_test", opt).unwrap();

    db.put(b"1", b"b").unwrap();
    db.put(b"2", b"c").unwrap();
    db.put(b"3", b"d").unwrap();
    db.put(b"4", b"e").unwrap();
    db.put(b"5", b"f").unwrap();

    // Iterator captures the sequence number at creation.
    let mut iter = db.new_iter().unwrap();

    // Add an element that must NOT be reflected in the iterator.
    db.put(b"25", b"cd").unwrap();

    let cur_key = |it: &rusty_leveldb::DBIterator| it.current().unwrap().0;

    iter.seek(b"5");
    assert_eq!(cur_key(&iter), b"5");
    iter.prev();
    assert_eq!(cur_key(&iter), b"4");
    iter.prev();
    assert_eq!(cur_key(&iter), b"3");
    iter.next();
    assert_eq!(cur_key(&iter), b"4");
    iter.next();
    assert_eq!(cur_key(&iter), b"5");
}

// ---------------------------------------------------------------------------
// issue320: randomized churn with live snapshots always returns last value.
// ---------------------------------------------------------------------------

// A tiny deterministic LCG so the test is reproducible without external deps
// (mirrors the C++ test's std::srand(0) determinism goal).
struct Lcg(u64);
impl Lcg {
    fn next_u32(&mut self) -> u32 {
        // Numerical Recipes constants.
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        u32::try_from((self.0 >> 16) & 0xffff_ffff).unwrap()
    }
    fn below(&mut self, max: u32) -> u32 {
        self.next_u32() % max
    }
}

fn create_random_string(index: u32, rng: &mut Lcg) -> Vec<u8> {
    const LEN: usize = 200;
    let mut bytes = vec![0u8; LEN];
    // First 8 bytes encode the index (as in the C++ test) so that a key is
    // reconstructible/stable, and later bytes are random.
    for (i, b) in bytes.iter_mut().enumerate() {
        if i < 8 {
            *b = b'a' + u8::try_from((index >> (4 * i)) & 0xf).unwrap();
        } else {
            *b = b'a' + u8::try_from(rng.below(26)).unwrap();
        }
    }
    bytes
}

#[test]
fn issue320_random_churn_with_snapshots() {
    // Scaled down from map size 10000 / 200k iterations. The bug is structural
    // (boundary inputs in compaction), so a smaller run with the same shape of
    // put/overwrite/delete + snapshot churn still exercises it.
    const MAP_SIZE: usize = 800;
    const ITERS: u32 = 5000;
    const TARGET_SIZE: u32 = 800;
    const NUM_SNAPSHOTS: usize = 100;

    let mut rng = Lcg(0);

    // test_map[i] = Some((key, value)) mirrors the C++ vector of unique_ptrs.
    let mut test_map: Vec<Option<(Vec<u8>, Vec<u8>)>> = vec![None; MAP_SIZE];
    let mut snapshots: Vec<Option<Snapshot>> = (0..NUM_SNAPSHOTS).map(|_| None).collect();

    let (_env, opt) = mem_options();
    let db = DB::open("leveldb_issue320_test", opt).unwrap();

    let mut num_items: u32 = 0;
    let mut count: u32 = 0;

    while count < ITERS {
        count += 1;
        let index = rng.below(u32::try_from(MAP_SIZE).unwrap()) as usize;
        let mut batch = WriteBatch::default();

        if test_map[index].is_none() {
            num_items += 1;
            let key = create_random_string(u32::try_from(index).unwrap(), &mut rng);
            let value = create_random_string(u32::try_from(index).unwrap(), &mut rng);
            batch.put(&key, &value);
            test_map[index] = Some((key, value));
        } else {
            // The value read back must equal the last value we wrote.
            let (key, expected) = test_map[index].clone().unwrap();
            let got = db.get(&key);
            assert_eq!(
                got.as_deref(),
                Some(expected.as_slice()),
                "incorrect value returned by Get at count={count} index={index}"
            );

            if num_items >= TARGET_SIZE && rng.below(100) > 30 {
                batch.delete(&key);
                test_map[index] = None;
                num_items -= 1;
            } else {
                let new_value = create_random_string(u32::try_from(index).unwrap(), &mut rng);
                batch.put(&key, &new_value);
                test_map[index] = Some((key, new_value));
            }
        }

        db.write(batch, false).unwrap();

        if rng.below(10) == 0 {
            let i = rng.below(u32::try_from(NUM_SNAPSHOTS).unwrap()) as usize;
            // Dropping the old snapshot releases it (RAII), matching
            // ReleaseSnapshot.
            snapshots[i] = Some(db.get_snapshot());
        }
    }
}
