//! Model-based (oracle) property test for the database.
//!
//! Drives the real DB with arbitrary operation sequences and checks every
//! observable result against a simple `BTreeMap<Vec<u8>, Vec<u8>>` oracle.
//! The goal is to catch MVCC/visibility, compaction, snapshot, and recovery
//! bugs that deterministic unit tests might miss.

use std::collections::BTreeMap;
use std::sync::Arc;

use proptest::prelude::*;
use rusty_leveldb::{CompactionMode, MemEnv, Options, DB};

/// Small, fixed key pool so that overwrites, deletes, and compaction merges
/// actually exercise the same keys repeatedly -- this is what surfaces
/// MVCC/compaction bugs.
const KEY_POOL: &[&[u8]] = &[
    b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j", b"k", b"l", b"m", b"n", b"o", b"p",
];

/// Operations that can be applied to the database.
#[derive(Debug, Clone)]
enum Op {
    Put(usize, Vec<u8>), // key index into KEY_POOL, value
    Delete(usize),       // key index into KEY_POOL
    Get(usize),          // key index into KEY_POOL -- checked against oracle
    Flush,               // force memtable to L0 via compact_range
    CompactRange,        // full compaction over the entire key range
    Reopen,              // close and reopen the DB (durability / recovery)
}

/// Strategy to generate a single Op.
fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        // Put: pick a key index and a short value.
        40 => (0..KEY_POOL.len(), prop::collection::vec(any::<u8>(), 0..32))
            .prop_map(|(k, v)| Op::Put(k, v)),
        // Delete
        20 => (0..KEY_POOL.len()).prop_map(Op::Delete),
        // Get (checked)
        20 => (0..KEY_POOL.len()).prop_map(Op::Get),
        // Flush (memtable -> L0)
        8 => Just(Op::Flush),
        // CompactRange (full)
        8 => Just(Op::CompactRange),
        // Reopen
        4 => Just(Op::Reopen),
    ]
}

/// Create fresh Options backed by the given (shared) MemEnv.
fn opts_with_env(env: Arc<MemEnv>) -> Options {
    opts_with_env_mode(env, CompactionMode::Background)
}

/// Create fresh Options with an explicit compaction mode. Parameterizing by mode lets the same
/// model-based oracle exercise the Inline driver (synchronous, no background thread) against the
/// exact same operation sequences, catching any divergence between the background and inline
/// compaction drivers.
fn opts_with_env_mode(env: Arc<MemEnv>, mode: CompactionMode) -> Options {
    Options {
        env,
        // Smaller write buffer to trigger more memtable switches and exercise
        // the compaction/recovery paths more aggressively.
        write_buffer_size: 1024,
        reuse_logs: false,
        reuse_manifest: false,
        compaction_mode: mode,
        ..Options::default()
    }
}

/// Run the model-based oracle for a whole op sequence under the given compaction mode. Shared by
/// the Background and Inline proptests so both drivers are checked against the same oracle.
fn run_model(ops: &[Op], dbname: &str, mode: CompactionMode) -> Result<(), TestCaseError> {
    let env = Arc::new(MemEnv::new());
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

    let opt = opts_with_env_mode(env.clone(), mode);
    let mut db = DB::open(dbname, opt).unwrap();

    for (i, op) in ops.iter().enumerate() {
        match op {
            Op::Put(ki, val) => {
                let key = KEY_POOL[*ki];
                db.put(key, val).unwrap();
                oracle.insert(key.to_vec(), val.clone());
            }
            Op::Delete(ki) => {
                let key = KEY_POOL[*ki];
                db.delete(key).unwrap();
                oracle.remove(&key.to_vec());
            }
            Op::Get(ki) => {
                let key = KEY_POOL[*ki];
                let db_val = db.get(key).map(|b| b.to_vec());
                let oracle_val = oracle.get(&key.to_vec()).cloned();
                prop_assert_eq!(
                    &db_val,
                    &oracle_val,
                    "GET mismatch at op #{} for key {:?}: db={:?}, oracle={:?}",
                    i,
                    key,
                    db_val,
                    oracle_val
                );
            }
            Op::Flush => {
                db.flush().unwrap();
                let _ = db.compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]));
            }
            Op::CompactRange => {
                let _ = db.compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]));
            }
            Op::Reopen => {
                drop(db);
                let opt = opts_with_env_mode(env.clone(), mode);
                db = DB::open(dbname, opt).unwrap();
            }
        }
    }

    // Final verification: every oracle key must match the DB.
    for (key, expected) in &oracle {
        let actual = db.get(key).map(|b| b.to_vec());
        prop_assert_eq!(
            actual.as_ref(),
            Some(expected),
            "FINAL GET mismatch for key {:?}: db={:?}, oracle={:?}",
            key,
            actual,
            Some(expected)
        );
    }

    // Verify DB contains no extra keys beyond the oracle.
    let mut db_keys: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    {
        let mut iter = db.new_iter().unwrap();
        while iter.next() {
            let (k, v) = iter.current().unwrap();
            db_keys.insert(k.to_vec(), v.to_vec());
        }
    }
    prop_assert_eq!(
        &db_keys,
        &oracle,
        "FULL SCAN mismatch: DB has {} entries, oracle has {}",
        db_keys.len(),
        oracle.len()
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn db_model_oracle_inline(ops in prop::collection::vec(op_strategy(), 1..100)) {
        run_model(&ops, "model_test_db_inline", CompactionMode::Inline)?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn db_model_oracle(ops in prop::collection::vec(op_strategy(), 1..100)) {
        let env = Arc::new(MemEnv::new());
        let dbname = "model_test_db";
        let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        let opt = opts_with_env(env.clone());
        let mut db = DB::open(dbname, opt).unwrap();

        for (i, op) in ops.iter().enumerate() {
            match op {
                Op::Put(ki, val) => {
                    let key = KEY_POOL[*ki];
                    db.put(key, val).unwrap();
                    oracle.insert(key.to_vec(), val.clone());
                }
                Op::Delete(ki) => {
                    let key = KEY_POOL[*ki];
                    db.delete(key).unwrap();
                    oracle.remove(&key.to_vec());
                }
                Op::Get(ki) => {
                    let key = KEY_POOL[*ki];
                    let db_val = db.get(key).map(|b| b.to_vec());
                    let oracle_val = oracle.get(&key.to_vec()).cloned();
                    prop_assert_eq!(
                        &db_val, &oracle_val,
                        "GET mismatch at op #{} for key {:?}: db={:?}, oracle={:?}",
                        i, key, db_val, oracle_val
                    );
                }
                Op::Flush => {
                    // flush() only flushes the WAL; compact_range forces the
                    // memtable to become an L0 file by calling
                    // make_room_for_write(true) internally.
                    db.flush().unwrap();
                    let _ = db.compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]));
                }
                Op::CompactRange => {
                    let _ = db.compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]));
                }
                Op::Reopen => {
                    // Drop the DB (flushes WAL, releases lock) then reopen with
                    // the SAME MemEnv so in-memory files persist.
                    drop(db);
                    let opt = opts_with_env(env.clone());
                    db = DB::open(dbname, opt).unwrap();
                }
            }
        }

        // Final verification: every oracle key must match the DB.
        for (key, expected) in &oracle {
            let actual = db.get(key).map(|b| b.to_vec());
            prop_assert_eq!(
                actual.as_ref(),
                Some(expected),
                "FINAL GET mismatch for key {:?}: db={:?}, oracle={:?}",
                key, actual, Some(expected)
            );
        }

        // Verify DB contains no extra keys beyond the oracle.
        let mut db_keys: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        {
            let mut iter = db.new_iter().unwrap();
            while iter.next() {
                let (k, v) = iter.current().unwrap();
                db_keys.insert(k.to_vec(), v.to_vec());
            }
        }
        prop_assert_eq!(
            &db_keys, &oracle,
            "FULL SCAN mismatch: DB has {} entries, oracle has {}",
            db_keys.len(), oracle.len()
        );
    }
}

// ---------------------------------------------------------------------------
// Snapshot visibility proptest
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn db_snapshot_visibility(
        pre_ops in prop::collection::vec(
            (0..KEY_POOL.len(), prop::collection::vec(any::<u8>(), 0..16)),
            1..30
        ),
        post_ops in prop::collection::vec(
            prop_oneof![
                70 => (0..KEY_POOL.len(), prop::collection::vec(any::<u8>(), 0..16))
                        .prop_map(|x| (x.0, Some(x.1))),
                30 => (0..KEY_POOL.len()).prop_map(|k| (k, None)),
            ],
            1..30
        ),
    ) {
        let env = Arc::new(MemEnv::new());
        let dbname = "snap_test_db";
        let opt = opts_with_env(env.clone());
        let db = DB::open(dbname, opt).unwrap();

        let mut oracle_at_snapshot: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        // Phase 1: pre-snapshot writes.
        for (ki, val) in &pre_ops {
            let key = KEY_POOL[*ki];
            db.put(key, val).unwrap();
            oracle_at_snapshot.insert(key.to_vec(), val.clone());
        }

        // Take snapshot.
        let snap = db.get_snapshot();

        // Phase 2: post-snapshot mutations.
        for (ki, maybe_val) in &post_ops {
            let key = KEY_POOL[*ki];
            match maybe_val {
                Some(val) => {
                    db.put(key, val).unwrap();
                }
                None => {
                    db.delete(key).unwrap();
                }
            }
        }

        // Verify snapshot reads match the oracle at snapshot time.
        for key_bytes in KEY_POOL {
            let key = key_bytes.to_vec();
            let snap_val = db.get_at(&snap, &key)
                .unwrap()
                .map(|b| b.to_vec());
            let oracle_val = oracle_at_snapshot.get(&key).cloned();
            prop_assert_eq!(
                &snap_val, &oracle_val,
                "SNAPSHOT mismatch for key {:?}: db_at_snap={:?}, oracle_at_snap={:?}",
                key, snap_val, oracle_val
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Regression test for Version::get deletion-key mismatch bug.
// ---------------------------------------------------------------------------

/// Regression test: Version::get used to return Ok(None) upon encountering ANY
/// deletion tombstone in an SST file, even if the tombstone's user key did not
/// match the sought key.  This caused get() to report a key as absent when the
/// L0 file contained a deletion for a DIFFERENT key whose internal-key
/// representation sorted immediately after the sought key.
///
/// Root cause: the `else if typ == TypeDeletion` branch in Version::get did not
/// verify that the found key's user key matched the lookup key.
///
/// Fix: added `&& self.user_cmp.cmp(foundkey, ukey) == Ordering::Equal` to the
/// deletion branch so that only a deletion for the SAME user key terminates the
/// search.
#[test]
fn regression_version_get_deletion_key_mismatch() {
    let env = Arc::new(MemEnv::new());
    let opt = Options {
        env: env.clone(),
        write_buffer_size: 1024,
        reuse_logs: false,
        reuse_manifest: false,
        ..Options::default()
    };
    let db = DB::open("regression_del", opt).unwrap();

    let keys: &[&[u8]] = &[
        b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j", b"k", b"l", b"m", b"n", b"o",
        b"p",
    ];

    // Sequence that triggers the bug (from proptest minimization):
    db.put(keys[11], b"val").unwrap(); // put "l"
    db.flush().unwrap();
    let _ = db.compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]));
    db.put(keys[0], b"").unwrap();
    db.put(keys[5], b"").unwrap();
    db.put(keys[0], &[0u8; 27]).unwrap();
    db.put(keys[0], b"").unwrap();
    db.put(keys[0], &[0u8; 11]).unwrap();
    db.delete(keys[12]).unwrap(); // delete "m"
    db.delete(keys[13]).unwrap(); // delete "n"

    // Before the fix, get("l") returned None because the L0 file contained
    // delete("m") and delete("n"); Table::get for key "l" returned the
    // next-larger internal key ("m" deletion), and Version::get treated ANY
    // deletion as authoritative without checking the user key.
    let v = db.get(keys[11]);
    assert_eq!(
        v.as_deref(),
        Some(b"val".as_ref()),
        "get('l') must find the value; a deletion of a different key must not shadow it"
    );

    // Iterator must agree.
    let mut iter = db.new_iter().unwrap();
    let mut found = false;
    while iter.next() {
        let (k, _) = iter.current().unwrap();
        if &*k == b"l" {
            found = true;
        }
    }
    assert!(found, "iterator must find key 'l'");
}
