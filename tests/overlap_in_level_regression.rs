//! Regression test for `Version::overlap_in_level` using the wrong overlap-check variant for
//! level 0.
//!
//! `overlap_in_level` used the binary-search overlap check (only valid for the sorted, disjoint
//! levels > 0) for level 0, whose files may overlap each other and are not sorted by key. As a
//! result, `pick_memtable_output_level` could conclude that a freshly flushed memtable did not
//! overlap level 0 even though an L0 file held an OLDER version of one of its keys, and place the
//! new table at level 1 or 2 -- BELOW the older version. After a compaction moved the older
//! version to level 1, reads (which search shallower levels first) returned the stale value.
//!
//! Fix: swapped the two variants in `Version::overlap_in_level` to mirror C++
//! `SomeFileOverlapsRange(icmp_, level > 0, ...)` (`db/version_set.cc`).
//!
//! Sequence minimized from the `db_model_oracle` proptest.

use std::sync::Arc;

use rusty_leveldb::{DB, MemEnv, Options};

fn opts_with_env(env: Arc<MemEnv>) -> Options {
    Options {
        env,
        // Small write buffer so the run of puts below rotates the memtable, leaving the final
        // put(j) alone in a fresh memtable whose flush triggers pick_memtable_output_level.
        write_buffer_size: 1024,
        reuse_logs: false,
        reuse_manifest: false,
        ..Options::default()
    }
}

#[test]
fn regression_memtable_flush_below_older_l0_version() {
    let env = Arc::new(MemEnv::new());
    let dbname = "overlap_regression_db";

    let opt = opts_with_env(env.clone());
    let mut db = DB::open(dbname, opt).unwrap();

    // Seed an L0 file containing the OLD version of "j" (via WAL replay on reopen).
    db.put(b"a", b"").unwrap();
    db.put(b"j", b"").unwrap();

    drop(db);
    let opt = opts_with_env(env.clone());
    db = DB::open(dbname, opt).unwrap();

    db.delete(b"k").unwrap();

    drop(db);
    let opt = opts_with_env(env.clone());
    db = DB::open(dbname, opt).unwrap();

    // Fill the memtable so it rotates, then write the NEW version of "j" into a fresh memtable.
    db.delete(b"b").unwrap();
    db.put(b"b", b"").unwrap();
    db.put(b"b", b"").unwrap();
    db.put(b"b", &[0u8; 16]).unwrap();
    db.put(b"b", &[0u8; 31]).unwrap();
    db.put(b"f", &[1u8; 23]).unwrap();
    db.put(b"j", &[2u8; 30]).unwrap();

    assert_eq!(
        db.get(b"j").as_deref(),
        Some(&[2u8; 30][..]),
        "pre-compaction get(j) must see the newest value"
    );

    // compact_range flushes the memtable (the buggy placement put its table at level 2, below
    // the L0 file with the old "j") and then compacts L0 into L1.
    let _ = db.compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]));

    assert_eq!(
        db.get(b"j").as_deref(),
        Some(&[2u8; 30][..]),
        "post-compaction get(j) must still see the newest value, not a stale version \
         from a shallower level"
    );

    // The full scan must agree with get().
    let mut iter = db.new_iter().unwrap();
    let mut found = false;
    while iter.next() {
        let (k, v) = iter.current().unwrap();
        if &*k == b"j" {
            assert_eq!(&*v, &[2u8; 30][..], "iterator sees a stale version of j");
            found = true;
        }
    }
    assert!(found, "iterator must find key j");
}
