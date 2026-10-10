//! Regression test for the reader-pinned-version file-deletion race.
//!
//! Bug: `delete_obsolete_files` computed the live table-file set from `VersionSet::live_files`,
//! which walked only the CURRENT version (plus `pending_outputs`). But a reader -- a long-lived
//! `DBIterator`, a get in flight, or a snapshot-in-use -- may still reference an OLDER version.
//! Holding that version kept the Version *object* alive but nothing kept its FILES alive: once a
//! compaction installed a new current version, `delete_obsolete_files` deleted sstables still
//! referenced by the reader-pinned old version. A long-lived iterator then hit `NotFound` (or read
//! a reused file number) mid-iteration.
//!
//! Fix: mirror C++ LevelDB's `VersionSet::AddLiveFiles`, which walks EVERY live version
//! (`dummy_versions_`), not just current. `VersionSet` now keeps a `Weak` registry of all installed
//! versions, and `DBIterator` holds a strong reference to the version it was built from (the analog
//! of C++ `current->Ref()` in `NewInternalIterator`). `live_files` unions the files of every
//! still-live version, so an iterator's tables are never deleted while it is alive.
//!
//! This test drives a `PosixDiskEnv`-backed DB with `CompactionMode::Inline` so compaction timing is
//! fully deterministic (no background thread, no sleeps): we create an iterator, advance it partway
//! to pin the old version, then overwrite every key and force full-range compactions -- which run
//! `delete_obsolete_files` -- and finally drain the iterator, asserting every key/value from the
//! iterator's snapshot is still readable and correct.

#![cfg(feature = "fs")]

use std::collections::BTreeMap;
use std::path::PathBuf;

use rusty_leveldb::{CompactionMode, DB, Options};

fn key_for(k: usize) -> Vec<u8> {
    format!("key{k:012}").into_bytes()
}

#[test]
fn iterator_pinned_version_survives_compaction() {
    let dir: PathBuf = std::env::temp_dir().join(format!(
        "rusty-leveldb-reader-pinned-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let num = 4_000usize;
    let v1 = vec![b'a'; 100];

    let opt = Options {
        create_if_missing: true,
        // Small write buffer -> frequent L0 flushes -> multiple L0/L1 tables.
        write_buffer_size: 32 * 1024,
        // Small output tables so compaction produces MANY sstables per level. This is essential:
        // the iterator opens tables lazily one at a time and drops each before opening the next, so
        // only with several tables does draining after compaction actually re-open a table that was
        // deleted while the iterator was pinned partway through.
        max_file_size: 16 * 1024,
        // Deterministic: no background thread, compaction runs inline on the calling thread.
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    };

    let db = DB::open(&dir, opt).expect("open db");

    // Fill with the v1 value under known keys, creating several sstables across L0/L1.
    for i in 0..num {
        db.put(&key_for(i), &v1).expect("put v1");
    }
    // Force an initial compaction so there are real on-disk tables in a settled version.
    db.compact_range(Some(&key_for(0)), Some(&key_for(num)))
        .expect("initial compact");

    // Expected view: the iterator captures a snapshot at creation, so it must yield exactly the v1
    // values regardless of later overwrites.
    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for i in 0..num {
        expected.insert(key_for(i), v1.clone());
    }

    // Create the iterator and advance it partway. This pins the version it was built from.
    let mut iter = db.new_iter().expect("new_iter");
    let mut collected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for _ in 0..(num / 4) {
        if !iter.next() {
            break;
        }
        let (k, v) = iter.current().expect("current");
        collected.insert(k, v);
    }
    assert!(
        !collected.is_empty(),
        "iterator should have yielded entries"
    );

    // Now overwrite every key with a different value and force repeated full-range compactions.
    // This supersedes all of the original sstables and runs delete_obsolete_files, which -- without
    // the fix -- deletes the tables the iterator still references.
    let v2 = vec![b'b'; 100];
    for round in 0..3 {
        for i in 0..num {
            db.put(&key_for(i), &v2).expect("put v2");
        }
        db.compact_range(Some(&key_for(0)), Some(&key_for(num)))
            .unwrap_or_else(|e| panic!("compact round {round} failed: {e}"));
    }

    // Drain the rest of the iterator. Without the fix, advance()/current() reads a now-deleted
    // sstable and the iteration ends early or errors; with the fix every original entry is intact.
    while iter.next() {
        let (k, v) = iter.current().expect("current after compaction");
        collected.insert(k, v);
    }

    assert_eq!(
        collected.len(),
        expected.len(),
        "iterator lost entries after its pinned version's files were compacted away"
    );
    assert_eq!(
        collected, expected,
        "iterator returned wrong values after compaction of its pinned version"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
