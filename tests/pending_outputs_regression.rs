//! Regression test for the background-compaction "pending outputs" race.
//!
//! Bug: `delete_obsolete_files` computed the live file set from the CURRENT version only. A table
//! file that a compaction (or a memtable flush) was still writing is not yet referenced by any
//! version, so a `delete_obsolete_files` running mid-compaction -- for example the memtable flush
//! that `do_compaction_work` performs while a large compaction is in progress -- would delete and
//! evict the in-flight output file. The compaction then failed with
//! `NotFound ... /NNNNNN.ldb` when it tried to finalize/open that file.
//!
//! C++ LevelDB avoids this with `DBImpl::pending_outputs_`, which seeds the live set in
//! `RemoveObsoleteFiles`. We now mirror that with `VersionSet::pending_outputs`.
//!
//! The race needs real disk-env timing (it never reproduces with `CompactionMode::Inline`), so this
//! test drives a `PosixDiskEnv`-backed DB in a temp directory with a small write buffer and the
//! default background compaction, running an overwrite workload heavy enough to interleave
//! compactions with memtable flushes. Before the fix this panics on essentially every run; after
//! the fix it completes cleanly.

#![cfg(feature = "fs")]

use std::path::PathBuf;

use rusty_leveldb::{CompactionMode, DB, Options, WriteBatch};

// Minimal C++-compatible LCG so key selection matches the db_bench overwrite pattern (random keys
// in [0, num)) that surfaces the race.
struct Random {
    seed: u32,
}
impl Random {
    fn new(s: u32) -> Self {
        let mut seed = s & 0x7fff_ffff;
        if seed == 0 || seed == 2_147_483_647 {
            seed = 1;
        }
        Random { seed }
    }
    fn next(&mut self) -> u32 {
        const M: u32 = 2_147_483_647;
        let product = u64::from(self.seed) * 16807;
        let mut seed = u32::try_from((product >> 31) + (product & u64::from(M))).unwrap();
        if seed > M {
            seed -= M;
        }
        self.seed = seed;
        seed
    }
    fn uniform(&mut self, n: u32) -> u32 {
        self.next() % n
    }
}

fn key_for(k: usize) -> Vec<u8> {
    format!("{k:016}").into_bytes()
}

#[test]
fn overwrite_background_compaction_pending_outputs() {
    let dir = std::env::temp_dir().join(format!(
        "rusty-leveldb-pending-outputs-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let path: PathBuf = dir.clone();
    let _ = std::fs::remove_dir_all(&path);

    let num = 12_000usize;
    let value = vec![b'x'; 100];

    let opt = Options {
        create_if_missing: true,
        // Small write buffer -> frequent L0 flushes -> many compactions interleaving with flushes.
        write_buffer_size: 64 * 1024,
        // The race only manifests under background (async) compaction.
        compaction_mode: CompactionMode::Background,
        ..Options::default()
    };

    let db = DB::open(&path, opt).expect("open db");

    // Fill with random keys, then overwrite all of them in random order -- the db_bench "overwrite"
    // workload that reliably reproduced the panic.
    let mut rnd = Random::new(11);
    let mut i = 0usize;
    while i < num {
        let end = (i + 1000).min(num);
        let mut batch = WriteBatch::default();
        for _ in i..end {
            let k = rnd.uniform(u32::try_from(num).unwrap()) as usize;
            batch.put(&key_for(k), &value);
        }
        db.write(batch, false).expect("fill write");
        i = end;
    }

    let mut rnd = Random::new(9);
    for _ in 0..num {
        let k = rnd.uniform(u32::try_from(num).unwrap()) as usize;
        // Single-entry writes maximize the number of memtable rotations / flushes, which is what
        // interleaves with in-flight compactions.
        db.put(&key_for(k), &value).expect("overwrite put");
    }

    db.flush().expect("flush");
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
}
