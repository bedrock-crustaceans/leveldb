//! DB-level iterator behaviour: positioning across the memtable/table merge and read sampling.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rusty_leveldb::env::Env;
use rusty_leveldb::{CompactionMode, LdbIterator, MemEnv, Options, DB};

fn inline_opts(env: Arc<MemEnv>) -> Options {
    Options {
        env,
        create_if_missing: true,
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    }
}

fn current_key(it: &impl LdbIterator) -> Option<Vec<u8>> {
    it.current().map(|(k, _)| k)
}

fn keys(it: &mut impl LdbIterator) -> Vec<Vec<u8>> {
    let mut keys = vec![];
    while let Some((k, _)) = it.next() {
        keys.push(k);
    }
    keys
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

/// Opens a DB holding `a` and `c` in a table and `b` in the memtable, so every merge step crosses
/// between the two sources.
fn split_a_c_table_b_memtable() -> DB {
    let db = DB::open("split", inline_opts(Arc::new(MemEnv::new()))).unwrap();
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

/// Iterating over keys that overlap several files charges read samples (one per ~1MB read on
/// average) against the first overlapping file. Once its seek budget (at least 100 seeks) runs out,
/// the iterator must schedule a compaction itself, without waiting for an unrelated write.
///
/// The compaction is detected by its output table: with no writes, nothing else creates one. The
/// table count is no signal, since the inputs stay on disk while an iterator still pins them.
#[test]
fn read_sampling_schedules_seek_compaction() {
    let env = Arc::new(MemEnv::new());
    let opts = Options {
        env: env.clone(),
        create_if_missing: true,
        compaction_mode: CompactionMode::Background,
        ..Options::default()
    };
    let db = DB::open("sampling", opts).unwrap();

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
    assert_eq!(keys(&mut db.new_iter().unwrap()).len(), 100);
}
