//! DB-level iterator behaviour: positioning across the memtable/table merge.

use std::sync::Arc;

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
