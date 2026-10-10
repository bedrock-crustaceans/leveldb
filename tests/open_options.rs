//! `DB::open` and `repair_db` must accept or cleanly reject any `Options` value: none may panic
//! or leave a database that only fails later.

use std::sync::Arc;

use rusty_leveldb::{CompactionMode, MemEnv, Options, DB};

fn inline_opts() -> Options {
    Options {
        env: Arc::new(MemEnv::new()),
        compaction_mode: CompactionMode::Inline,
        ..Options::default()
    }
}

/// Opens a database with `opt`, then writes, flushes and reads back a key.
fn assert_usable(opt: Options) {
    let db = DB::open("db", opt).unwrap();
    db.put(b"key", b"value").unwrap();
    db.flush().unwrap();
    assert_eq!(db.get(b"key").as_deref(), Some(&b"value"[..]));
}

#[test]
fn open_with_max_open_files_below_reserved_count() {
    assert_usable(Options {
        max_open_files: 5,
        ..inline_opts()
    });
}

#[test]
fn open_with_max_open_files_equal_to_reserved_count() {
    assert_usable(Options {
        max_open_files: 10,
        ..inline_opts()
    });
}

#[test]
fn open_with_zero_block_restart_interval() {
    let db = DB::open(
        "db",
        Options {
            block_restart_interval: 0,
            ..inline_opts()
        },
    )
    .unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    db.flush().unwrap();
    assert_eq!(db.get(b"a").as_deref(), Some(&b"1"[..]));
    assert_eq!(db.get(b"b").as_deref(), Some(&b"2"[..]));
}

#[test]
fn repair_with_zero_block_restart_interval() {
    let opt = inline_opts();
    let db = DB::open("db", opt.clone()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    drop(db);

    // Repair turns the two-entry log into a table, which is built with these options.
    let repair_opt = Options {
        block_restart_interval: 0,
        ..opt.clone()
    };
    rusty_leveldb::repair_db("db", repair_opt).unwrap();

    let db = DB::open("db", opt).unwrap();
    assert_eq!(db.get(b"a").as_deref(), Some(&b"1"[..]));
    assert_eq!(db.get(b"b").as_deref(), Some(&b"2"[..]));
}

#[test]
fn open_with_zero_byte_block_cache() {
    assert_usable(Options {
        block_cache_capacity_bytes: 0,
        ..inline_opts()
    });
}
