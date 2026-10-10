//! `DB::open` and `repair_db` must accept or cleanly reject any `Options` value: none may panic
//! or leave a database that only fails later.

use std::sync::Arc;

use rusty_leveldb::compressor::SnappyCompressor;
use rusty_leveldb::{
    CompactionMode, CompressorId, CompressorList, MemEnv, Options, StatusCode, DB,
};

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

#[test]
fn open_rejects_unregistered_compressor() {
    let opt = Options {
        compressor: 99,
        ..inline_opts()
    };
    assert!(!opt.compressor_list.is_set(99));
    match DB::open("db", opt) {
        Err(e) => assert_eq!(e.code, StatusCode::InvalidArgument),
        Ok(_) => panic!("open accepted a compressor id missing from compressor_list"),
    }
}

#[test]
fn open_rejects_compressor_list_without_none() {
    // Blocks that do not compress well are stored raw under id 0, so id 0 must be decodable.
    let mut list = CompressorList::new();
    list.set(SnappyCompressor);
    let opt = Options {
        compressor: SnappyCompressor::ID,
        compressor_list: Arc::new(list),
        ..inline_opts()
    };
    match DB::open("db", opt) {
        Err(e) => assert_eq!(e.code, StatusCode::InvalidArgument),
        Ok(_) => panic!("open accepted a compressor_list without NoneCompressor"),
    }
}

#[test]
fn repair_rejects_unregistered_compressor_and_keeps_log() {
    let opt = inline_opts();
    let db = DB::open("db", opt.clone()).unwrap();
    db.put(b"key", b"value").unwrap();
    drop(db);

    let bad = Options {
        compressor: 99,
        ..opt.clone()
    };
    let e = rusty_leveldb::repair_db("db", bad).unwrap_err();
    assert_eq!(e.code, StatusCode::InvalidArgument);

    let db = DB::open("db", opt).unwrap();
    assert_eq!(db.get(b"key").as_deref(), Some(&b"value"[..]));
}
