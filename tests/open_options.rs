//! `DB::open` and `repair_db` must accept or cleanly reject any `Options` value: none may panic
//! or leave a database that only fails later.

use std::num::NonZeroU8;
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
fn open_without_filter_policy() {
    assert_usable(Options {
        filter_policy: None,
        ..inline_opts()
    });
}

#[test]
fn open_rejects_unregistered_compressor() {
    let opt = Options {
        compressor: NonZeroU8::new(99),
        ..inline_opts()
    };
    assert!(!opt.compressor_list.contains(NonZeroU8::new(99).unwrap()));
    match DB::open("db", opt) {
        Err(e) => assert_eq!(e.code, StatusCode::InvalidArgument),
        Ok(_) => panic!("open accepted a compressor id missing from compressor_list"),
    }
}

#[test]
fn open_with_compressor_list_without_none() {
    // Id 0 marks uncompressed blocks; it is part of the table format and needs no registration.
    let mut list = CompressorList::new();
    list.set(SnappyCompressor);
    assert_usable(Options {
        compressor: Some(SnappyCompressor::ID),
        compressor_list: Arc::new(list),
        ..inline_opts()
    });
}

#[test]
fn repair_rejects_unregistered_compressor_and_keeps_log() {
    let opt = inline_opts();
    let db = DB::open("db", opt.clone()).unwrap();
    db.put(b"key", b"value").unwrap();
    drop(db);

    let bad = Options {
        compressor: NonZeroU8::new(99),
        ..opt.clone()
    };
    let e = rusty_leveldb::repair_db("db", bad).unwrap_err();
    assert_eq!(e.code, StatusCode::InvalidArgument);

    let db = DB::open("db", opt).unwrap();
    assert_eq!(db.get(b"key").as_deref(), Some(&b"value"[..]));
}

// A caller-supplied info log is a plain `Logger`, built from any `Write`; the database logs to it
// instead of creating a LOG file.
#[test]
fn open_with_custom_info_log() {
    use rusty_leveldb::infolog::Logger;
    use std::io::Write;
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl Write for Buf {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let buf = Buf::default();
    let opt = Options {
        log: Some(Logger::new(buf.clone())),
        ..inline_opts()
    };
    let env = opt.env.clone();
    assert_usable(opt);
    assert!(!buf.0.lock().unwrap().is_empty());
    assert!(!env.exists(std::path::Path::new("db/LOG")).unwrap());
}
