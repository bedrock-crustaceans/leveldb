use crate::support::common::create;
use leveldb_tokio::compressor::SnappyCompressor;
use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, ErrorKind, Options};

#[tokio::test]
async fn unusual_options_still_open_a_usable_database() {
    let cases = [
        (
            "max_open_files below the reserved count",
            create().max_open_files(5),
        ),
        (
            "max_open_files at the reserved count",
            create().max_open_files(10),
        ),
        (
            "zero block restart interval",
            create().block_restart_interval(0),
        ),
        ("zero byte block cache", create().block_cache_capacity(0)),
        ("no filter policy", create().no_filter()),
        ("snappy compressor", create().compressor(SnappyCompressor)),
    ];
    for (name, opt) in cases {
        let store = Db::open_with(MemFiles::new(), opt).await.unwrap();
        store.put(b"a", b"1").await.unwrap();
        store.put(b"b", b"2").await.unwrap();
        store.flush().await.unwrap();
        for (key, value) in [(b"a", b"1"), (b"b", b"2")] {
            assert_eq!(
                store.get(key).await.unwrap().as_deref(),
                Some(&value[..]),
                "{name}"
            );
        }
    }
}

#[tokio::test]
async fn create_if_missing_defaults_to_false_except_in_memory() {
    let Err(e) = Db::open_with(MemFiles::new(), Options::default()).await else {
        panic!("opening a missing database must fail by default");
    };
    assert_eq!(e.kind(), ErrorKind::InvalidArgument, "{e:?}");
    let store = Db::open_in_memory(Options::default()).await.unwrap();
    store.put(b"key", b"value").await.unwrap();
}
