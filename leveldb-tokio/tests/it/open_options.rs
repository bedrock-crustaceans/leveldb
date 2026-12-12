use leveldb_tokio::compressor::SnappyCompressor;
use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, ErrorKind, Options};

fn mem_opts() -> Options {
    Options::default().create_if_missing(true)
}

async fn assert_usable(opt: Options) {
    let store = Db::open_with(MemFiles::new(), opt).await.unwrap();
    store.put(b"key", b"value").await.unwrap();
    store.flush().await.unwrap();
    assert_eq!(
        store.get(b"key").await.unwrap().as_deref(),
        Some(&b"value"[..])
    );
}

#[tokio::test]
async fn open_with_max_open_files_below_reserved_count() {
    assert_usable(mem_opts().max_open_files(5)).await;
}

#[tokio::test]
async fn open_with_max_open_files_equal_to_reserved_count() {
    assert_usable(mem_opts().max_open_files(10)).await;
}

#[tokio::test]
async fn open_with_zero_block_restart_interval() {
    let store = Db::open_with(MemFiles::new(), mem_opts().block_restart_interval(0))
        .await
        .unwrap();
    store.put(b"a", b"1").await.unwrap();
    store.put(b"b", b"2").await.unwrap();
    store.flush().await.unwrap();
    assert_eq!(store.get(b"a").await.unwrap().as_deref(), Some(&b"1"[..]));
    assert_eq!(store.get(b"b").await.unwrap().as_deref(), Some(&b"2"[..]));
}

#[tokio::test]
async fn open_with_zero_byte_block_cache() {
    assert_usable(mem_opts().block_cache_capacity(0)).await;
}

#[tokio::test]
async fn open_without_filter_policy() {
    assert_usable(mem_opts().no_filter()).await;
}

#[tokio::test]
async fn open_with_snappy_compressor() {
    assert_usable(mem_opts().compressor(SnappyCompressor)).await;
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
