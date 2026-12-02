use leveldb_tokio::compressor::{DEFAULT_ZLIB_LEVEL, RawDeflateCompressor, ZlibCompressor};
use leveldb_tokio::{Db, Options};

#[must_use]
pub fn mcpe_options(compression_level: u8) -> Options {
    // Mojang create a custom [compressor list](https://github.com/reedacartwright/rbedrock/blob/fb32a899da4e15c1aaa0d6de2b459e914e183516/src/leveldb-mcpe/include/leveldb/options.h#L123)
    // Sample config for compressor list can be find in [here](https://github.com/reedacartwright/rbedrock/blob/fb32a899da4e15c1aaa0d6de2b459e914e183516/src/leveldb-mcpe/mcpe_sample_setup.cpp#L24-L28)
    //
    // Their compression id can be find in [here](https://github.com/reedacartwright/rbedrock/blob/fb32a899da4e15c1aaa0d6de2b459e914e183516/src/leveldb-mcpe/include/leveldb/zlib_compressor.h#L38)
    // and [here](https://github.com/reedacartwright/rbedrock/blob/fb32a899da4e15c1aaa0d6de2b459e914e183516/src/leveldb-mcpe/include/leveldb/zlib_compressor.h#L48)
    //
    // Compression id will be use in [here](https://github.com/reedacartwright/rbedrock/blob/fb32a899da4e15c1aaa0d6de2b459e914e183516/src/leveldb-mcpe/table/format.cc#L125-L150)
    //
    // `compressor` registers the codec and selects it for new blocks. Each block is read with the
    // compressor its stored id names, so every id a world may contain must stay registered.
    // Id 0 needs no registration: unless compression shrinks a block by at least 1/8
    // (`compressed < raw - raw/8`), both Mojang and this library store it raw, and the library
    // always reads id 0 as uncompressed. [Mojang's implementation](https://github.com/reedacartwright/rbedrock/blob/fb32a899da4e15c1aaa0d6de2b459e914e183516/src/leveldb-mcpe/table/table_builder.cc#L155-L165)
    Options::default()
        .register_compressor(ZlibCompressor::new(compression_level))
        .compressor(RawDeflateCompressor::new(compression_level))
}

/// Name of the demo world's db folder, created under the system temp directory.
const DB_DIR: &str = "leveldb-mcpe_db";

/// Mojang use zlib's default level for world compression
const COMPRESSION_LEVEL: u8 = DEFAULT_ZLIB_LEVEL;

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

async fn count_entries(store: &Db) -> (usize, u64) {
    let mut count = 0;
    let mut bytes = 0;
    let mut entries = store.iter();
    while let Some(entry) = entries.next().await {
        let (key, value) = entry.unwrap();
        count += 1;
        bytes += (key.len() + value.len()) as u64;
    }
    (count, bytes)
}

async fn check_world(world_db: &std::path::Path) {
    let copy = std::env::temp_dir().join("leveldb-mcpe_world_copy");
    let _ = std::fs::remove_dir_all(&copy);
    copy_dir(world_db, &copy);
    let open = || async {
        Db::open(&copy, mcpe_options(COMPRESSION_LEVEL))
            .await
            .unwrap()
    };
    let store = open().await;
    let before = count_entries(&store).await;
    println!("entries {} bytes {}", before.0, before.1);
    let started = std::time::Instant::now();
    store.compact_range(None, None).await.unwrap();
    println!("compaction took {:.1} s", started.elapsed().as_secs_f64());
    let after = count_entries(&store).await;
    assert_eq!(before, after);
    store.shutdown().await.unwrap();
    let store = open().await;
    assert_eq!(count_entries(&store).await, before);
    println!("ok after compaction and reopen");
    store.shutdown().await.unwrap();
    let _ = std::fs::remove_dir_all(&copy);
}

#[tokio::main]
async fn main() {
    if let Some(world_db) = std::env::args().nth(1) {
        check_world(std::path::Path::new(&world_db)).await;
        return;
    }
    let opt = mcpe_options(COMPRESSION_LEVEL).create_if_missing(true);
    let store = Db::open(std::env::temp_dir().join(DB_DIR), opt)
        .await
        .unwrap();
    store
        .put(b"~local_player", b"NBT data goes here")
        .await
        .unwrap();
    let value = store.get(b"~local_player").await.unwrap().unwrap();
    assert_eq!(value, b"NBT data goes here");
    store.shutdown().await.unwrap();
}
