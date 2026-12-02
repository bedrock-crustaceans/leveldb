use leveldb_tokio::compressor::SnappyCompressor;
use leveldb_tokio::{Db, Options};
use rand::distr::{Alphanumeric, SampleString};

use std::error::Error;

const KEY_LEN: usize = 16;
const VAL_LEN: usize = 48;

fn gen_string(len: usize) -> String {
    Alphanumeric.sample_string(&mut rand::rng(), len)
}

async fn fill_db(store: &Db, entries: usize) -> Result<(), Box<dyn Error>> {
    for i in 0..entries {
        let (k, v) = (gen_string(KEY_LEN), gen_string(VAL_LEN));
        store.put(k, v).await?;

        if i % 100 == 0 {
            store.flush().await?;
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let opt = Options::default()
        .create_if_missing(true)
        .compressor(SnappyCompressor);
    let store = Db::open(std::env::temp_dir().join("leveldb-write-a-lot"), opt)
        .await
        .unwrap();

    fill_db(&store, 32768).await.unwrap();
    store.shutdown().await.unwrap();
}
