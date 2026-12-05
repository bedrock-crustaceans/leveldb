use leveldb_tokio::compressor::SnappyCompressor;
use leveldb_tokio::{Db, Options};
use rand::distr::{Alphanumeric, SampleString};

const KEY_LEN: usize = 5;
const VAL_LEN: usize = 8;

fn gen_string(n: usize) -> String {
    Alphanumeric
        .sample_string(&mut rand::rng(), n)
        .to_lowercase()
}

async fn write(store: &Db, n: usize) {
    let started = std::time::Instant::now();
    for i in 0..n {
        let (k, v) = (gen_string(KEY_LEN), gen_string(VAL_LEN));

        store.put(k, v).await.unwrap();
        if i % (n / 100) == 0 {
            println!("{}/100 ...", i * 100 / n);
            store.flush().await.unwrap();
        }
    }

    {
        store.flush().await.unwrap();
    }
    println!("write: {:?}", started.elapsed());
}

async fn read(store: &Db, n: usize) -> usize {
    let mut succ = 0;
    let started = std::time::Instant::now();
    for _ in 0..n {
        let k = gen_string(KEY_LEN);

        if store.get(k).await.unwrap().is_some() {
            succ += 1;
        }
    }
    println!("read: {:?}", started.elapsed());
    succ
}

#[tokio::main]
async fn main() {
    let n = 1_000_000;
    let m = 10;
    let path = std::env::temp_dir().join("leveldb-stresstest");
    let mut entries = 0;

    for i in 0..m {
        let opt = Options::default()
            .create_if_missing(true)
            .compressor(SnappyCompressor);
        let store = Db::open(&path, opt).await.unwrap();
        write(&store, n).await;
        entries += n;
        println!("Wrote {} entries ({}/{})", entries, i + 1, m);

        let s = read(&store, n).await;
        println!("Read back {} entries (found {}) ({}/{})", n, s, i + 1, m);
        store.shutdown().await.unwrap();
    }
}
