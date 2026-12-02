use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options};

const VALUE_SIZE: usize = 10 * 1024;
const TOTAL_SIZE: usize = 10 * 1024 * 1024;
const COUNT: usize = TOTAL_SIZE / VALUE_SIZE;

fn key(i: usize) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

async fn open() -> Db {
    let opt = Options::default()
        .create_if_missing(true)
        .write_buffer_size(200 * 1024)
        .max_file_size(200 * 1024);
    Db::open_with(MemFiles::new(), opt).await.unwrap()
}

async fn size(store: &Db, start: &[u8], limit: &[u8]) -> u64 {
    store
        .approximate_sizes(&[(start, limit)])
        .await
        .unwrap()
        .remove(0)
}

fn mib(bytes: u64) -> f64 {
    f64::from(u32::try_from(bytes).unwrap_or(u32::MAX)) / 1_048_576.0
}

async fn do_reads(store: &Db, n: usize) {
    let value = vec![b'x'; VALUE_SIZE];

    for i in 0..COUNT {
        store.put(key(i), &value).await.unwrap();
    }
    store.flush().await.unwrap();
    store.wait_idle().await.unwrap();

    for i in 0..COUNT {
        store.delete(key(i)).await.unwrap();
    }
    store.flush().await.unwrap();
    store.wait_idle().await.unwrap();

    let initial_size = size(store, &key(0), &key(n)).await;
    let initial_other_size = size(store, &key(n), &key(COUNT)).await;

    let limit_key = key(n);
    let mut read = 0;
    loop {
        assert!(read < 100, "Taking too long to compact");

        let iter = store.cursor().await.unwrap();
        let mut entry = iter.seek_to_first().await.unwrap();
        while let Some((k, _)) = entry {
            if k >= limit_key {
                break;
            }
            entry = iter.advance().await.unwrap();
        }
        drop(iter);
        store.wait_idle().await.unwrap();

        let sz = size(store, &key(0), &key(n)).await;
        eprintln!(
            "iter {:3} => {:.3} MB [other {:.3} MB]",
            read + 1,
            mib(sz),
            mib(size(store, &key(n), &key(COUNT)).await)
        );
        if sz <= initial_size / 10 {
            break;
        }
        read += 1;
    }

    let final_other_size = size(store, &key(n), &key(COUNT)).await;
    assert!(
        final_other_size <= initial_other_size + 1_048_576,
        "other range grew unexpectedly: {final_other_size} > {initial_other_size} + 1MB"
    );
}

#[tokio::test]
async fn read_all() {
    do_reads(&open().await, COUNT).await;
}

#[tokio::test]
async fn read_half() {
    do_reads(&open().await, COUNT / 2).await;
}
