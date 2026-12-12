use std::hint::black_box;
use std::sync::LazyLock;

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, RngExt, SeedableRng};
use tokio::runtime::Runtime;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options, WriteBatch};

static RUNTIME: LazyLock<Runtime> =
    LazyLock::new(|| Runtime::new().expect("start the tokio runtime"));

const ROWS: usize = 2_000;
const BATCH_LEN: usize = 1_000;
const READ_COUNT: usize = 5_000;
const VALUE_LEN: usize = 100;

fn bench_key(i: usize) -> Vec<u8> {
    format!("{i:0>16}").into_bytes()
}

fn random_value(rng: &mut impl Rng, len: usize) -> Vec<u8> {
    (0..len).map(|_| rng.random()).collect()
}

fn outside_runtime<T: Send>(future: impl Future<Output = T> + Send) -> T {
    std::thread::scope(|scope| {
        scope
            .spawn(|| RUNTIME.block_on(future))
            .join()
            .expect("the setup panicked")
    })
}

fn fresh_store() -> Db {
    outside_runtime(open_store())
}

async fn open_store() -> Db {
    Db::open_with(MemFiles::new(), Options::default().create_if_missing(true))
        .await
        .expect("open in-memory store")
}

fn filled_store(n: usize) -> Db {
    outside_runtime(fill(n))
}

async fn fill(n: usize) -> Db {
    let store = open_store().await;
    let mut rng = StdRng::seed_from_u64(42);
    for i in 0..n {
        store
            .put(bench_key(i), random_value(&mut rng, VALUE_LEN))
            .await
            .expect("put");
    }
    store.flush().await.expect("flush");
    store.wait_idle().await.expect("wait idle");
    store
}

fn put_sequential(c: &mut Criterion) {
    c.bench_function("put_sequential", |b| {
        b.to_async(&*RUNTIME).iter_batched(
            fresh_store,
            |store| async move {
                let mut rng = StdRng::seed_from_u64(0x7);
                for i in 0..ROWS {
                    store
                        .put(bench_key(i), random_value(&mut rng, VALUE_LEN))
                        .await
                        .expect("put");
                }
                black_box(&store);
            },
            BatchSize::LargeInput,
        );
    });
}

fn put_random(c: &mut Criterion) {
    let mut order: Vec<usize> = (0..ROWS).collect();
    order.shuffle(&mut StdRng::seed_from_u64(11));
    let order = &order;

    c.bench_function("put_random", |b| {
        b.to_async(&*RUNTIME).iter_batched(
            fresh_store,
            |store| async move {
                let mut rng = StdRng::seed_from_u64(0x7);
                for &i in order {
                    store
                        .put(bench_key(i), random_value(&mut rng, VALUE_LEN))
                        .await
                        .expect("put");
                }
                black_box(&store);
            },
            BatchSize::LargeInput,
        );
    });
}

fn write_batch(c: &mut Criterion) {
    c.bench_function("write_batch", |b| {
        b.to_async(&*RUNTIME).iter_batched(
            fresh_store,
            |store| async move {
                let mut rng = StdRng::seed_from_u64(0x7);
                for start in (0..ROWS).step_by(BATCH_LEN) {
                    let mut batch = WriteBatch::new();
                    for i in start..(start + BATCH_LEN).min(ROWS) {
                        batch.put(&bench_key(i), &random_value(&mut rng, VALUE_LEN));
                    }
                    store.write(batch).await.expect("write batch");
                }
                black_box(&store);
            },
            BatchSize::LargeInput,
        );
    });
}

fn delete_sequential(c: &mut Criterion) {
    c.bench_function("delete_sequential", |b| {
        b.to_async(&*RUNTIME).iter_batched(
            || filled_store(ROWS),
            |store| async move {
                for i in 0..ROWS {
                    store.delete(bench_key(i)).await.expect("delete");
                }
                black_box(&store);
            },
            BatchSize::LargeInput,
        );
    });
}

fn get_random(c: &mut Criterion) {
    let store = filled_store(READ_COUNT);
    let mut order: Vec<usize> = (0..READ_COUNT).collect();
    order.shuffle(&mut StdRng::seed_from_u64(13));
    let keys: Vec<Vec<u8>> = order.into_iter().take(ROWS).map(bench_key).collect();

    c.bench_function("get_random", |b| {
        b.to_async(&*RUNTIME).iter(|| async {
            for key in &keys {
                black_box(store.get(key).await.expect("get").expect("present"));
            }
        });
    });
}

fn get_missing(c: &mut Criterion) {
    let store = filled_store(READ_COUNT);
    let keys: Vec<Vec<u8>> = (0..ROWS)
        .map(|i| format!("{i:016}.").into_bytes())
        .collect();

    c.bench_function("get_missing", |b| {
        b.to_async(&*RUNTIME).iter(|| async {
            for key in &keys {
                assert!(store.get(key).await.expect("get").is_none());
            }
        });
    });
}

fn get_memtable(c: &mut Criterion) {
    let store = fresh_store();
    let mut rng = StdRng::seed_from_u64(42);
    for i in 0..ROWS {
        RUNTIME
            .block_on(store.put(bench_key(i), random_value(&mut rng, VALUE_LEN)))
            .expect("put");
    }
    let keys: Vec<Vec<u8>> = (0..ROWS).map(bench_key).collect();

    c.bench_function("get_memtable", |b| {
        b.to_async(&*RUNTIME).iter(|| async {
            for key in &keys {
                black_box(store.get(key).await.expect("get").expect("present"));
            }
        });
    });
}

fn iterate_forward(c: &mut Criterion) {
    let store = filled_store(READ_COUNT);

    c.bench_function("iterate_forward", |b| {
        b.to_async(&*RUNTIME).iter(|| async {
            let iter = store.cursor().await.expect("iterator");
            let mut count = 0;
            let mut entry = iter.seek_to_first().await.expect("seek");
            while let Some(kv) = entry {
                black_box(&kv);
                count += 1;
                entry = iter.advance().await.expect("next");
            }
            assert_eq!(count, READ_COUNT);
        });
    });
}

fn iterate_backward(c: &mut Criterion) {
    let store = filled_store(READ_COUNT);

    c.bench_function("iterate_backward", |b| {
        b.to_async(&*RUNTIME).iter(|| async {
            let iter = store.cursor().await.expect("iterator");
            let mut count = 0;
            let mut entry = iter.seek_to_last().await.expect("seek");
            while let Some(kv) = entry {
                black_box(&kv);
                count += 1;
                entry = iter.prev().await.expect("prev");
            }
            assert_eq!(count, READ_COUNT);
        });
    });
}

fn seek_random(c: &mut Criterion) {
    let store = filled_store(READ_COUNT);
    let mut order: Vec<usize> = (0..READ_COUNT).collect();
    order.shuffle(&mut StdRng::seed_from_u64(17));
    let keys: Vec<Vec<u8>> = order.into_iter().take(ROWS).map(bench_key).collect();

    c.bench_function("seek_random", |b| {
        let iter = RUNTIME.block_on(store.cursor()).expect("iterator");
        b.to_async(&*RUNTIME).iter(|| async {
            for key in &keys {
                black_box(iter.seek(key).await.expect("seek"));
            }
        });
    });
}

criterion_group!(
    benches,
    put_sequential,
    put_random,
    write_batch,
    delete_sequential,
    get_random,
    get_missing,
    get_memtable,
    iterate_forward,
    iterate_backward,
    seek_random,
);
criterion_main!(benches);
