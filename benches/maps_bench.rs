//! Compare different implementations of bytestring->bytestring maps (`SkipMap` vs. the standard
//! library's HashMap/BTreeMap). Ported from the old `bencher`-based `src/benches/maps_bench.rs`
//! to `criterion`.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use criterion::{criterion_group, criterion_main, Criterion};
use rand::Rng;

use rusty_leveldb::__internal::SkipMap;
use rusty_leveldb::DefaultCmp;

fn gen_key_val<R: Rng>(gen: &mut R, keylen: usize, vallen: usize) -> (Vec<u8>, Vec<u8>) {
    let mut key = Vec::with_capacity(keylen);
    let mut val = Vec::with_capacity(vallen);

    for _i in 0..keylen {
        key.push(gen.gen_range(b'a'..=b'z'));
    }
    for _i in 0..vallen {
        val.push(gen.gen_range(b'a'..=b'z'));
    }
    (key, val)
}

/// Insert 10 keys (derived from one random key/value pair by bumping the last byte) into `insert`
/// on every iteration -- this mirrors the shape of the original bencher benchmarks.
fn insert_10<F: FnMut(Vec<u8>, Vec<u8>)>(mut insert: F, mut k: Vec<u8>, v: &[u8]) {
    for _ in 0..10 {
        insert(k.clone(), v.to_vec());
        *k.last_mut().unwrap() = k.last().unwrap().wrapping_add(1);
    }
}

fn bench_gen_key_val(c: &mut Criterion) {
    let mut gen = rand::thread_rng();
    c.bench_function("gen_key_val", |b| {
        b.iter(|| {
            let (k, _v) = gen_key_val(&mut gen, 10, 10);
            criterion::black_box(k.len());
        });
    });
}

fn bench_skipmap_insert(c: &mut Criterion) {
    let mut gen = rand::thread_rng();
    let skm = SkipMap::new(Arc::new(DefaultCmp));

    c.bench_function("skipmap_insert_10", |b| {
        b.iter(|| {
            let (k, v) = gen_key_val(&mut gen, 10, 10);
            insert_10(
                |k, v| {
                    let _ = skm.insert(k, v);
                },
                k,
                &v,
            );
        });
    });
}

fn bench_hashmap_insert(c: &mut Criterion) {
    let mut gen = rand::thread_rng();
    let mut hm = HashMap::new();

    c.bench_function("hashmap_insert_10", |b| {
        b.iter(|| {
            let (k, v) = gen_key_val(&mut gen, 10, 10);
            insert_10(
                |k, v| {
                    hm.insert(k, v);
                },
                k,
                &v,
            );
        });
    });
}

fn bench_btree_insert(c: &mut Criterion) {
    let mut gen = rand::thread_rng();
    let mut btm = BTreeMap::new();

    c.bench_function("btreemap_insert_10", |b| {
        b.iter(|| {
            let (k, v) = gen_key_val(&mut gen, 10, 10);
            insert_10(
                |k, v| {
                    btm.insert(k, v);
                },
                k,
                &v,
            );
        });
    });
}

/// Compare `SkipMap` vs. `HashMap` vs. `BTreeMap` lookups on a pre-populated map of `N` entries.
fn bench_lookup(c: &mut Criterion) {
    const N: usize = 10_000;
    let mut gen = rand::thread_rng();

    let skm = SkipMap::new(Arc::new(DefaultCmp));
    let mut hm = HashMap::new();
    let mut btm = BTreeMap::new();
    let mut keys = Vec::with_capacity(N);

    for _ in 0..N {
        let (k, v) = gen_key_val(&mut gen, 10, 10);
        let _ = skm.insert(k.clone(), v.clone());
        hm.insert(k.clone(), v.clone());
        btm.insert(k.clone(), v.clone());
        keys.push(k);
    }

    let mut group = c.benchmark_group("lookup_10000");
    group.bench_function("skipmap", |b| {
        let mut i = 0;
        b.iter(|| {
            let k = &keys[i % keys.len()];
            criterion::black_box(skm.contains(k));
            i += 1;
        });
    });
    group.bench_function("hashmap", |b| {
        let mut i = 0;
        b.iter(|| {
            let k = &keys[i % keys.len()];
            criterion::black_box(hm.get(k));
            i += 1;
        });
    });
    group.bench_function("btreemap", |b| {
        let mut i = 0;
        b.iter(|| {
            let k = &keys[i % keys.len()];
            criterion::black_box(btm.get(k));
            i += 1;
        });
    });
    group.finish();
}

criterion_group!(
    basic,
    bench_gen_key_val,
    bench_skipmap_insert,
    bench_hashmap_insert,
    bench_btree_insert,
    bench_lookup,
);
criterion_main!(basic);
