//! Port of (the core of) upstream C++ LevelDB's `benchmarks/db_bench.cc` to criterion.
//!
//! Notes on scope / deviations from the C++ original:
//!  - The C++ default is `FLAGS_num = 1_000_000` keys. Criterion re-runs the measured closure many
//!    times per benchmark (to get a stable statistical estimate), so running a million ops per
//!    *iteration* would make the suite take hours. Instead we use much smaller working sets (a few
//!    thousand keys, `N` below) -- enough to exercise memtable + sstable code paths without a
//!    multi-hour `cargo bench`. See the `N`/`READ_N` constants for exact sizes and reasoning.
//!  - All benchmarks use the in-memory `Env` (`rusty_leveldb::in_memory()`) rather than the real
//!    disk `PosixDiskEnv`. We're benchmarking the library's own logic (memtable, skiplist,
//!    sstable/block encoding, compaction bookkeeping), not disk I/O variance, so keeping the Env
//!    in-memory makes results far more stable and reproducible across machines/CI.
//!  - `compact` doesn't fit criterion's repeated-sampling model well (it's normally a one-shot,
//!    whole-database operation). It is intentionally omitted; `fillrandom`/`overwrite` and the read
//!    benchmarks already exercise the compaction-adjacent code paths (memtable flush to L0, etc.)
//!    through normal operation. `fillsync`, `seekordered`, `readwhilewriting`, `crc32c`,
//!    `snappycomp`/`snappyuncomp`/`zstdcomp`/`zstduncomp`, `open`, `stats`, `sstables`, and
//!    `heapprofile` are also omitted: they either measure things outside this crate (compression
//!    codec throughput, which the `zstd`/`snap` crates already benchmark upstream) or are
//!    diagnostic/reporting utilities rather than core read/write paths.
//!  - Key format matches upstream: 16-byte keys formatted as `"%016d"`. Values are 100 bytes,
//!    except `fill100k` which uses 100_000-byte values (scaled down count-wise, same as upstream
//!    scales `num_` down for that case). Values are filled with a simple deterministic
//!    pseudo-random byte sequence (seeded RNG) rather than a compressible-string generator --
//!    good enough to avoid measuring memcpy of all-zero pages, without pulling in extra
//!    complexity.

use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

use rusty_leveldb::{in_memory, LdbIterator, WriteBatch, DB};

/// Number of keys used for the write benchmarks (fillseq/fillrandom/fillbatch/overwrite/delete*).
/// Small enough to keep `cargo bench` runtime sane (criterion repeats each benchmark ~100 times by
/// default), large enough to touch memtable rotation and sstable flush at least once given the
/// default 4 MiB write_buffer_size.
const N: usize = 2_000;

/// Entries per batch for `fillbatch`, matching upstream's `FLAGS_entries_per_batch = 1000`.
const BATCH_SIZE: usize = 1_000;

/// Number of large (100_000-byte) values for `fill100k`. Upstream divides `num_` by 1000 for this
/// case; we use a small fixed count for the same reason (100_000-byte values are 1000x the normal
/// value size).
const N_100K: usize = 20;

/// Normal value size in bytes (matches upstream `FLAGS_value_size = 100`).
const VALUE_SIZE: usize = 100;

/// Number of keys pre-filled once (outside the measured section) for the read-only benchmarks
/// (readseq/readreverse/readrandom/readmissing/readhot/seekrandom).
const READ_N: usize = 5_000;

fn key_for(i: usize) -> Vec<u8> {
    format!("{:016}", i).into_bytes()
}

fn gen_value(rng: &mut impl Rng, len: usize) -> Vec<u8> {
    (0..len).map(|_| rng.gen()).collect()
}

fn fresh_db() -> DB {
    // A fresh `in_memory()` Options carries its own brand-new MemEnv, so distinct DB instances
    // never see each other's files even when opened under the same name.
    DB::open("bench", in_memory()).expect("open in-memory db")
}

/// Pre-fill a fresh in-memory DB with `n` sequential keys of `value_size` bytes each. Used as
/// `iter_batched`/one-time setup for benchmarks that need existing data (overwrite, deletes,
/// reads).
fn filled_db(n: usize, value_size: usize) -> DB {
    let db = fresh_db();
    let mut rng = StdRng::seed_from_u64(42);
    for i in 0..n {
        let v = gen_value(&mut rng, value_size);
        db.put(&key_for(i), &v).expect("put");
    }
    db.flush().expect("flush");
    db
}

// ---- Write benchmarks ----

fn fillseq(c: &mut Criterion) {
    c.bench_function("fillseq", |b| {
        b.iter_batched(
            fresh_db,
            |db| {
                let mut rng = StdRng::seed_from_u64(7);
                for i in 0..N {
                    let v = gen_value(&mut rng, VALUE_SIZE);
                    db.put(&key_for(i), &v).expect("put");
                }
                criterion::black_box(&db);
            },
            BatchSize::LargeInput,
        )
    });
}

fn fillrandom(c: &mut Criterion) {
    let mut order: Vec<usize> = (0..N).collect();
    let mut shuffle_rng = StdRng::seed_from_u64(11);
    order.shuffle(&mut shuffle_rng);

    c.bench_function("fillrandom", |b| {
        b.iter_batched(
            fresh_db,
            |db| {
                let mut rng = StdRng::seed_from_u64(7);
                for &i in &order {
                    let v = gen_value(&mut rng, VALUE_SIZE);
                    db.put(&key_for(i), &v).expect("put");
                }
                criterion::black_box(&db);
            },
            BatchSize::LargeInput,
        )
    });
}

fn fillbatch(c: &mut Criterion) {
    c.bench_function("fillbatch", |b| {
        b.iter_batched(
            fresh_db,
            |db| {
                let mut rng = StdRng::seed_from_u64(7);
                let mut i = 0;
                while i < N {
                    let mut batch = WriteBatch::default();
                    let end = (i + BATCH_SIZE).min(N);
                    for k in i..end {
                        let v = gen_value(&mut rng, VALUE_SIZE);
                        batch.put(&key_for(k), &v);
                    }
                    db.write(batch, false).expect("write batch");
                    i = end;
                }
                criterion::black_box(&db);
            },
            BatchSize::LargeInput,
        )
    });
}

fn fill100k(c: &mut Criterion) {
    c.bench_function("fill100k", |b| {
        b.iter_batched(
            fresh_db,
            |db| {
                let mut rng = StdRng::seed_from_u64(7);
                for i in 0..N_100K {
                    let v = gen_value(&mut rng, 100_000);
                    db.put(&key_for(i), &v).expect("put");
                }
                criterion::black_box(&db);
            },
            BatchSize::LargeInput,
        )
    });
}

fn overwrite(c: &mut Criterion) {
    let mut order: Vec<usize> = (0..N).collect();
    let mut shuffle_rng = StdRng::seed_from_u64(13);
    order.shuffle(&mut shuffle_rng);

    c.bench_function("overwrite", |b| {
        b.iter_batched(
            || filled_db(N, VALUE_SIZE),
            |db| {
                let mut rng = StdRng::seed_from_u64(9);
                for &i in &order {
                    let v = gen_value(&mut rng, VALUE_SIZE);
                    db.put(&key_for(i), &v).expect("put");
                }
                criterion::black_box(&db);
            },
            BatchSize::LargeInput,
        )
    });
}

// ---- Delete benchmarks ----

fn deleteseq(c: &mut Criterion) {
    c.bench_function("deleteseq", |b| {
        b.iter_batched(
            || filled_db(N, VALUE_SIZE),
            |db| {
                for i in 0..N {
                    db.delete(&key_for(i)).expect("delete");
                }
                criterion::black_box(&db);
            },
            BatchSize::LargeInput,
        )
    });
}

fn deleterandom(c: &mut Criterion) {
    let mut order: Vec<usize> = (0..N).collect();
    let mut shuffle_rng = StdRng::seed_from_u64(17);
    order.shuffle(&mut shuffle_rng);

    c.bench_function("deleterandom", |b| {
        b.iter_batched(
            || filled_db(N, VALUE_SIZE),
            |db| {
                for &i in &order {
                    db.delete(&key_for(i)).expect("delete");
                }
                criterion::black_box(&db);
            },
            BatchSize::LargeInput,
        )
    });
}

// ---- Read benchmarks ----
//
// These share a single pre-filled DB, built once (not per-iteration): reads don't mutate the
// keyspace we care about, so re-filling per iteration would just be wasted, measured-adjacent
// setup cost. `iter_batched` setup closures below are cheap (pick a random index) rather than
// rebuilding the DB.

fn readseq(c: &mut Criterion) {
    let db = filled_db(READ_N, VALUE_SIZE);
    c.bench_function("readseq", |b| {
        b.iter(|| {
            let mut it = db.new_iter().expect("new_iter");
            let mut bytes = 0usize;
            while it.advance() {
                if let Some((k, v)) = it.current() {
                    bytes += k.len() + v.len();
                }
            }
            criterion::black_box(bytes);
        })
    });
}

fn readreverse(c: &mut Criterion) {
    let db = filled_db(READ_N, VALUE_SIZE);
    c.bench_function("readreverse", |b| {
        b.iter(|| {
            let mut it = db.new_iter().expect("new_iter");
            let mut bytes = 0usize;
            it.seek_to_last();
            while it.valid() {
                if let Some((k, v)) = it.current() {
                    bytes += k.len() + v.len();
                }
                if !it.prev() {
                    break;
                }
            }
            criterion::black_box(bytes);
        })
    });
}

fn readrandom(c: &mut Criterion) {
    let db = filled_db(READ_N, VALUE_SIZE);
    let mut rng = StdRng::seed_from_u64(23);
    c.bench_function("readrandom", |b| {
        b.iter_batched(
            || rng.gen_range(0..READ_N),
            |i| {
                criterion::black_box(db.get(&key_for(i)));
            },
            BatchSize::SmallInput,
        )
    });
}

fn readmissing(c: &mut Criterion) {
    let db = filled_db(READ_N, VALUE_SIZE);
    let mut rng = StdRng::seed_from_u64(29);
    c.bench_function("readmissing", |b| {
        b.iter_batched(
            // Keys beyond the filled range are guaranteed absent.
            || rng.gen_range(READ_N..READ_N * 2),
            |i| {
                criterion::black_box(db.get(&key_for(i)));
            },
            BatchSize::SmallInput,
        )
    });
}

fn readhot(c: &mut Criterion) {
    let db = filled_db(READ_N, VALUE_SIZE);
    // Matches upstream: reads confined to the first 1% of the keyspace (rounded up).
    let hot_range = (READ_N + 99) / 100;
    let mut rng = StdRng::seed_from_u64(31);
    c.bench_function("readhot", |b| {
        b.iter_batched(
            || rng.gen_range(0..hot_range),
            |i| {
                criterion::black_box(db.get(&key_for(i)));
            },
            BatchSize::SmallInput,
        )
    });
}

fn seekrandom(c: &mut Criterion) {
    let db = filled_db(READ_N, VALUE_SIZE);
    let mut rng = StdRng::seed_from_u64(37);
    c.bench_function("seekrandom", |b| {
        b.iter_batched(
            || key_for(rng.gen_range(0..READ_N)),
            |key| {
                let mut it = db.new_iter().expect("new_iter");
                it.seek(&key);
                let found = it.valid() && it.current().map(|(k, _)| k == key).unwrap_or(false);
                criterion::black_box(found);
            },
            BatchSize::SmallInput,
        )
    });
}

criterion_group!(
    writes,
    fillseq,
    fillrandom,
    fillbatch,
    fill100k,
    overwrite,
    deleteseq,
    deleterandom,
);
criterion_group!(
    reads,
    readseq,
    readreverse,
    readrandom,
    readmissing,
    readhot,
    seekrandom,
);
criterion_main!(writes, reads);
