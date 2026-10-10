# leveldb-rs

[![crates.io](https://img.shields.io/crates/v/rusty-leveldb.svg)](https://crates.io/crates/rusty-leveldb)

A fully compatible implementation of LevelDB in Rust. (any incompatibility is a
bug!)

The implementation is very close to the original; often, you can see the same
algorithm translated 1:1, and class (struct) and method names are similar or
the same.

**NOTE: I do not endorse using this library for any data that you care about.**
I do care, however, about bug reports.

## Status

Working fairly well. Please file an issue if you encounter problems.

## Usage

```rust
use rusty_leveldb::DB;

// Options::default() stores the database on disk instead.
let db = DB::open("mydatabase", rusty_leveldb::in_memory()).unwrap();
db.put(b"Hello", b"World").unwrap();
assert_eq!(db.get(b"Hello").as_deref(), Some(&b"World"[..]));
db.close().unwrap();
```

* `get` returns `None` for a failed read as well as a missing key; `try_get`,
  `get_into` and `get_at` (at a snapshot) return the error.
* `close` flushes the memtable and releases the database lock. Dropping the
  handle releases the lock too, leaving unflushed writes in the log for the
  next open.
* `Options::compaction_mode` selects who compacts: a background thread (the
  default, as in LevelDB), the writing thread (`Inline`), or the caller
  (`Manual`, via `maybe_compact`, the time-bounded `compact_step` and
  `compact_range`).
* New table blocks are stored uncompressed unless `Options::compressor` names a
  compressor registered in `Options::compressor_list`;
  `Options::default().with_compressor::<SnappyCompressor>()` compresses with
  Snappy, as LevelDB does by default.
* `get_property` reports LevelDB's `leveldb.num-files-at-level<N>`,
  `leveldb.stats`, `leveldb.sstables` and `leveldb.approximate-memory-usage`.

See the [crate documentation](https://docs.rs/rusty-leveldb) for more.

## Goals

Some of the goals of this implementation are

* As few copies of data as possible; most of the time, slices of bytes (`&[u8]`)
  are used. Owned memory is represented as `Vec<u8>` (and then possibly borrowed
  as slice). Zero-copy is not always possible, though, and sometimes simplicity is favored.
* Correctness -- self-checking implementation, good test coverage, etc. Just
  like the original implementation.
* Clarity; commented code, clear structure (hopefully doing a better job than
  the original implementation).
* Coming close-ish to the original implementation; clarifying the translation of
  typical C++ constructs to Rust, and doing a better job at helping understand the internals.

## Building and testing

```sh
cargo test                       # library, integration tests and doctests
cargo test --features asyncdb-tokio   # one of asyncdb-tokio / asyncdb-async-std / asyncdb-agnostic
cargo clippy --workspace --all-targets  # clippy pedantic is enabled in Cargo.toml
cargo build --workspace --all-targets   # every example and bench except the two below
cargo build --manifest-path examples/asyncdb-tokio/Cargo.toml
cargo build --manifest-path examples/asyncdb-async-std/Cargo.toml
```

The two async examples live outside the workspace because they enable mutually exclusive
backends of the library.
