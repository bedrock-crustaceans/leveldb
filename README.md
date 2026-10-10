<br />
<div align="center">

# leveldb

A LevelDB implementation in pure Rust, built for Minecraft Bedrock worlds.

[![rust][rust_badge_url]][rust_url]
[![format][format_badge_url]][format_url]
[![ci][ci_badge_url]][ci_url]
[![license][license_badge_url]][license_url]

</div>

<!-- BADGES -->
[format_badge_url]: https://img.shields.io/badge/format-leveldb-black?style=flat-square
[format_url]: https://github.com/google/leveldb

[rust_badge_url]: https://img.shields.io/badge/rust-2024-%23D34516?style=flat-square&logo=rust&logoColor=%23D34516&labelColor=white
[rust_url]: https://rust-lang.org/

[ci_badge_url]: https://img.shields.io/github/actions/workflow/status/bedrock-crustaceans/leveldb/test.yml?style=flat-square
[ci_url]: https://github.com/bedrock-crustaceans/leveldb/actions

[license_badge_url]: https://img.shields.io/github/license/bedrock-crustaceans/leveldb?style=flat-square
[license_url]: LICENSE
<!-- BADGES -->

leveldb reads and writes the on-disk format of [Google's LevelDB](https://github.com/google/leveldb), the key/value store Minecraft Bedrock Edition keeps its worlds in. It is a fork of Lewin Bormann's [leveldb-rs](https://github.com/dermesser/leveldb-rs) (`rusty-leveldb`), taken over to serve the [bedrock-crustaceans](https://github.com/bedrock-crustaceans) ecosystem: the port has been audited against the C++ implementation, its public API reworked, and it is actively developed. Upstream's crate name is kept for now.

### Features

- **LevelDB's files, byte for byte** - the table, log and manifest formats match the reference implementation, so a world written by the game opens here and vice versa. The encoders are pinned by golden-byte tests.
- **Bedrock's compression** - compressors are pluggable and keyed by LevelDB's type byte, so the zlib ids Bedrock uses (`2` and `4`) register next to Snappy and zstd. See [`mcpe`](examples/mcpe).
- **you choose when to compact** - a background thread by default, the writing thread (`Inline`), or the caller (`Manual`): catch up fully, spend a bounded `Duration` per call, or compact a key range.
- **concurrent and durable** - reads and writes take `&self` and run from any thread, writes are group-committed, snapshots and iterators pin the files they read; tables are synced before the manifest references them, and a sync write fsyncs the write-ahead log before it returns.
- **errors, never panics** - a corrupt block, a torn log or a damaged manifest surfaces as a typed `Status`; it is never read as data, and a lookup never hides corruption behind "not found".
- **in memory or on disk** - `Options::in_memory()` runs the whole database in RAM; the `Env` trait lets you plug in your own storage.
- **async wrappers** - `AsyncDB` for tokio, async-std or any executor, behind Cargo features.

### Installation

```toml
[dependencies]
rusty-leveldb = { git = "https://github.com/bedrock-crustaceans/leveldb" }
```

### Usage

- open, write, read:

    ```rust
    use rusty_leveldb::{DB, Options};

    // `Options::default()` stores the database on disk instead.
    let db = DB::open("mydatabase", Options::in_memory()).unwrap();

    db.put(b"Hello", b"World").unwrap();
    assert_eq!(db.get(b"Hello").as_deref(), Some(&b"World"[..]));

    // `get` folds read errors into `None`; `try_get` reports them.
    assert!(db.try_get(b"Hello").unwrap().is_some());

    db.close().unwrap();
    ```

- atomic batches:

    ```rust
    use rusty_leveldb::{DB, Options, WriteBatch};

    let db = DB::open("batches", Options::in_memory()).unwrap();

    let mut batch = WriteBatch::new();
    batch.put(b"Goodbye", b"World");
    batch.delete(b"Hello");
    // `true` also syncs the write-ahead log to disk before returning.
    db.write(batch, false).unwrap();
    ```

- iterating:

    ```rust
    use rusty_leveldb::{DB, Options};

    let db = DB::open("iter", Options::in_memory()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();

    // A standard iterator; a read error ends it as its last item.
    for entry in db.new_iter().unwrap().entries() {
        let (key, value) = entry.unwrap();
        println!("{key:?} = {value:?}");
    }

    // Or a cursor that seeks and walks in both directions.
    let mut iter = db.new_iter().unwrap();
    iter.seek(b"b");
    assert_eq!(iter.key(), Some(&b"b"[..]));
    assert!(iter.prev());
    assert_eq!(iter.value(), Some(&b"1"[..]));
    iter.status().unwrap();
    ```

- snapshots:

    ```rust
    use rusty_leveldb::{DB, Options};

    let db = DB::open("snapshots", Options::in_memory()).unwrap();
    db.put(b"k", b"old").unwrap();

    let snapshot = db.get_snapshot();
    db.put(b"k", b"new").unwrap();

    assert_eq!(db.get_at(&snapshot, b"k").unwrap().as_deref(), Some(&b"old"[..]));
    ```

- compaction on your schedule:

    ```rust
    use std::time::Duration;
    use rusty_leveldb::{CompactionMode, DB, Options};

    let opt = Options { compaction_mode: CompactionMode::Manual, ..Options::in_memory() };
    let db = DB::open("manual", opt).unwrap();
    db.put(b"key", b"value").unwrap();
    db.flush().unwrap();

    let files = db.get_property("leveldb.num-files-at-level0").unwrap();
    // Spend at most about a millisecond per call, e.g. once per frame.
    while db.compact_step(Duration::from_millis(1)).unwrap() {}
    db.compact_range(None, None).unwrap();
    ```

- async (with `asyncdb-tokio`):

    ```rust,ignore
    use rusty_leveldb::{AsyncDB, Options};

    let db = AsyncDB::open("async", Options::in_memory()).await?;
    db.put(b"Hello".to_vec(), b"World".to_vec()).await?;
    assert_eq!(db.get(b"Hello".to_vec()).await?.as_deref(), Some(&b"World"[..]));
    db.close().await?;
    ```

### Compression

New blocks are stored uncompressed unless `Options::compressor` names a compressor registered in
`Options::compressor_list`. Reading always goes by the type byte stored with each block, so a
database written with one setting opens with any list that knows its ids.

| Id | Compressor | Used by |
| --- | --- | --- |
| `0` | none | always available |
| `1` | Snappy | LevelDB's default; `Options::default().with_compressor::<SnappyCompressor>()` |
| `2` | zstd (`zstd` feature) or zlib | zstd in the default list; zlib with Bedrock's list, see [`mcpe`](examples/mcpe) |
| `4` | raw deflate | Bedrock worlds, see [`mcpe`](examples/mcpe) |

### Cargo features

| Feature | Default | What it does |
| --- | --- | --- |
| `fs` | yes | `PosixDiskEnv`, on-disk storage locked with `File::try_lock`; without it `Options::default()` is in-memory. |
| `asyncdb-tokio` | no | `AsyncDB` on tokio's blocking pool. |
| `asyncdb-agnostic` | no | `AsyncDB` on its own thread pool, for smol or any other executor. |
| `asyncdb-async-std` | no | `AsyncDB` on async-std. Upstream has discontinued async-std; prefer one of the two above. |
| `zstd` | no | Registers the zstd compressor under id `2`. |

The three `asyncdb-*` backends are mutually exclusive.

### Examples

```sh
cargo run -p leveldb-tool -- put key value   # works on ./tooldb
cargo run -p leveldb-tool -- iter
```

| Example | What it covers |
| --- | --- |
| [`leveldb-tool`](examples/leveldb-tool) | A command line for `get`, `put`, `delete`, `iter` and `compact` on a database. |
| [`mcpe`](examples/mcpe) | Writing a database the way Bedrock does: the zlib compressors registered under Bedrock's ids. |
| [`write-a-lot`](examples/write-a-lot) | Filling a database with random data; a quick look at compaction behaviour. |
| [`stresstest`](examples/stresstest) | Random reads and writes with progress output, for soak testing. |
| [`word-analyze`](examples/word-analyze) | Counting the words of text files into a database. |
| [`kvserver`](examples/kvserver) | A tiny HTTP key/value server on `std::net`. |
| [`asyncdb-tokio`](examples/asyncdb-tokio), [`asyncdb-async-std`](examples/asyncdb-async-std) | The async wrapper on each executor. These two live outside the workspace because their features are mutually exclusive. |

### Building and testing

```sh
cargo test                                   # library, integration tests and doctests
cargo test --features asyncdb-tokio          # or asyncdb-async-std / asyncdb-agnostic
cargo clippy --workspace --all-targets       # pedantic is the baseline (see Cargo.toml)
cargo build --workspace --all-targets        # every example and bench except the two below
cargo build --manifest-path examples/asyncdb-tokio/Cargo.toml
cargo build --manifest-path examples/asyncdb-async-std/Cargo.toml
```

### Differences from LevelDB

- `Options::default()` does not compress (LevelDB defaults to Snappy) and allows 1024 open files (LevelDB: 1000); both are kept from upstream for existing databases and documented on the fields.
- An iterator stops at the first unreadable block and reports it through `status()`, instead of skipping the block and risking an older version of a key being returned as current.
- Corrupt sequence numbers, file numbers and keys in a manifest or log are reported as `Corruption` rather than read as data.

### License

Licensed under the [MIT License](LICENSE), as is the upstream project.
