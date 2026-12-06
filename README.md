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


leveldb reads and writes the on-disk format of [Google's LevelDB](https://github.com/google/leveldb), the key/value store Minecraft Bedrock Edition keeps its worlds in. Part of the [bedrock-crustaceans](https://github.com/bedrock-crustaceans) ecosystem.

### Features

- **Compatible** - reads and writes the same files as Google's LevelDB, including the zlib and raw deflate compressed worlds of Minecraft Bedrock Edition.
- **Pure sans-io core** - the `leveldb` crate decides and never executes: it performs no I/O, starts no threads, reads no clock and calls no host trait. The host feeds it requests, file results, finished jobs and the time, and carries out what it asks for.
- **Hosts own the loop** - `leveldb-tokio` and `bevy-leveldb` each drive the engine directly with an executor of their own, the way `raknet-tokio` and `bevy-raknet` drive `raknet`. There are no locks anywhere outside tests.
- **Safe to depend on** - concurrent reads and writes, atomic batches, snapshots, repair, and corruption reported as an error instead of a crash or lost data.

### Crates

| Crate | What it owns |
| --- | --- |
| [`leveldb`](leveldb) | The decisions: the `Engine` state machine (`handle(now, input)` and `poll()`), `Repair` and `Destroy` machines, options, compressors, `WriteBatch`, errors and the pure paging helpers in `cursor`. No IO, threads or clock. |
| [`leveldb-tokio`](leveldb-tokio) | A tokio host: one task owns the engine, file operations run on `spawn_blocking`, and `Db` is a cloneable handle with async methods and `Stream` iteration. |
| [`bevy-leveldb`](bevy-leveldb) | A Bevy host: a `LevelDb` resource that owns the engine and a file executor, driven by whoever calls `drive`, with `Ticket` results and `PagedScan` iteration. |

Use `leveldb-tokio` on a tokio runtime and `bevy-leveldb` in a Bevy app. Depend on `leveldb` alone to write a host of your own.

### Installation

```toml
[dependencies]
leveldb-tokio = { git = "https://github.com/bedrock-crustaceans/leveldb" }
```

### How the engine is driven

The engine is a state machine with two calls. `handle(now, input)` accepts an `Input`: a request, the completion of a file operation, a finished job or a tick. `poll()` returns the next `Output`: a file operation to carry out, a job to run, the answer to a request, or the end of the open. `deadline()` is when the engine next wants a `Input::Tick`. Times are `leveldb::engine::Time` values, nanoseconds since an epoch the host picks (an `Instant` taken at start-up, say); the engine never reads a clock.

```rust,ignore
let epoch = Instant::now();
let now = Time::from_duration(epoch.elapsed());
let mut engine = Engine::open(options, now)?;
engine.handle(now, Input::Request(OpId(1), Request::get(b"key", None, ReadOptions::default())));
while let Some(output) = engine.poll() {
    match output {
        Output::Io(id, request, _) => engine.handle(now, Input::Completed(id, execute(request))),
        Output::Work(id, job) => engine.handle(now, Input::Work(id, job.run())),
        Output::Abandon(_) => {}
        Output::Continue => engine.handle(now, Input::Continue),
        Output::Ready(result) => result?,
        Output::Done(op, answer) => println!("{op:?}: {answer:?}"),
    }
}
```

The contract a host relies on:

- Every `Output::Io` it has not completed yet may run concurrently with all the others; the engine holds back requests that conflict.
- The engine directs every file handle. `Open` (reading), `OpenAppend` and `Create` (writing) each give the host one handle to keep, and one `Close` drops it. Reading handles are bounded by `max_open_files`; writing handles are closed promptly instead (a table right after its last append or sync, the WAL on rotation, the WAL and MANIFEST before `Unlock`), so only the WAL, the MANIFEST and the tables being written are ever open. Logs and the MANIFEST are replayed through `Open`, `Read` and `Close`. A host keeps plain maps and needs no eviction policy, and fails (rather than opens a handle itself for) a `Read`, `Append`, `Sync` or `Close` on a file it holds no handle for. A host answers an `Append` with `IoDone::Appended(buffer)`, returning the `Vec` it carried once written, so the engine can reuse it for later WAL and MANIFEST writes (`IoDone::Done` is also accepted, and is the right answer for a host that keeps the buffer, such as an in-memory one). A table is appended in a single `Append` holding the whole buffer, or in 256 KiB pieces when `sync_each_chunk` is on.
- A `Job` is the CPU-heavy part of a flush, a compaction or a block decode. `Job::step()` runs one bounded unit (64 entries or 64 KiB) with no clock, so a host can budget time between steps, and `Job::run()` runs it until it is done or waits. A compaction reads its inputs a range at a time: when it needs data it returns `JobStep::Wait`, goes back to the engine as `JobReport::Wait` in `Input::Work`, and comes out again as `Output::Work` once the read is in. Once a job has used about half of a range it asks for the next one with `JobStep::ReadAhead`, which goes to the engine as `JobReport::ReadAhead` while the job keeps stepping; the engine reads it and hands it over at the job's next wait, so the wait is usually answered at once. A job holds or has requested at most 8 MiB of input ranges. A host may keep the thread of a waiting job and resume it with the `Job` that comes back as `Output::Work`. Every report of a job, a streamed table, a read-ahead, a wait or the final output, travels as `Input::Work(id, report)`. When the engine stops caring about a job (a close without flush, a failure, a dropped compaction) it emits `Output::Abandon(id)`; hosts drop that job and never ask. A decode job (`JobKind::Decode`) verifies and decompresses one table block that gets and iterators wait for; it finishes in one step and its output goes back as `JobReport::Done`, so a host should run it ahead of flushes and compactions. The engine hands out only blocks above `Options::inline_decode_limit` (8 KiB by default) that have a checksum to verify or are compressed, and decodes the rest inline. A `Job` is `Send`.
- `Engine::deadline()` is the only timer. After polling, sleep until it and send `Input::Tick`; the engine slows writers and retries a held database lock (`Options::lock_retry`, 100 ms by default) with it, ignores early or stale ticks and clears it on close and failure. A host keeps no timer state.
- The level-0 write triggers and the level size budget are `Options`: `l0_compaction_trigger` (4), `l0_slowdown_writes_trigger` (8), `l0_stop_writes_trigger` (12), `level_base_bytes` (10 MiB) and `level_size_multiplier` (10). Opening fails with `InvalidArgument` unless compaction <= slowdown <= stop, the base is above 0 and the multiplier is at least 2.
- `Options::flush_parts` and `Options::compaction_parts` (1 by default, at most 16) split a flush or a compaction into jobs over separate key ranges, which compress at the same time when the host runs jobs in parallel. A compaction is split only into parts of at least `max_file_size` input each. `Options::bloom_filter(10)` adds a filter of 10 bits per key to each table, which saves a disk read for most lookups of keys a table does not hold; as in Google LevelDB there is none by default.
- Snapshots are released explicitly with `Request::ReleaseSnapshot`; hosts wrap them in a RAII type.
- `Request::Close` answers only after the lock is released.

The `leveldb::engine` module documentation has the complete protocol, and the `leveldb` README a section on writing a host.

### The handles

`leveldb-tokio` and `bevy-leveldb` offer the same methods with the same arguments. Keys and values are anything that is `AsRef<[u8]>`.

| Method | What it does |
| --- | --- |
| `get(key)`, `get_with(key, ReadOptions)` | One value, `None` if there is none. |
| `get_many(keys)`, `get_many_with(keys, ReadOptions)` | Values in the order of the keys, one pipelined lookup each. |
| `put(key, value)`, `delete(key)`, `write(batch)` | Writes; `put_with`, `delete_with` and `write_with` take a `WriteOptions`, such as `WriteOptions::synced()`. |
| `iter()`, `range(lo..hi)`, `prefix(p)`, then `.rev()` | Entries in key order, a page at a time; any `RangeBounds` of keys. A page (`Page`) keeps its entries in one byte buffer: `iter()` borrows them, `into_entries()` hands them out as `Bytes` slices of the page without copying (keeping one keeps the page alive). |
| `snapshot()` | A view with the read methods, as of that moment, released when dropped. |
| `cursor()` | A seekable cursor for callers that move both ways. |
| `property(Property)`, `property_raw(name)` | Statistics and debugging text. |
| `flush()`, `compact_range(from, to)`, `wait_idle()`, `close()` | Maintenance. |

Only the result differs:

| Handle | A result is | `iter`, `range`, `prefix` give |
| --- | --- | --- |
| `Db` (`leveldb-tokio`) | a `Pending<T>` future, submitted when the method is called | a `futures_core::Stream` |
| `LevelDb` (`bevy-leveldb`) | a `Ticket<T>`, taken with `take` after `drive`, or `wait(&ticket)` | a `PagedScan`, polled with the resource |

### Usage

On tokio, a method submits its request when it is called, and iteration is a `Stream`:

```rust,ignore
use leveldb_tokio::{Db, Options};

let db = Db::open("data", Options::default().create_if_missing(true)).await?;
db.put("key", "value").await?;
let values = db.get_many(["key", "missing"]).await?;

let mut entries = db.prefix("ke");
while let Some(entry) = entries.next().await {
    let (key, value) = entry?;
}
db.close().await?;
```

In Bevy, requests are tickets, and a scan is polled by a system:

```rust,ignore
fn read(mut db: ResMut<LevelDb>, mut scan: Local<Option<PagedScan>>) {
    let scan = scan.get_or_insert_with(|| db.range("a".."b"));
    loop {
        match scan.poll(&mut db) {
            Poll::Ready(Some(entry)) => {
                let (key, value) = entry.unwrap();
            }
            Poll::Ready(None) | Poll::Pending => break,
        }
    }
}
```

Repairing and destroying are `repair(path, options)` and `destroy(path)` in `leveldb-tokio` (async) and `bevy-leveldb` (blocking). Repair rebuilds the manifest from the table and log files that can still be read and moves the others into `lost/`.

### Threading

- `leveldb-tokio`: one task owns the engine. File operations run on `spawn_blocking`, one blocking call each, and flush and compaction jobs step on the blocking pool, so the runtime is never blocked. Dropping the last handle closes in the background without flushing; `close().await` or `shutdown(self)` flushes and releases the lock first.
- `bevy-leveldb`: no thread of its own. `drive(deadline)` runs file operations and job steps inline on whichever thread calls it, checking the clock between items. Call it from a system (the plugin does, every frame), from the tasks of a scheduler, or from a thread you own: a `LevelDb` is `Send`.

A write that fills the memtable while the previous flush still runs waits for it. A request made after a write but before its answer observes only the writes applied so far, so take the ticket of a write before reading what it wrote.

Every database reports through `tracing`: events under the `leveldb` target, inside a `leveldb` span whose `db` field is the path (or `Options::label`). With the `log-file` feature of `leveldb-tokio`, `log_file(dir)` returns a `tracing_subscriber` layer that writes the events to `<dir>/LOG` in LevelDB's line format and keeps the previous file as `LOG.old`.

### Durability

`Options::durability` is `Durability::Full` by default: tables, the MANIFEST and `CURRENT` are synced before they are relied on, and the write-ahead log is synced for writes made with `WriteOptions::synced()`. A write without it survives a crash of the process, because the operating system still holds the data, but not necessarily a crash of the operating system or a power loss. `Durability::None` skips every fsync and ignores the `sync` flag.

`close()` flushes and releases the lock before it answers. Dropping a handle closes the database without flushing: the memtable's contents stay in the write-ahead log and are recovered on the next open (`Options::reuse_logs` appends to that log instead of converting it to a table).

### Compression

New blocks are compressed with Snappy, as in LevelDB. `Options::compressor` selects another compressor and registers it, `Options::no_compression` stores blocks uncompressed, and `Options::register_compressor` makes a codec readable without writing with it. Reading goes by the type byte stored with each block, so a database written with one setting opens with any options that register its ids. A compressor implements `Compressor`, whose `id()` is the type byte.

| Id | Compressor | Availability |
| --- | --- | --- |
| `0` | none | always |
| `1` | Snappy | the default, as in LevelDB |
| `2` | `ZlibCompressor` | `zlib` feature, registered by hand; Bedrock worlds, see [`mcpe`](examples/mcpe) |
| `2` | `ZstdCompressor` | `zstd` feature, registered by hand as in LevelDB with zstd; shares its id with zlib, so use one of them per database |
| `4` | `RawDeflateCompressor` | `zlib` feature, registered by hand; newer Bedrock worlds, see [`mcpe`](examples/mcpe) |

### Cargo features

| Feature | Default | What it does |
| --- | --- | --- |
| `zstd` | no | Adds `ZstdCompressor` (id `2`). |
| `zlib` | no | Adds `ZlibCompressor` (id `2`) and `RawDeflateCompressor` (id `4`). |
| `mmap` | no | Host crates only: adds `unsafe fn StdFiles::new_mapped`, which memory-maps table files instead of reading them with a system call per block, as LevelDB does. See the host READMEs. |
| `zip` | no | Host crates only: `MemFiles::from_zip` reads a database out of a zip archive, such as the `db/` directory of a `.mcworld`. |
| `log-file` | no | `leveldb-tokio` only: `log_file`, a `tracing_subscriber` layer that writes the `LOG` file. |

Each host crate forwards `zstd` and `zlib` to `leveldb`.

### Examples

| Example | What it covers |
| --- | --- |
| [`leveldb-tool`](examples/leveldb-tool) | A command line for `get`, `put`, `delete`, `iter` and `compact` on a database. |
| [`mcpe`](examples/mcpe) | Writing a database the way Bedrock does: the zlib compressors registered under Bedrock's ids. |
| [`write-a-lot`](examples/write-a-lot) | Filling a database with random data; a quick look at compaction behaviour. |
| [`stresstest`](examples/stresstest) | Random reads and writes with progress output, for soak testing. |
| [`word-analyze`](examples/word-analyze) | Counting the words of text files into a database. |
| [`kvserver`](examples/kvserver) | A tiny HTTP key/value server on `tokio::net`. |
| [`tokio-basic`](examples/tokio-basic) | `leveldb-tokio`: puts, a batch, a snapshot, prefix streams and `get_many`. |
| [`bevy-scheduler`](examples/bevy-scheduler) | `bevy-leveldb` driven by a cooperative scheduler: `drive_requests` and `drive_jobs` with a time budget, `Drive` mapped to a wake decision. |

```sh
cargo run -p leveldb-tool -- put key value   # works on ./tooldb
cargo run -p leveldb-tool -- iter
```

### Building and testing

```sh
cargo test --workspace
cargo clippy --workspace --all-targets
cargo build --workspace --all-targets
cargo doc --workspace --no-deps
cargo bench -p leveldb-tokio --bench db_bench
cargo run --release -p bevy-leveldb --example db_bench -- --db <dir>   # LevelDB db_bench workloads; add --features mmap, --snappy, --verify
```

### Differences from LevelDB

- `Options::create_if_missing` defaults to `false`, as in LevelDB, so opening a missing database fails unless it is set; only the `open_in_memory` constructors create one regardless.
- An iterator stops at the first unreadable block and returns it as an error, instead of skipping the block and risking an older version of a key being returned as current.
- Corrupt sequence numbers, file numbers and keys in a manifest or log are reported as `Corruption` rather than read as data.

### License

Licensed under the [Apache License 2.0](LICENSE).
