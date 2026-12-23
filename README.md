<br />
<div align="center">

# leveldb

Sans-I/O LevelDB library with tokio & Bevy support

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


### Crates

| Crate | |
| --- | --- |
| [`leveldb`](leveldb) | The engine as a state machine, plus options, compressors, `WriteBatch` and errors. |
| [`leveldb-tokio`](leveldb-tokio) | An async `Db` handle for tokio. |
| [`bevy-leveldb`](bevy-leveldb) | A `LevelDb` Bevy resource that you drive yourself. |
| [`leveldb-files`](leveldb-files) | File backends shared by the two hosts: on disk, in memory, from a zip. |

### Installation

```toml
[dependencies]
leveldb-tokio = { git = "https://github.com/bedrock-crustaceans/leveldb" }
```

### Usage

With tokio:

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

In Bevy, requests return tickets and a scan is polled from a system:

```rust,ignore
fn read(mut db: ResMut<LevelDb>, mut scan: Local<Option<Entries>>) {
    let scan = scan.get_or_insert_with(|| db.range("a".."b"));
    while let Poll::Ready(Some(entry)) = scan.poll(&mut db) {
        let (key, value) = entry.unwrap();
    }
}
```

Both hosts have the methods below, under the same names and with the same argument types. Keys and values are anything `AsRef<[u8]>`. Only the driver differs: Bevy methods also take the database where tokio ones are called on the handle.

| Method | |
| --- | --- |
| `get`, `get_many` | Read values. |
| `put`, `delete`, `write(batch)` | Write. The `_with` variants take `WriteOptions`, e.g. `WriteOptions::synced()`. |
| `iter`, `range`, `prefix`, then `.rev()` | An `Entries` scan in key order, a page at a time. |
| `snapshot` | A read-only view, released on drop. Tokio reads on the `Snapshot`, Bevy through `db.at(&snapshot)`, which returns a `SnapshotView` with the same read methods. |
| `cursor`, `cursor_with(bounds, options)` | A `Cursor` that seeks and moves both ways: `seek`, `seek_to_first`, `seek_to_last`, `advance`, `prev`, `next_page`, `prev_page`, raw `step`. |
| `property`, `property_raw` | Statistics. |
| `error` | Why the database refuses writes, without attempting one. Set by a failed flush, compaction or log write; reads still work. |
| `flush`, `compact_range`, `compact_all`, `wait_idle`, `close` | Maintenance. |

Some methods exist only in Bevy: the ones that drive the database or lend its work, `can_write` and `set_queue_writes` (tokio always queues writes), `close_iter` and `Entries::is_done`.

On tokio a method returns a `Pending<T>` future and scans are `Stream`s. In Bevy a method returns a `Ticket<T>` you `take` after driving the database, or `wait` on.

`repair(path, options)` and `destroy(path)` exist in both hosts, blocking in Bevy and on tokio's blocking pool in tokio. The `repair_with` and `destroy_with` variants run on any `Files`, taken by value in both hosts (clones of `MemFiles` share their files). Repair rebuilds the manifest from whatever tables and logs are still readable and moves the rest into `lost/`.

### Writing your own host

The `leveldb` crate is the whole database without the IO. You feed `Engine::handle(now, input)` requests, file results, finished jobs and ticks, and `Engine::poll()` tells you which file operations to run, which jobs to run and what to answer:

```rust,ignore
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

See the [`leveldb` README](leveldb) and the `leveldb::engine` docs for the full protocol.

### Durability

`Durability::Full` is the default: tables, the MANIFEST and `CURRENT` are synced before they are used, and the log is synced for writes made with `WriteOptions::synced()`. An unsynced write survives a process crash but not necessarily a power loss. `Durability::None` never syncs.

`close()` flushes and releases the lock. Dropping a handle closes without flushing; the unflushed writes are still in the log and are recovered on the next open.

### Compression

New blocks use Snappy, as in LevelDB. Each block stores the id of its compressor, so a database opens with any options that register the ids it uses.

| Id | Compressor | |
| --- | --- | --- |
| `0` | none | always |
| `1` | Snappy | default |
| `2` | `ZlibCompressor` | `zlib` feature |
| `2` | `ZstdCompressor` | `zstd` feature; shares id `2` with zlib, so pick one per database |
| `4` | `RawDeflateCompressor` | `zlib` feature |

Use `Options::compressor` to write with a different one, `Options::register_compressor` to only read it, and `Options::no_compression` to turn compression off.

### Features

| Feature | |
| --- | --- |
| `zstd` | `ZstdCompressor`. |
| `zlib` | `ZlibCompressor` and `RawDeflateCompressor`. |
| `mmap` | Host crates: `unsafe fn StdFiles::new_mapped` memory-maps table files. |
| `zip` | Host crates: `MemFiles::from_zip` opens a database stored in a zip archive. |
| `log-file` | Host crates: `log_file`, a `tracing_subscriber` layer that writes LevelDB's `LOG` file. |

Logging goes through `tracing` under the `leveldb` target.

### Differences from LevelDB

- An iterator stops at the first unreadable block and returns an error, instead of skipping it and possibly returning an older version of a key.
- Corrupt sequence numbers, file numbers and keys in a manifest or log are reported as `Corruption` instead of being read as data.

### Examples

| Example | |
| --- | --- |
| [`basic`](examples/basic) | Open, put, get, delete and close. |
| [`batch`](examples/batch) | Atomic `WriteBatch` writes, synced and unsynced writes. |
| [`scan`](examples/scan) | Range, prefix and reverse scans, and paging with a cursor. |
| [`snapshot`](examples/snapshot) | Consistent reads while other tasks write. |
| [`ldb`](examples/ldb) | Command line `get`, `put`, `delete`, `scan`, `dump`, `compact`, `repair` and `properties`. |
| [`kv-server`](examples/kv-server) | A small HTTP key/value server on tokio. |
| [`bulk-load`](examples/bulk-load) | Loads many keys, reports throughput and the level layout after compaction. |
| [`stress`](examples/stress) | Concurrent writers and readers that verify what they read. |
| [`sans-io-engine`](examples/sans-io-engine) | Drives the `Engine` by hand against in-memory files. |
| [`bevy-scheduler`](examples/bevy-scheduler) | Driving `bevy-leveldb` from a cooperative scheduler with a time budget. |
| [`mcpe`](examples/mcpe) | Custom compressors: zlib and raw deflate registered under ids 2 and 4. |

### Development

```sh
cargo nextest run --workspace
cargo test --workspace --doc
cargo clippy --workspace --all-targets
cargo bench -p leveldb-tokio --bench db_bench
```

Fuzzing is in [`fuzz`](fuzz), and the C++ compatibility fixtures are built with [`tools/cpp-compat`](tools/cpp-compat).

### License

Licensed under the [Apache License 2.0](LICENSE).
