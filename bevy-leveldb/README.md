# bevy-leveldb

The Bevy wrapper of the sans-io [`leveldb`](../leveldb) engine: a LevelDB database the caller drives, built for Minecraft Bedrock worlds. Part of the [bedrock-crustaceans](https://github.com/bedrock-crustaceans) ecosystem; see the [repository README](https://github.com/bedrock-crustaceans/leveldb) for the whole family.

## Role

The core owns all database logic and performs no IO. This crate owns the IO, like `bevy-raknet` does for its engine: `LevelDb` is a Bevy resource that holds the engine, a file executor over `std::fs` (or memory), the open file handles, the pending tickets and the in-flight flush and compaction jobs, all with plain `&mut self` and no locks, pools or threads.

The caller always calls `drive`, and chooses where the work runs by where it calls it. `drive(deadline)` runs everything inline on the calling thread, one bounded item at a time (one file operation or one job step), checks the clock between items, and returns a `Drive`: `Idle` when nothing is pending, `Busy` to run again now, `At(t)` to run again at `t` (a writer delay or a lock retry is pending). Nothing runs after the deadline. `drive_requests` runs file operations and answers, plus the flush job while writers are about to stall; `drive_jobs` steps the jobs.

Requests return a `Ticket`, answered with `take` after the database has been driven, or with the blocking `wait(&ticket)` for tools and tests. `iter()`, `range(lo..hi)` and `prefix(p)`, with `.rev()`, return a `PagedScan` that you poll with the resource. `iter_next_page` and `iter_prev_page` return a `Page`: the entries in one byte buffer, borrowed with `page.iter()` as `(&[u8], &[u8])` or taken as owned pairs with `page.into_entries()`. Snapshots and cursors give themselves back when dropped. `open`, `open_in_memory` and `open_with(files)` open a database, and `repair` and `destroy` drive the maintenance machines over the same executor, blocking.

## Driving from a system or a scheduler task

`LevelDbPlugin` drives the resource in `PreUpdate` with a per-frame budget (2 ms by default) whenever it has work:

```rust
use bevy_app::App;
use bevy_leveldb::{LevelDb, LevelDbPlugin};
use leveldb::Options;

let mut app = App::new();
app.add_plugins(LevelDbPlugin::default());
app.insert_resource(LevelDb::open_in_memory(Options::default()).unwrap());
app.update();
```

A game with a cooperative scheduler can skip the plugin and call `drive_requests` and `drive_jobs` as two tasks, each with a time budget, mapping the returned `Drive` to a wake decision (`Idle` is done, `Busy` is run again now, `At(t)` is run again at `t`). The program in [`examples/bevy-scheduler`](../examples/bevy-scheduler) does this.

## Driving from a thread or task you own

A `LevelDb` is `Send`, so it can leave the Bevy world: move it into a thread or task of your own and drive it there, then read the results back wherever you like.

```rust
use bevy_leveldb::LevelDb;
use leveldb::Options;

let mut db = LevelDb::open_in_memory(Options::default()).unwrap();
let worker = std::thread::spawn(move || {
    let put = db.put("key", "value");
    db.wait(&put).unwrap();
    let get = db.get("key");
    (db, get)
});
let (mut db, get) = worker.join().unwrap();
assert_eq!(db.wait(&get).unwrap().as_deref(), Some(&b"value"[..]));
```

As in LevelDB, opening a missing database fails unless `create_if_missing` is set, and the `open_in_memory` constructor sets it. A write is applied when its ticket resolves, so take the ticket of a write before reading what it wrote. `Durability::Full` is the default and `Durability::None` skips every fsync. Dropping `LevelDb` closes the database without flushing and returns once the lock is released; `close()` flushes first.

## In-memory and embedded databases

`MemFiles` keeps a database in memory. `MemFiles::from_named` builds one from `(name, bytes)` pairs, skipping `LOCK`, the `LOG` files and names that are not database files. `MemFiles::load(dir)` reads a database directory from disk and `save(dir)` writes it back crash-safely (temporary names, fsync, rename, `CURRENT` last); `save` refuses a directory that already holds database files. With the `zip` feature, `MemFiles::from_zip(bytes, "db/")` reads a database embedded in a zip archive, so a world shipped with `include_bytes!` needs no files on disk:

```rust,ignore
let files = MemFiles::from_zip(include_bytes!("world.mcworld"), "db/")?;
let db = LevelDb::open_with(files, Options::default())?;
```

## Features

| Feature | What it does |
| --- | --- |
| `zstd` | Registers the zstd compressor under id `2`. |
| `zlib` | Adds `ZlibCompressor` (id `2`) and `RawDeflateCompressor` (id `4`), the codecs of Bedrock worlds; neither is registered by default. |
| `mmap` | `StdFiles` memory-maps table files instead of reading them with a system call per block, as LevelDB does. Random reads that miss the block cache get much faster. It needs `unsafe`: anything else writing to or truncating a live table file while it is mapped is undefined behavior, so enable it only where nothing else touches the database directory. |
| `zip` | `MemFiles::from_zip` reads a database out of a zip archive, such as the `db/` directory of a Minecraft `.mcworld`. Pure Rust deflate. |

## License

Apache-2.0.
