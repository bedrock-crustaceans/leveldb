# bevy-leveldb

The Bevy wrapper of the sans-io [`leveldb`](../leveldb) engine: a LevelDB database the caller drives, built for Minecraft Bedrock worlds. Part of the [bedrock-crustaceans](https://github.com/bedrock-crustaceans) ecosystem; see the [repository README](https://github.com/bedrock-crustaceans/leveldb) for the whole family.

## Role

The core owns all database logic and performs no IO. This crate owns the IO, like `bevy-raknet` does for its engine: `LevelDb` is a Bevy resource that holds the engine, a file executor over `std::fs` (or memory), the open file handles, the pending tickets and the in-flight flush and compaction jobs, all with plain `&mut self` and no locks.

It starts no thread. Every file operation runs on the thread that calls `drive`, so the caller decides where IO happens, unless it lends the slow work out:

- `lend_job()` hands out a flush or compaction as a `JobRunner`, whose `step()` does one bounded slice (at most 64 entries or 64 KiB).
- `lend_io()` hands out a sync, open, listing, disk read or table write as an `IoRunner`, whose `run()` carries it out.
- `set_lending(Lending)` makes `drive` leave work for the two calls above; results come back the next time it is driven. `Lending::Jobs` lends flushes and compactions only, so reads never depend on the host lending. `JobsAndIo` also holds sync, open, listing, disk read and table write operations for `lend_io`. `Everything` lends block decodes as well, ahead of flushes and compactions, for pool threads that answer sooner than the next `drive` would.
- `set_waker(waker)` gives the database a `std::task::Waker` that lent work wakes when it comes back, so a host that sleeps until `Drive::At` is woken at once instead of polling every millisecond. With a waker set, `At` means only the engine's own deadline. The `lent_wake` example measures it: on Windows a sleeping host waits about 1.7 ms per lent cold get without a waker and about 25 us with one.
- `LevelDbPlugin::default().with_offload(Offload::TaskPools)` does all of it, spawning jobs on Bevy's `AsyncComputeTaskPool` and file operations on its `IoTaskPool`. The `frame_budget` example compares it with running everything in the frame: on Windows the median frame drops from about 1.7 ms to 0.1 ms, at the cost of disk reads answering a frame or two later.

The database can take lent work back until it starts: `wait` and dropping the database do, so a runner nobody runs never deadlocks them.

The caller always calls `drive`, and chooses where the work runs by where it calls it. `drive(deadline)` runs everything inline on the calling thread, one bounded item at a time (one file operation or one job step), checks the clock between items, and returns a `Drive`: `Idle` when nothing is pending, `Busy` to run again now, `At(t)` to run again at `t` (a writer delay or a lock retry is pending). Nothing runs after the deadline. `drive_requests` runs file operations and answers, steps block decodes and steps the flush job while writers are about to stall; `drive_jobs` steps flushes and compactions, never decodes.

Requests return a `Ticket`, answered with `take` after the database has been driven, or with the blocking `wait(ticket)` for tools and tests, which consumes the ticket. `iter()`, `range(lo..hi)` and `prefix(p)`, with `.rev()`, return a `PagedScan` that you poll with the resource. `cursor()` opens an iterator handle (`DbIterId`) that you move with its own methods, taking the database as `PagedScan::poll` does: `seek`, `seek_to_first`, `seek_to_last`, `advance`, `prev`, and `next_page` and `prev_page`, which return a `Page`: the entries in one byte buffer, borrowed with `page.iter()` as `(&[u8], &[u8])` or taken as `(Bytes, Bytes)` slices of the page, without copying, with `page.into_entries()`. Scan entries are `(Bytes, Bytes)` too, and keeping one keeps its page alive. Snapshots and cursors give themselves back when dropped. `open`, `open_in_memory` and `open_with(files)` open a database, and `repair` and `destroy` drive the maintenance machines over the same executor, blocking.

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
    db.wait(put).unwrap();
    let get = db.get("key");
    (db, get)
});
let (mut db, get) = worker.join().unwrap();
assert_eq!(db.wait(get).unwrap().as_deref(), Some(&b"value"[..]));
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
| `mmap` | Adds `unsafe fn StdFiles::new_mapped`, which memory-maps table files instead of reading them with a system call per block, as LevelDB does, and hands reads out as slices of the mapping without copying. Random reads that miss the block cache get much faster. The caller promises that nothing else writes to or truncates a live table file while it is mapped, which would be undefined behavior. `StdFiles::new` never maps. |
| `zip` | `MemFiles::from_zip` reads a database out of a zip archive, such as the `db/` directory of a Minecraft `.mcworld`. Pure Rust deflate. |

## License

Apache-2.0.
