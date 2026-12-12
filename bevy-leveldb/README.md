# bevy-leveldb

LevelDB as a Bevy resource that you drive yourself.

## Usage

`LevelDbPlugin` drives the `LevelDb` resource in `PreUpdate` with a 2 ms budget per frame:

```rust
use bevy_app::App;
use bevy_leveldb::{LevelDb, LevelDbPlugin, Options};

let mut app = App::new();
app.add_plugins(LevelDbPlugin::default());
app.insert_resource(LevelDb::open_in_memory(Options::default()).unwrap());
app.update();
```

- Requests return a `Ticket`. Get the result with `take` once the database has been driven, or block on it with `wait(ticket)`.
- `iter()`, `range(..)` and `prefix(..)` return an `Entries` that you poll with the resource. Entries are `(Bytes, Bytes)` slices of a page, so no copies are made.
- `cursor()` and `cursor_with(bounds, options)` return a `Cursor` with `seek`, `seek_to_first`, `seek_to_last`, `advance`, `prev`, `next_page` and `prev_page`, each taking the database.
- `at(&snapshot)` returns a `SnapshotView` with the read methods as of the snapshot.
- Snapshots and cursors are released when dropped.
- Writes past `Options::max_queued_write_bytes` fail with `Busy`; check `can_write()`, or call `set_queue_writes(true)` to hold them back in order as the tokio host does.
- A write is applied when its ticket resolves, so take a write's ticket before reading what it wrote.
- `close()` flushes. Dropping `LevelDb` closes without flushing and returns once the lock is released.
- `repair` and `destroy` run the maintenance machines, blocking.

## Driving it yourself

`drive(deadline)` runs file operations and job steps on the calling thread, one at a time, until the work runs out or the deadline passes. It returns a `Drive`:

- `Idle`: nothing to do.
- `Busy`: more work is ready, drive again soon.
- `At(t)`: drive again at `t` (a writer delay or a lock retry).

`drive_requests` only runs what pending requests need. `drive_jobs` only steps flushes and compactions. A cooperative scheduler can run them as two tasks with their own budgets; see [`examples/bevy-scheduler`](../examples/bevy-scheduler).

`LevelDb` is `Send`, so it can also be moved to a thread of your own:

```rust
use bevy_leveldb::{LevelDb, Options};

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

## Moving work off the frame

By default everything runs inside `drive`. `set_lending` lets you take the slow parts elsewhere:

| `Lending` | What `drive` leaves for you |
| --- | --- |
| `Off` | Nothing. |
| `Jobs` | Flushes and compactions, taken with `lend_job()`. |
| `JobsAndIo` | Also syncs, opens, disk reads and table writes, taken with `lend_io()`. You must run these or reads stall. |
| `Everything` | Also block decodes. |

Results come back on the next `drive`. Give the database a `Waker` with `set_waker` to be woken when lent work finishes instead of polling.

The simplest option is `LevelDbPlugin::default().with_offload(Offload::TaskPools)`, which lends everything to Bevy's `AsyncComputeTaskPool` and `IoTaskPool`. In the `frame_budget` example this cuts the median frame from about 1.7 ms to 0.1 ms, at the cost of disk reads arriving a frame or two later.

Work that has been lent but not started is taken back by `wait` and on drop, so an unrun runner never deadlocks.

## In-memory databases

`MemFiles` keeps a database in memory. `MemFiles::load(dir)` reads one from disk and `save(dir)` writes it back safely. `MemFiles::from_named` builds one from `(name, bytes)` pairs. With the `zip` feature, `MemFiles::from_zip` reads a database out of a zip archive:

```rust,ignore
let files = MemFiles::from_zip(include_bytes!("archive.zip"), "db/")?;
let db = LevelDb::open_with(files, Options::default())?;
```

## Features

| Feature | |
| --- | --- |
| `zstd` | `ZstdCompressor` (id `2`). |
| `zlib` | `ZlibCompressor` (id `2`) and `RawDeflateCompressor` (id `4`). Neither is registered by default. |
| `mmap` | `unsafe fn StdFiles::new_mapped`, which memory-maps table files. Faster random reads, but nothing else may write to or truncate a table file while it is mapped. |
| `zip` | `MemFiles::from_zip`. |

## License

Apache-2.0.
