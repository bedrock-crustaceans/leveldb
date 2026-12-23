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
- `cursor()` and `cursor_with(bounds, options)` return a `Cursor` with `seek`, `seek_to_first`, `seek_to_last`, `advance`, `prev`, `next_page`, `prev_page` and the raw `step`, each taking the database.
- `at(&snapshot)` returns a `SnapshotView` with the read methods as of the snapshot.
- Snapshots and cursors are released when dropped.
- Writes past `Options::max_queued_write_bytes` fail with `Busy`. Check `can_write()` and try again in a later frame, or call `set_queue_writes(true)` to hold them back in order as the tokio host does.
- After a failed flush, compaction or log write, reads still work but every write fails until the database is opened again. `error()` returns the cause. `can_write()` then stays `false`, so check `error()` too, or skipped writes are lost unnoticed.
- A write is applied when its ticket resolves, so take a write's ticket before reading what it wrote.
- `close()` flushes. Dropping `LevelDb` closes without flushing and returns once the lock is released.
- `repair` and `destroy` run the maintenance machines, blocking.

## Driving it yourself

`drive(deadline)` runs file operations and job steps on the calling thread, one at a time, until the work runs out or the deadline passes. It returns a `Drive`:

- `Idle`: nothing to do.
- `Busy`: more work is ready, drive again soon.
- `At(t)`: drive again at `t` (a writer delay or a lock retry). Without a waker, also about 1 ms ahead while lent work is out.

`drive_requests` only runs what pending requests need. `drive_jobs` only steps flushes and compactions. A cooperative scheduler can run them as two tasks with their own budgets; see [`examples/bevy-scheduler`](https://github.com/bedrock-crustaceans/leveldb/tree/main/examples/bevy-scheduler).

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

The simplest option is `LevelDbPlugin::default().with_offload(Offload::TaskPools)`, which lends flushes, compactions and IO to Bevy's `AsyncComputeTaskPool` and `IoTaskPool`. Block decodes stay in the frame. In the `frame_budget` example this cuts the median frame from about 1.7 ms to 0.1 ms, at the cost of disk reads arriving a frame or two later.

Work that has been lent but not started is taken back by `wait` and on drop, so an unrun runner never deadlocks.

## In-memory databases

`MemFiles` keeps a database in memory; load and save it, build it from `(name, bytes)` pairs, or read it from a zip archive with the `zip` feature. See the [`leveldb-files` README](https://crates.io/crates/leveldb-files).

## Features

| Feature | |
| --- | --- |
| `zstd` | `ZstdCompressor` (id `2`). |
| `zlib` | `ZlibCompressor` (id `2`) and `RawDeflateCompressor` (id `4`). Neither is registered by default. |
| `mmap`, `zip`, `log-file` | Forwarded to [`leveldb-files`](https://crates.io/crates/leveldb-files), which documents them. |

## License

Apache-2.0.
