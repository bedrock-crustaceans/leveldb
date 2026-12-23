# leveldb-tokio

Async LevelDB for tokio.

## Usage

```rust,no_run
# async fn run() -> leveldb_tokio::Result<()> {
use leveldb_tokio::{Db, Options};

let db = Db::open("data", Options::default().create_if_missing(true)).await?;
db.put("key", "value").await?;
assert_eq!(db.get("key").await?, Some(b"value".to_vec()));

let mut entries = db.prefix("ke");
while let Some(entry) = entries.next().await {
    let (key, value) = entry?;
}
db.close().await?;
# Ok(())
# }
```

A full program is in [`examples/basic`](https://github.com/bedrock-crustaceans/leveldb/tree/main/examples/basic).

- `Db` is a cheap, cloneable handle.
- Methods return a `Pending<T>` future. The request is sent when the method is called, not when the future is polled, so writes are applied in the order they were made. A read sees the writes that were awaited before it; `ReadOptions::wait_for_pending_writes` makes it wait for the others too.
- `iter()`, `range(..)` and `prefix(..)` return `Entries`, a `Stream` that fetches a page at a time. Entries are `(Bytes, Bytes)` slices of the page, so no copies are made.
- `snapshot()` gives a read-only view with the same read methods. `cursor()` and `cursor_with(bounds, options)` give a seekable `Cursor` with `seek`, `seek_to_first`, `seek_to_last`, `advance`, `prev`, `next_page`, `prev_page` and the raw `step`.
- After a failed flush, compaction or log write, reads still work but every write fails until the database is opened again. `error()` returns the cause.
- `close().await` flushes and releases the lock. Dropping the last handle closes in the background without flushing, so reopening right away may briefly find the database locked.

## How it runs

One task owns the engine. Cheap file operations run in that task; the rest run on a small pool of IO threads (`HostOptions::io_threads` sets the count, `HostOptions::io_pool` shares one pool between databases). Flushes, compactions and the decoding of large blocks run on tokio's blocking pool, so the runtime is never blocked.

- Do not fill every thread of the blocking pool with `block_on` calls that wait for the database. Large reads, and writes that wait for a flush, need a free one.
- With tokio's paused test clock, a `timeout` around a request can fire at once, because tokio does not see the work on the IO threads and skips ahead.

`Db::open_with` takes any `Files` implementation: `StdFiles` for a directory, `MemFiles` for memory, or your own.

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
