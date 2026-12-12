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

A full program is in [`examples/basic`](../examples/basic).

- `Db` is a cheap, cloneable handle.
- Methods return a `Pending<T>` future. The request is sent when the method is called, not when the future is polled, so calls reach the database in the order they were made.
- `iter()`, `range(..)` and `prefix(..)` return `Entries`, a `Stream` that fetches a page at a time. Entries are `(Bytes, Bytes)` slices of the page, so no copies are made.
- `snapshot()` gives a read-only view with the same read methods. `cursor()` and `cursor_with(bounds, options)` give a seekable `Cursor` with `seek`, `seek_to_first`, `seek_to_last`, `advance`, `prev`, `next_page` and `prev_page`.
- `close().await` flushes and releases the lock. Dropping the last handle closes in the background without flushing, so reopening right away may briefly find the database locked.

## How it runs

One task owns the engine. Cheap file operations run in that task; the rest run on a small pool of IO threads (`Db::open_with_io_threads` sets the count, `Db::open_with_pool` shares one pool between databases). Flushes and compactions run on tokio's blocking pool, so the runtime is never blocked.

`Db::open_with` takes any `Files` implementation: `StdFiles` for a directory, `MemFiles` for memory, or your own.

## In-memory databases

`MemFiles` keeps a database in memory. `MemFiles::load(dir)` reads one from disk and `save(dir)` writes it back safely. `MemFiles::from_named` builds one from `(name, bytes)` pairs. With the `zip` feature, `MemFiles::from_zip` reads a database out of a zip archive:

```rust,ignore
let files = MemFiles::from_zip(include_bytes!("archive.zip"), "db/")?;
let db = Db::open_with(files, Options::default()).await?;
```

## Features

| Feature | |
| --- | --- |
| `zstd` | `ZstdCompressor` (id `2`). |
| `zlib` | `ZlibCompressor` (id `2`) and `RawDeflateCompressor` (id `4`). Neither is registered by default. |
| `mmap` | `unsafe fn StdFiles::new_mapped`, which memory-maps table files. Faster random reads, but nothing else may write to or truncate a table file while it is mapped. |
| `zip` | `MemFiles::from_zip`. |
| `log-file` | `log_file`, a `tracing-subscriber` layer that writes LevelDB's `LOG` file. |

## License

Apache-2.0.
