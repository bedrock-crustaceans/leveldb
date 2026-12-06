# leveldb-tokio

The tokio driver of the sans-io [`leveldb`](../leveldb) engine: an async LevelDB database, built for Minecraft Bedrock worlds. Part of the [bedrock-crustaceans](https://github.com/bedrock-crustaceans) ecosystem; see the [repository README](https://github.com/bedrock-crustaceans/leveldb) for the whole family.

## Role

The core owns all database logic and performs no I/O. This crate drives the sans-io `Engine` the way `raknet-tokio` drives `raknet`: one tokio task owns the engine and selects over commands from the handles, completions of the file operations the engine asks for, reports of its flush and compaction jobs, and the engine's deadline. `Db`, a cheap cloneable handle, reaches the task over a channel. File operations run through the `Files` trait: log and MANIFEST appends, closes and unlocks inline in the task, the rest on a pool of long-lived io threads the database owns (`Db::open_with_io_threads` sets how many, and `Db::open_with_pool` shares one `IoPool` between databases). The `Files` implementation is `StdFiles` on a directory, `MemFiles` in memory, or your own for fault injection. Flush and compaction jobs run on tokio's blocking pool in bounded steps, so the runtime is never blocked and the database keeps answering while a compaction runs. The task owns every file handle and the engine; no locks are used. The method names and arguments are the same as in `bevy-leveldb`.

- Methods return a nameable `Pending<T>` future. The request is submitted when the method is called, not when the future is first polled, so calls made in a row reach the engine in call order.
- `iter()`, `range(lo..hi)` and `prefix(p)`, with `.rev()`, return `Entries`, a `futures_core::Stream` that fetches a page at a time and also has an inherent `next().await`. `advance_page` and `prev_page` return a `Page`: the entries in one byte buffer, borrowed with `page.iter()` as `(&[u8], &[u8])` or taken as `(Bytes, Bytes)` slices of the page, without copying, with `page.into_entries()`. Scan and cursor entries are `(Bytes, Bytes)` too, and keeping one keeps its page alive.
- `snapshot()` returns a view with the same read methods, and `cursor()` a seekable cursor.
- `close().await` and `shutdown(self)` flush and release the lock before returning. Dropping the last handle closes in the background without flushing, so reopening right after a drop can briefly find the database locked.

## Usage

```rust,no_run
# async fn run() -> leveldb_tokio::Result<()> {
use leveldb_tokio::{Db, Options};

let options = Options::default().create_if_missing(true);
let db = Db::open("data", options).await?;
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

As in LevelDB, opening a missing database fails unless `create_if_missing` is set. `Durability::Full` is the default and `Durability::None` skips every fsync. A runnable program is in [`examples/tokio-basic`](../examples/tokio-basic).

## In-memory and embedded databases

`MemFiles` keeps a database in memory. `MemFiles::from_named` builds one from `(name, bytes)` pairs, skipping `LOCK`, the `LOG` files and names that are not database files. `MemFiles::load(dir)` reads a database directory from disk and `save(dir)` writes it back crash-safely (temporary names, fsync, rename, `CURRENT` last); `save` refuses a directory that already holds database files. With the `zip` feature, `MemFiles::from_zip(bytes, "db/")` reads a database embedded in a zip archive, so a world shipped with `include_bytes!` needs no files on disk:

```rust,ignore
let files = MemFiles::from_zip(include_bytes!("world.mcworld"), "db/")?;
let db = Db::open_with(files, Options::default()).await?;
```

## Features

| Feature | What it does |
| --- | --- |
| `zstd` | Registers the zstd compressor under id `2`. |
| `zlib` | Adds `ZlibCompressor` (id `2`) and `RawDeflateCompressor` (id `4`), the codecs of Bedrock worlds; neither is registered by default. |
| `mmap` | Adds `unsafe fn StdFiles::new_mapped`, which memory-maps table files instead of reading them with a system call per block, as LevelDB does, and hands reads out as slices of the mapping without copying. Random reads that miss the block cache get much faster. The caller promises that nothing else writes to or truncates a live table file while it is mapped, which would be undefined behavior. `StdFiles::new` never maps. |
| `zip` | `MemFiles::from_zip` reads a database out of a zip archive, such as the `db/` directory of a Minecraft `.mcworld`. Pure Rust deflate. |
| `log-file` | Adds `log_file`, a `tracing-subscriber` layer that writes a database's events to its `LOG` file. |

## License

Apache-2.0.
