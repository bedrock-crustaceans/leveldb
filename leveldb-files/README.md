# leveldb-files

The file backends shared by the `leveldb` hosts, [`leveldb-tokio`](https://crates.io/crates/leveldb-tokio) and [`bevy-leveldb`](https://crates.io/crates/bevy-leveldb). Both hosts re-export what their users need, mostly under their `files` module, so most users never depend on this crate directly.

The engine asks for file operations as `IoRequest`s. A host carries them out through a `Files` implementation, with a `Handles` table keeping the open files and producing each `IoResult`.

- `StdFiles` works on a directory.
- `MemFiles` keeps a database in memory.
- Your own `Files` implementation can add a backend. `Arc<F>` and `Box<F>` are `Files` too, and `DynFiles` hides which one is used.
- `repair_files`, `destroy_files` and their `_dir` variants run a repair or destroy to the end on the calling thread; `run_maintenance` drives any such machine.

## In-memory databases

`MemFiles::load(dir)` reads a database from disk, failing with `NotFound` if there is none, and `save(dir)` writes it back safely. `MemFiles::from_named` builds one from `(name, bytes)` pairs. Clones share the same files, and `crash()` returns what a power loss would leave, without unsynced data, creations and renames, so a test can check what survives.

With the `zip` feature, `MemFiles::from_zip` reads a database out of a zip archive, and `from_zip_with` does so within `ZipLimits` on how much is inflated:

```rust,no_run
# fn run() -> leveldb::Result<()> {
use leveldb_files::MemFiles;

let archive: &[u8] = &[];
let files = MemFiles::from_zip(archive, "db")?;
# Ok(())
# }
```

## Features

| Feature | |
| --- | --- |
| `mmap` | `unsafe fn StdFiles::new_mapped`, which memory-maps table files. Faster random reads, but nothing else may write to or truncate a table file while it is mapped. |
| `zip` | `MemFiles::from_zip`, `MemFiles::from_zip_with` and `ZipLimits`. |
| `log-file` | `log_file`, a `tracing-subscriber` layer that writes LevelDB's `LOG` file. |

The hosts forward these three under the same names, and add `zstd` and `zlib` for compression.

## License

Apache-2.0.
