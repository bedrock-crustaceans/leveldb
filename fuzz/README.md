# Fuzzing

cargo-fuzz targets for the sans-io core. The crate is excluded from the workspace and needs a nightly toolchain and Linux or macOS.

The core exposes its internal decoders to the targets through `leveldb::fuzzing`, which only exists when `--cfg fuzzing` is set (cargo-fuzz sets it).

| Target | Input |
| --- | --- |
| `table` | mode byte plus a table file, read through every iterator and block path |
| `log` | mode byte plus a log or MANIFEST byte stream fed to the log decoder in chunks |
| `edit_batch` | mode byte plus a `VersionEdit` or `WriteBatch` encoding |
| `engine` | a database image (tables, log, MANIFEST) opened by the engine, scanned, then driven through flushes, compactions, `compact_range`, seeks, snapshots and properties; an optional trailing byte selects an encoding compressor, parallel parts, small files and small level sizes |
| `repair` | the same image plus a second log, table and MANIFEST, rebuilt by `Repair` and then opened, scanned and compacted |

```sh
cargo install cargo-fuzz
cd fuzz
cargo +nightly fuzz build
cargo +nightly fuzz run table seeds/table -- -max_total_time=60
cargo +nightly fuzz run log seeds/log
cargo +nightly fuzz run edit_batch seeds/edit_batch
cargo +nightly fuzz run engine seeds/engine
cargo +nightly fuzz run repair seeds/repair
```

Regenerate the seed corpus with `cargo run --bin seeds -- seeds`.

Check that the crate compiles without cargo-fuzz:

```sh
cd fuzz
RUSTFLAGS="--cfg fuzzing" cargo +nightly check --bins
```
