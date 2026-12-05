# leveldb

The sans-io core of a LevelDB implementation in pure Rust, with no I/O, threads or clock of its own. It reads and writes the on-disk format of [Google's LevelDB](https://github.com/google/leveldb). Part of the [bedrock-crustaceans](https://github.com/bedrock-crustaceans) ecosystem; see the [repository README](https://github.com/bedrock-crustaceans/leveldb) for the whole family.

## Role

This crate holds everything that is not tied to a thread, a runtime or a file system:

- `engine::Engine`, the database as a state machine. You feed it requests, file results, finished jobs and the time, and it tells you which file operations to perform, which jobs to run, what to answer and how long to delay writers. It performs no I/O, starts no threads and never reads a clock.
- `Repair` and `Destroy`, handle/poll machines over the same file operations.
- `Options`, compressors, `WriteBatch`, `Snapshot`, `Property`, `Error` and the pure paging helpers in `cursor`.

The other crates drive the engine with their own file executors and offer an idiomatic handle: [`leveldb-tokio`](../leveldb-tokio) (an async `Db`) and [`bevy-leveldb`](../bevy-leveldb) (a `LevelDb` resource). Depend on `leveldb` alone to embed the database in a loop of your own.

## Driving it

```rust,no_run
use leveldb::engine::{Engine, Input, IoRequest, IoResult, OpId, Output, Request, Time};
use leveldb::{Options, ReadOptions};

fn execute(request: IoRequest) -> IoResult {
    unimplemented!("carry out {request:?} on your files")
}

let now = Time::ZERO;
let mut engine = Engine::open(Options::default().create_if_missing(true), now).unwrap();
engine.handle(now, Input::Request(OpId(1), Request::get(b"key", None, ReadOptions::default())));
while let Some(output) = engine.poll() {
    match output {
        Output::Io(id, request, _) => engine.handle(now, Input::Completed(id, execute(request))),
        Output::Work(id, job) => engine.handle(now, Input::Work(id, job.run())),
        Output::Abandon(_) => {}
        Output::Continue => engine.handle(now, Input::Continue),
        Output::Ready(result) => result.unwrap(),
        Output::Done(op, answer) => println!("{op:?}: {answer:?}"),
    }
}
```

The engine never blocks and does no I/O. The `leveldb::engine` module documentation describes the complete input and output loop.

## Writing a host

A host owns the engine by `&mut`, a clock and a dumb executor for file operations. The core decides, the host executes:

1. Open with `Engine::open(options, now)`, then loop on `poll()` and feed results back with `handle(now, input)`. Requests submitted before `Output::Ready` wait for the open.
2. Carry out each `Output::Io(id, request, class)` and answer with `Input::Completed(id, result)`. The `IoClass` says where: `Inline` requests (log and MANIFEST appends, closes, unlocks, and reads with `Options::inline_reads`) are cheap enough for the thread that drives the engine, `Pooled` ones (syncs, opens, disk reads, table writes) belong on a worker; a host that runs everything in one place is still correct. Every outstanding request may run concurrently with the others and complete in any order; the engine holds back what conflicts. `IoRequest::Open(file)` (reading), `OpenAppend(file)` and `Create(file)` (writing) give you a handle to keep until the matching `Close(file)`, so plain maps are enough. `Read` needs a handle from `Open`, `Append` and `Sync` one from `Create` or `OpenAppend`; fail the request if you hold none instead of opening one yourself. Answer an `Append` with `IoDone::Appended(buffer)`, handing back the `Vec` it carried once written, so the engine reuses it for later writes; `IoDone::Done` is also accepted, and is right for a host that keeps the buffer. A table is one `Append` of the whole buffer, or 256 KiB pieces with `sync_each_chunk`. `ReadAll` needs no handle. Writing handles do not count against `max_open_files`: the engine closes them promptly, and none is open after `Unlock`.
3. Run each `Output::Work(id, job)` anywhere. `job.step()` does one bounded unit with no clock and returns `JobStep::More`, `JobStep::Output`, `JobStep::ReadAhead`, `JobStep::Wait` or `JobStep::Done`, so you can budget it against your own deadline; `job.run()` runs it until it is done or waits. Report everything with one input, `Input::Work(id, report)`: `JobReport::Output` for each table a stepped compaction streams out, `JobReport::Wait(job)` when a compaction needs part of an input table (the engine reads the data and hands the job out again as `Output::Work`), `JobReport::ReadAhead` for ranges a stepped compaction wants soon (`JobStep::ReadAhead`; keep stepping, the engine hands the data over at the next wait), and `JobReport::Done` at the end. `Input::Work(id, job.run())` covers all of this. On `Output::Abandon(id)` stop stepping that job and drop it; a late report for it is ignored, and you never poll whether a job still matters.
4. Answer `Output::Continue` with `Input::Continue`, ideally after the other work at hand, as you would complete an I/O at once. The engine emits it when it stops a long piece of work, such as an iterator step over many deleted entries or the requests queued while opening, so that no single `handle` call runs long; at most one is outstanding.
5. After polling, sleep until `engine.deadline()` if it is `Some(t)` and send `Input::Tick`; keep no timer of your own. The engine slows writers while level 0 is crowded and retries a database lock that is still held (for `Options::lock_retry`, 100 ms by default) this way. It ignores early or stale ticks and clears the deadline on close and on failure.
6. Answer requests with `Output::Done(op, result)`. A write is applied when its answer is emitted, so read your own write after its answer. Release a `Snapshot` with `Request::ReleaseSnapshot` and an iterator with `Request::CloseIterator` when the caller drops them.
7. Close with `Request::Close { flush }` and keep completing `Output::Io` until it answers; the lock is released by then.

`Repair` and `Destroy` are separate machines over the same `IoRequest` protocol: feed them `MaintenanceInput::Completed(id, result)` and drain `MaintenanceOutput::{Io, Working, Finished}`. `Working` means a bounded unit of CPU work ran and the machine should be polled again.

`leveldb-tokio` and `bevy-leveldb` are two complete hosts to read.

## Things to know

- `Options::create_if_missing` defaults to `false`, as in LevelDB.
- `Options::durability` is `Durability::Full` by default: tables, the MANIFEST and `CURRENT` are synced before they are relied on, and the write-ahead log is synced for writes that ask for it. `Durability::None` skips every fsync.
- `Request::Close` flushes (or not) and releases the lock before it answers.
- Diagnostics go through `tracing`, under the `leveldb` target.
- Blocks are compressed with Snappy by default, as in LevelDB. `Options::compressor` selects another compressor, `Options::no_compression` turns it off, and `Options::register_compressor` makes a codec readable. Reading goes by the type byte stored with each block.

| Id | Compressor | Availability |
| --- | --- | --- |
| `0` | none | always |
| `1` | `SnappyCompressor` | default |
| `2` | `ZlibCompressor` | `zlib` feature, registered by hand |
| `2` | `ZstdCompressor` | `zstd` feature, registered by hand; shares id `2` with zlib |
| `4` | `RawDeflateCompressor` | `zlib` feature, registered by hand |

## License

Apache-2.0.
