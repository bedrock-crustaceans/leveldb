# leveldb

The sans-io LevelDB engine. It does no IO, starts no threads and never reads the clock.

Most users want a host crate instead: [`leveldb-tokio`](https://crates.io/crates/leveldb-tokio) or [`bevy-leveldb`](https://crates.io/crates/bevy-leveldb). Use this crate directly to run the database in a loop of your own.

## What is in it

- `engine::Engine`: the database as a state machine.
- `Repair` and `Destroy`: the same idea for repairing and deleting a database.
- `Options`, compressors, `WriteBatch`, `Snapshot`, `Property`, `Error`, and paging helpers in `cursor`.

## Driving the engine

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

`Time` is nanoseconds since any epoch the host picks.

## Writing a host

The engine decides, the host executes. A host needs the engine, a clock and something that runs file operations.

1. **Open.** Call `Engine::open(options, now)`, then alternate `poll()` and `handle(now, input)`. Requests sent before `Output::Ready` wait for the open to finish.
2. **File operations.** Run each `Output::Io(id, request, class)` and answer with `Input::Completed(id, result)`.
   - `IoClass::Inline` operations (log and MANIFEST appends, closes, unlocks) are cheap enough for the driving thread. `Pooled` ones (syncs, opens, disk reads, table writes) belong on a worker. Running everything in one place is also correct.
   - Outstanding operations may run in parallel and finish in any order. The engine never issues two that conflict.
   - `Open`, `OpenAppend` and `Create` give you a handle to keep until the matching `Close`, so a plain map is enough. If a `Read`, `Append` or `Sync` names a file you hold no handle for, fail it; do not open one yourself.
   - Answer an `Append` with `IoDone::Appended(buffer)` to give the buffer back for reuse, or `IoDone::Done` if you keep it.
3. **Jobs.** `Output::Work(id, job)` is CPU work: a flush, a compaction or a block decode. Run it anywhere. `job.run()` runs it to the end; `job.step()` does one small unit (64 entries or 64 KiB) so you can stop at a time budget. Send every report back as `Input::Work(id, report)`.
   - `step()` returns `JobStep::{More, Wait, Report(report)}`. Forward a `Report` as it is and keep stepping until it is `JobReport::Done`; `JobReport::ReadAhead` asks for data the job will need soon.
   - On `JobStep::Wait` the compaction needs more input: send `JobReport::Wait(job)`. The engine reads the data and hands the job out again as `Output::Work`.
   - Decode jobs are what reads wait on, so run them before flushes and compactions.
   - On `Output::Abandon(id)`, drop the job. Late reports for it are ignored.
4. **Continue.** Answer `Output::Continue` with `Input::Continue`, preferably after other pending work. The engine uses it to split long work across `handle` calls.
5. **Time.** After polling, if `engine.deadline()` is `Some(t)`, send `Input::Tick` at `t`. This is how writers are slowed and a held lock is retried. Early ticks are ignored.
6. **Answers.** `Output::Done(op, result)` answers a request. A write is applied once it is answered. Send `Request::ReleaseSnapshot` and `Request::CloseIterator` when the caller drops a snapshot or iterator.
7. **Close.** Send `Request::Close { flush }` and keep running file operations until it is answered. The lock is released by then.
8. **Failures.** After a failed flush, compaction or log write, `engine.status()` is `Status::Degraded(error)`: reads still work, but every write fails until the database is opened again. Show this to your callers, since `engine.can_write()` alone looks like a full write queue.

`Repair` and `Destroy` use the same file operations: feed them `MaintenanceInput::Completed(id, result)` and poll `MaintenanceOutput::{Io, Working, Finished}`.

`leveldb-tokio` and `bevy-leveldb` are complete hosts to learn from.

## Notes

- `Options::create_if_missing` is `false` by default, as in LevelDB. Opening a missing database then fails with `ErrorKind::NotFound`.
- `Durability::Full` (the default) syncs tables, the MANIFEST and `CURRENT` before using them, and the log for writes that ask for it. `Durability::None` never syncs.
- Logging goes through `tracing` under the `leveldb` target.

## Compression

Snappy by default. Each block stores the id of its compressor.

| Id | Compressor | |
| --- | --- | --- |
| `0` | none | always |
| `1` | `SnappyCompressor` | default |
| `2` | `ZlibCompressor` | `zlib` feature |
| `2` | `ZstdCompressor` | `zstd` feature |
| `4` | `RawDeflateCompressor` | `zlib` feature |

## License

Apache-2.0.
