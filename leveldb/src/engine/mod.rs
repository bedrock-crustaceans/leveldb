//! The database core. It does no I/O, starts no threads and reads no clock.
//!
//! A host drives an [`Engine`]: it feeds in [`Input`]s and drains [`Output`]s.
//!
//! - [`Input::Request`] submits a [`Request`] under an [`OpId`]. The answer arrives later as
//!   [`Output::Done`] with the same id.
//! - [`Output::Io`] asks the host to carry out an [`IoRequest`] and feed the result back as
//!   [`Input::Completed`].
//! - [`Output::Work`] hands out a [`Job`], the CPU-heavy part of a flush or compaction. Run it on
//!   any thread, in slices with [`Job::step`] or all at once with [`Job::run`], and feed every
//!   result back as [`Input::Work`] with the same id and a [`JobReport`]. A report is a streamed
//!   table, a request for data or the final output.
//! - A compaction reads its input a range at a time. When it needs data it returns
//!   [`JobStep::Wait`]. Forward it as [`JobReport::Wait`] and the engine hands the job out again
//!   with the data. A [`JobStep::Report`] carries a streamed table or read-ahead request, which
//!   you forward as it is while you keep stepping, or the final output, which ends the job.
//! - `Input::Work(id, job.run())` handles all of this. `run` also waits after each output table, so
//!   the engine writes tables while the job keeps merging. You may switch between `run` and `step`
//!   on one job. A [`Job`] is `Send`.
//! - [`Output::Abandon`] says the engine no longer wants a job's result. Stop and drop the job.
//!   Late reports for it are ignored.
//! - [`Engine::deadline`] is when the engine next wants to hear from the host, if at all. It is used
//!   to slow writers while level 0 is crowded and to retry a held database lock for up to
//!   [`Options::lock_retry`](crate::Options::lock_retry). After polling, sleep until the deadline
//!   and send [`Input::Tick`]. Early or stale ticks are ignored. The deadline is cleared when the
//!   engine closes or fails.
//! - [`Engine::open`] and [`Engine::handle`] take the current time. The engine uses it for
//!   statistics and as the base of its deadline.
//!
//! # Closing
//!
//! [`Request::Close`] stops the engine accepting requests. It answers [`Response::Closed`] once the
//! database lock is released. Until then, keep feeding the completions of [`Output::Io`], and keep
//! running the [`Job`] of a flush if the close flushes. The result of any other job is ignored.
//! After the answer the engine asks for no more I/O, so the backend can be dropped.
//!
//! # Ordering
//!
//! Reads see the writes that have been applied. A write is applied when its [`Output::Done`] is
//! emitted. To read your own write, wait for its answer first.
//!
//! A write waits only during a stall. While a frozen memtable is being flushed and the next one
//! fills, writes queue behind the flush job and are answered in order once it is done.
//!
//! ```no_run
//! use leveldb::engine::{Engine, Input, IoRequest, IoResult, OpId, Output, Request, Response, Time};
//! use leveldb::{Options, WriteBatch};
//!
//! fn execute(request: IoRequest) -> IoResult {
//!     unimplemented!("carry out {request:?} on your files")
//! }
//!
//! fn drive(engine: &mut Engine) -> Vec<(OpId, Response)> {
//!     let now = Time::ZERO;
//!     let mut answers = Vec::new();
//!     while let Some(output) = engine.poll() {
//!         match output {
//!             Output::Io(id, request, _) => engine.handle(now, Input::Completed(id, execute(request))),
//!             Output::Done(op, result) => answers.push((op, result.unwrap())),
//!             Output::Abandon(_) => {}
//!             Output::Continue => engine.handle(now, Input::Continue),
//!             Output::Ready(result) => result.unwrap(),
//!             Output::Work(id, job) => engine.handle(now, Input::Work(id, job.run())),
//!         }
//!     }
//!     answers
//! }
//!
//! let now = Time::ZERO;
//! let mut engine = Engine::open(Options::default().create_if_missing(true), now).unwrap();
//! drive(&mut engine);
//!
//! let mut batch = WriteBatch::new();
//! batch.put(b"key", b"value");
//! engine.handle(now, Input::Request(OpId(1), Request::Write { batch, sync: false }));
//! assert_eq!(drive(&mut engine)[0].1, Response::Written);
//! ```

pub use self::core::{Input, IterId, IterStep, MAX_STEP_ENTRIES, OpId, Output, Request, Response};
pub use self::io::{FileId, IoClass, IoDone, IoId, IoRequest, IoResult, parse_file_name};
pub use self::job_queue::{JobLane, JobQueue};
pub use self::machine::{Engine, Status};
pub use self::ops::{Ops, Routed};
pub use self::reply::FromResponse;
pub use self::snapshot::Snapshot;
pub use self::time::Time;
pub use self::urgency::Urgency;
pub use self::work::{Job, JobKind, JobOutput, JobReport, JobStep, ReadAhead, TableOutput, WorkId};
pub use self::write_gate::{Admitted, WriteGate};
pub use bytes::Bytes;

mod backlog;
mod close;
mod compact;
pub(crate) mod core;
mod drop_filter;
pub(crate) mod flush;
mod get;
mod get_many;
pub(crate) mod io;
mod iter;
mod iter_requests;
mod job_queue;
mod machine;
pub(crate) mod manifest;
mod manual;
pub(crate) mod memtable;
mod memtables;
mod merging_iter;
mod needs;
mod op_queue;
mod open;
mod ops;
mod outbox;
mod props;
mod protocol;
#[cfg(test)]
mod regressions;
mod reply;
mod request;
mod sampler;
mod sizes;
pub(crate) mod snapshot;
#[cfg(test)]
mod test_host;
mod time;
mod urgency;
mod work;
mod write;
pub(crate) mod write_batch;
mod write_gate;
