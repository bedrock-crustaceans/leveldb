//! The database core, without any I/O, threads or clocks of its own.
//!
//! `leveldb-tokio` and `bevy-leveldb` drive an [`Engine`] with file executors of their own. To run
//! the database inside a loop you already have, do the same: feed it [`Input`]s and drain its
//! [`Output`]s.
//!
//! - [`Input::Request`] submits a [`Request`] under an [`OpId`]; the answer arrives as
//!   [`Output::Done`] with the same id, possibly much later.
//! - [`Output::Io`] asks you to carry out an [`IoRequest`], and to feed the result back as
//!   [`Input::Completed`].
//! - [`Output::Work`] hands you a [`Job`]: the CPU-heavy part of a flush or a compaction (building
//!   and compressing tables). Run it wherever you like, in slices with [`Job::step`] when you have
//!   time to spare or with [`Job::run`] on any thread, and feed every result back as
//!   [`Input::Work`] with the same id and a [`JobReport`]: a table a compaction streams out,
//!   ranges it would like soon, the job waiting for data, or its final output. A compaction
//!   reads its input tables a range at a time: when it needs data it returns [`JobStep::Wait`],
//!   you hand it back as [`JobReport::Wait`], and the engine reads the data and hands it out
//!   again as [`Output::Work`]. When it has used about half a range it returns
//!   [`JobStep::ReadAhead`] without stopping; forward it as [`JobReport::ReadAhead`] and keep
//!   stepping, and the engine hands the data over at the next wait. `Input::Work(id, job.run())`
//!   does all of this for you: `run` also comes back as a wait after each output table, so the
//!   engine writes tables while the job keeps merging, and you may switch between `run` and
//!   `step` on one job. The engine stays the only owner of the database's state, and the flush or
//!   compaction waits until the job is done. A [`Job`] is `Send`, so it may run on another thread
//!   while the engine keeps serving.
//! - [`Output::Abandon`] says the engine no longer wants the result of a job: the database
//!   closed without flushing, failed, or dropped a compaction. Stop and drop that job. You never
//!   need to ask whether a job still matters, and a late report for it is ignored.
//! - [`Engine::deadline`] is the instant the engine wants to hear from you next, if any: it slows
//!   writers down while level 0 is crowded and retries a database lock that is still held, for up
//!   to [`Options::lock_retry`](crate::Options::lock_retry). After polling, sleep until it and
//!   send [`Input::Tick`]. You keep no timer of your own: the engine ignores an early or stale
//!   tick, and clears the deadline when it closes or fails.
//! - [`Engine::open`] and [`Engine::handle`] take the current time, which the engine uses for
//!   statistics and as the base of its deadline. It never reads the clock itself.
//!
//! # Closing
//!
//! [`Request::Close`] stops the engine accepting requests and answers [`Response::Closed`] only
//! once the database lock is released. Until then it finishes what is already under way and fails
//! what is still waiting with [`ErrorKind::Closed`](crate::ErrorKind::Closed); see the request
//! for the details. Once the lock is released the engine never asks for storage again, so a caller
//! may drop its backend as soon as it sees the answer. Feed the engine the completions of
//! [`Output::Io`] it asked for until then, and keep running the [`Job`] of a flush if the close
//! flushes. The result of any other job is ignored.
//!
//! # Ordering
//!
//! The engine answers reads from the writes it has applied. A write is applied when its
//! [`Output::Done`] is emitted. A request submitted after a write whose answer has not been
//! emitted yet observes only the writes already applied, so a caller that needs to read its own
//! write waits for the answer first. Only the stalls make a write wait: while a frozen memtable
//! is being flushed and the next one fills, writes queue behind the [`Output::Work`] of the flush
//! and are answered in order once its job is done. A driver that finishes flush jobs as soon as
//! they are handed out never leaves a write waiting.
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

pub use self::core::{
    Engine, Input, IterId, IterStep, MAX_STEP_ENTRIES, OpId, Output, Request, Response,
};
pub use self::io::{FileId, IoClass, IoDone, IoId, IoRequest, IoResult};
pub use self::job_queue::{JobLane, JobQueue};
pub use self::ops::{Ops, Routed};
pub use self::reply::FromResponse;
pub use self::snapshot::Snapshot;
pub use self::time::Time;
pub use self::urgency::Urgency;
pub use self::work::{Job, JobKind, JobOutput, JobReport, JobStep, ReadAhead, TableOutput, WorkId};
pub use crate::versions::filename::parse_file_name;
pub use bytes::Bytes;

mod close;
mod compact;
pub(crate) mod core;
#[cfg(test)]
mod driver;
mod drop_filter;
pub(crate) mod flush;
mod get;
pub(crate) mod io;
mod iter;
mod iter_driver;
mod job_queue;
#[cfg(test)]
mod known_bugs;
pub(crate) mod manifest;
mod manual;
pub(crate) mod memtable;
mod memtables;
mod merging_iter;
mod needs;
mod open;
mod ops;
mod props;
mod protocol;
mod reply;
mod request;
mod sampler;
pub(crate) mod sansio;
mod sizes;
pub(crate) mod snapshot;
mod time;
mod urgency;
mod work;
mod write;
pub(crate) mod write_batch;
