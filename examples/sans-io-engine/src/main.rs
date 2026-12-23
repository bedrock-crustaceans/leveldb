//! Drives the sans-io `Engine` by hand against in-memory files.
//!
//! The engine does no IO and starts no threads. A host feeds it requests, performs the file
//! operations it asks for, runs the jobs it hands out and reports the results back. This example
//! is the smallest host that does all of that: one loop, one thread, `MemFiles` for storage.
//! `leveldb-tokio` and `bevy-leveldb` are the same loop with real executors.
//!
//! Run with `cargo run -p sans-io-engine`.

use leveldb::engine::{Engine, Input, OpId, Output, Request, Response, Time};
use leveldb::{Error, ErrorKind, Options, Property, ReadOptions, Result, WriteOptions};
use leveldb_files::{Handles, MemFiles};
use std::time::Instant;

struct Host {
    engine: Engine,
    files: MemFiles,
    handles: Handles<leveldb_files::MemHandle, leveldb_files::MemLock>,
    started: Instant,
    next_op: u64,
}

impl Host {
    fn now(&self) -> Time {
        Time::from_duration(self.started.elapsed())
    }

    fn call(&mut self, request: Request) -> Result<Response> {
        self.next_op += 1;
        let op = OpId(self.next_op);
        self.engine.handle(self.now(), Input::Request(op, request));
        self.run_until_done(op)
    }

    fn run_until_done(&mut self, wanted: OpId) -> Result<Response> {
        loop {
            let Some(output) = self.engine.poll() else {
                self.wait_for_deadline()?;
                continue;
            };
            let now = self.now();
            match output {
                Output::Io(id, request, _class) => {
                    let result = self.handles.execute(&self.files, request);
                    self.engine.handle(now, Input::Completed(id, result));
                }
                Output::Work(id, job) => self.engine.handle(now, Input::Work(id, job.run())),
                Output::Continue => self.engine.handle(now, Input::Continue),
                Output::Done(op, result) if op == wanted => return result,
                Output::Done(..) | Output::Abandon(_) | Output::Ready(_) => {}
            }
        }
    }

    fn wait_for_deadline(&mut self) -> Result<()> {
        let Some(deadline) = self.engine.deadline() else {
            return Err(Error::new(
                ErrorKind::Internal,
                "the engine went quiet without answering",
            ));
        };
        std::thread::sleep(deadline.saturating_since(self.now()));
        self.engine.handle(self.now(), Input::Tick);
        Ok(())
    }
}

fn main() -> Result<()> {
    let options = Options::default().create_if_missing(true);
    let started = Instant::now();
    let engine = Engine::open(options, Time::ZERO)?;
    let mut host = Host {
        engine,
        files: MemFiles::new(),
        handles: Handles::new(),
        started,
        next_op: 0,
    };

    host.call(Request::put("greeting", "hello", WriteOptions::default()))?;
    host.call(Request::put("farewell", "bye", WriteOptions::default()))?;
    host.call(Request::delete("farewell", WriteOptions::default()))?;

    for key in ["greeting", "farewell"] {
        let answer = host.call(Request::get(key, None, ReadOptions::default()))?;
        println!("{key} -> {answer:?}");
    }

    host.call(Request::Flush)?;
    let files = host.call(Request::property(Property::NumFilesAtLevel(0)))?;
    println!("files at level 0 after a flush: {files:?}");

    host.call(Request::Close { flush: true })?;
    let mut names: Vec<_> = host.files.files().into_keys().collect();
    names.sort_by_key(|name| format!("{name:?}"));
    println!("files left in memory: {names:?}");
    Ok(())
}
