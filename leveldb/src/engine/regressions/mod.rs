#![allow(clippy::pedantic)]

mod close;
mod format;
mod iter;
mod options;
mod recovery;
mod request_ids;

use crate::engine::Time;
use crate::engine::core::{Input, OpId, Output, Request, Response};
use crate::engine::io::FileId;
use crate::engine::io::IoRequest;
use crate::engine::machine::Engine;
use crate::engine::test_host::{MemHost, call, open, opts, put};
use crate::engine::work::JobKind;
use crate::engine::write_batch::WriteBatch;
use crate::options::Options;
use crate::util::error::{Error, Result};

fn submit(engine: &mut Engine, id: u64, request: Request) {
    engine.handle(Time::ZERO, Input::Request(OpId(id), request));
}

fn answer(outputs: &[Output], id: u64) -> Option<&Result<Response>> {
    outputs.iter().find_map(|output| match output {
        Output::Done(op, result) if *op == OpId(id) => Some(result),
        _ => None,
    })
}

fn small_buffer() -> Options {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    opt.max_file_size = 8192;
    opt
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn table_count(host: &MemHost) -> usize {
    host.files
        .keys()
        .filter(|f| matches!(f, FileId::Table(_)))
        .count()
}

fn crash_copy(host: &MemHost) -> MemHost {
    let mut next = MemHost::new();
    next.files = host.files.clone();
    next
}

fn try_open(host: &mut MemHost, opt: Options) -> Result<Engine> {
    let mut engine = Engine::open(opt, Time::ZERO)?;
    match host.run(&mut engine).into_iter().next() {
        Some(Output::Ready(Ok(()))) => Ok(engine),
        Some(Output::Ready(Err(e))) => Err(e),
        other => panic!("unexpected {other:?}"),
    }
}

fn write_kv(host: &mut MemHost, engine: &mut Engine, id: u64, key: &str, value: &str) {
    let mut batch = WriteBatch::new();
    batch.put(key.as_bytes(), value.as_bytes());
    call(host, engine, id, Request::Write { batch, sync: false }).unwrap();
}

fn cold(host: &mut MemHost, count: usize) -> Engine {
    let mut engine = open(host, small_buffer());
    for i in 0..count {
        call(host, &mut engine, i as u64, put(&key(i), &[b'v'; 64])).unwrap();
    }
    drop(engine);
    host.locked = false;
    open(host, small_buffer())
}

fn fill_until_compaction_held(host: &mut MemHost, engine: &mut Engine) -> u64 {
    let mut round = 0_u64;
    while host.held.is_empty() {
        let key = format!("key{:05}", round % 300);
        let text = format!("v{round}-{}", "p".repeat(40));
        write_kv(host, engine, round, &key, &text);
        round += 1;
    }
    round
}

fn is_table_create(r: &IoRequest) -> bool {
    matches!(r, IoRequest::Create(FileId::Table(_)))
}

fn run_until_compaction_output_create(host: &mut MemHost, engine: &mut Engine) -> Vec<Output> {
    host.hold = None;
    host.defer = true;
    let mut outputs = host.release_jobs(engine);
    loop {
        if host.deferred.iter().any(|(_, r)| is_table_create(r)) {
            return outputs;
        }
        assert!(
            !host.deferred.is_empty(),
            "no compaction output was created"
        );
        outputs.extend(host.complete_deferred(engine, 0));
    }
}

fn fail_deferred(
    host: &mut MemHost,
    engine: &mut Engine,
    pick: fn(&IoRequest) -> bool,
    e: Error,
) -> Vec<Output> {
    let index = host
        .deferred
        .iter()
        .position(|(_, r)| pick(r))
        .expect("the request is deferred");
    let (id, _) = host.deferred.remove(index).unwrap();
    engine.handle(Time::ZERO, Input::Completed(id, Err(e)));
    host.run(engine)
}

fn compaction_held_engine() -> (MemHost, Engine, u64) {
    let mut host = MemHost::new();
    host.hold = Some(JobKind::Compaction);
    let mut engine = open(&mut host, small_buffer());
    let round = fill_until_compaction_held(&mut host, &mut engine);
    call(&mut host, &mut engine, round + 1, put(b"zzz-last", b"v")).unwrap();
    (host, engine, round)
}

fn value_of(host: &mut MemHost, engine: &mut Engine, id: u64, key: &[u8]) -> Option<Vec<u8>> {
    match call(host, engine, id, crate::engine::test_host::get(key)).unwrap() {
        Response::Value(v) => v,
        other => panic!("{other:?}"),
    }
}
