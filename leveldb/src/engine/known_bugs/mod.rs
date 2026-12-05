#![allow(clippy::pedantic)]

mod close;
mod format;
mod ids;
mod iter;
mod options;
mod recovery;

use crate::engine::core::{Engine, Input, OpId, Output, Request, Response};
use crate::engine::driver::{MemHost, call, open, opts, put};
use crate::engine::io::IoRequest;
use crate::engine::work::JobKind;
use crate::engine::write_batch::WriteBatch;
use crate::options::Options;
use crate::util::error::{Error, Result};
use crate::versions::filename::ParsedName;
use std::time::Instant;

fn submit(engine: &mut Engine, id: u64, request: Request) {
    engine.handle(Instant::now(), Input::Request(OpId(id), request));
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

fn table_count(driver: &MemHost) -> usize {
    driver
        .files
        .keys()
        .filter(|f| matches!(f, ParsedName::Table(_)))
        .count()
}

fn crash_copy(driver: &MemHost) -> MemHost {
    let mut next = MemHost::new();
    next.files = driver.files.clone();
    next
}

fn try_open(driver: &mut MemHost, opt: Options) -> Result<Engine> {
    let mut engine = Engine::open(opt, Instant::now())?;
    match driver.run(&mut engine).into_iter().next() {
        Some(Output::Ready(Ok(()))) => Ok(engine),
        Some(Output::Ready(Err(e))) => Err(e),
        other => panic!("unexpected {other:?}"),
    }
}

fn write_kv(driver: &mut MemHost, engine: &mut Engine, id: u64, key: &str, value: &str) {
    let mut batch = WriteBatch::new();
    batch.put(key.as_bytes(), value.as_bytes());
    call(driver, engine, id, Request::Write { batch, sync: false }).unwrap();
}

fn cold(driver: &mut MemHost, count: usize) -> Engine {
    let mut engine = open(driver, small_buffer());
    for i in 0..count {
        call(driver, &mut engine, i as u64, put(&key(i), &[b'v'; 64])).unwrap();
    }
    drop(engine);
    driver.locked = false;
    open(driver, small_buffer())
}

fn fill_until_compaction_held(driver: &mut MemHost, engine: &mut Engine) -> u64 {
    let mut round = 0_u64;
    while driver.held.is_empty() {
        let key = format!("key{:05}", round % 300);
        let text = format!("v{round}-{}", "p".repeat(40));
        write_kv(driver, engine, round, &key, &text);
        round += 1;
    }
    round
}

fn is_table_create(r: &IoRequest) -> bool {
    matches!(r, IoRequest::Create(ParsedName::Table(_)))
}

fn run_until_compaction_output_create(driver: &mut MemHost, engine: &mut Engine) -> Vec<Output> {
    driver.hold = None;
    driver.defer = true;
    let mut outputs = driver.release_jobs(engine);
    loop {
        if driver.deferred.iter().any(|(_, r)| is_table_create(r)) {
            return outputs;
        }
        assert!(
            !driver.deferred.is_empty(),
            "no compaction output was created"
        );
        outputs.extend(driver.complete_deferred(engine, 0));
    }
}

fn fail_deferred(
    driver: &mut MemHost,
    engine: &mut Engine,
    pick: fn(&IoRequest) -> bool,
    e: Error,
) -> Vec<Output> {
    let index = driver
        .deferred
        .iter()
        .position(|(_, r)| pick(r))
        .expect("the request is deferred");
    let (id, _) = driver.deferred.remove(index).unwrap();
    engine.handle(Instant::now(), Input::Completed(id, Err(e)));
    driver.run(engine)
}

fn compaction_held_engine() -> (MemHost, Engine, u64) {
    let mut driver = MemHost::new();
    driver.hold = Some(JobKind::Compaction);
    let mut engine = open(&mut driver, small_buffer());
    let round = fill_until_compaction_held(&mut driver, &mut engine);
    call(&mut driver, &mut engine, round + 1, put(b"zzz-last", b"v")).unwrap();
    (driver, engine, round)
}

fn value_of(driver: &mut MemHost, engine: &mut Engine, id: u64, key: &[u8]) -> Option<Vec<u8>> {
    match call(driver, engine, id, crate::engine::driver::get(key)).unwrap() {
        Response::Value(v) => v,
        other => panic!("{other:?}"),
    }
}
