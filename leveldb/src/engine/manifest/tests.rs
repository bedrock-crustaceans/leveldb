use crate::engine::Time;
use crate::engine::core::{Input, OpId, Output, Request, Response};
use crate::engine::machine::{Engine, Status};
use crate::engine::test_host::{MemHost, call, open, opts, put};
use crate::options::Durability;
use crate::util::error::ErrorKind;

fn kinds(host: &MemHost) -> Vec<&'static str> {
    host.trace
        .iter()
        .filter_map(|line| {
            if line.ends_with("SyncDir") {
                Some("dir")
            } else if line.contains("Append(Manifest") {
                Some("manifest")
            } else if line.contains("to: Current") {
                Some("current")
            } else {
                None
            }
        })
        .collect()
}

#[test]
fn a_durable_database_syncs_the_directory_before_naming_new_files() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    assert_eq!(kinds(&host), ["manifest", "dir", "current", "dir"]);
    host.trace.clear();
    call(&mut host, &mut engine, 1, put(b"k", b"v")).unwrap();
    call(&mut host, &mut engine, 2, Request::Flush).unwrap();
    assert_eq!(kinds(&host), ["dir", "manifest"]);
}

#[test]
fn without_durability_the_directory_is_never_synced() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts().durability(Durability::None));
    call(&mut host, &mut engine, 1, put(b"k", b"v")).unwrap();
    call(&mut host, &mut engine, 2, Request::Flush).unwrap();
    assert_eq!(host.dir_syncs, 0);
}

#[test]
fn a_failed_directory_sync_fails_the_open() {
    let mut host = MemHost::new();
    host.fail_dir_syncs = true;
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    let outputs = host.run(&mut engine);
    assert!(
        matches!(outputs.first(), Some(Output::Ready(Err(e))) if e.kind() == ErrorKind::Io),
        "{outputs:?}"
    );
}

#[test]
fn a_failed_directory_sync_latches_the_engine() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    host.fail_dir_syncs = true;
    call(&mut host, &mut engine, 1, put(b"k", b"v")).unwrap();
    let flushed = call(&mut host, &mut engine, 2, Request::Flush);
    assert_eq!(flushed.unwrap_err().kind(), ErrorKind::Io);
    assert!(matches!(engine.status(), Status::Degraded(e) if e.kind() == ErrorKind::Io));
    let read = Request::get(b"k", None, crate::ReadOptions::default());
    let value = call(&mut host, &mut engine, 4, read).unwrap();
    assert_eq!(value, Response::Value(Some(b"v".to_vec())));
    let put = call(&mut host, &mut engine, 3, put(b"k", b"w"));
    assert_eq!(put.unwrap_err().kind(), ErrorKind::Io);
}

#[test]
fn a_failed_directory_sync_fails_the_first_sync_write_after_a_switch() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    host.hold = Some(crate::engine::work::JobKind::Flush);
    engine.handle(Time::ZERO, Input::Request(OpId(2), Request::Flush));
    host.run(&mut engine);
    assert!(!host.held.is_empty());
    host.fail_dir_syncs = true;
    let written = call(&mut host, &mut engine, 3, put(b"b", b"2"));
    assert_eq!(written.unwrap_err().kind(), ErrorKind::Io);
}
