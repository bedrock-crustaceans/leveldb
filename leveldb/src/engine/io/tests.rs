use super::*;
use crate::engine::Time;
use crate::engine::core::{Input, OpId, Output, Request, Response};
use crate::engine::machine::Engine;
use crate::engine::test_host::{MemHost, call, get, open, opts, put};
use crate::options::{NUM_NON_TABLE_CACHE_FILES, Options};
use crate::util::types::FileNum;
use std::collections::{HashMap, VecDeque};

fn log(n: u64) -> FileId {
    FileId::Log(FileNum::of(n))
}

fn emitted(out: &mut VecDeque<Output>) -> Vec<u64> {
    out.drain(..)
        .map(|output| match output {
            Output::Io(id, _, _) => id.0,
            _ => unreachable!(),
        })
        .collect()
}

fn classes(out: &mut VecDeque<Output>) -> Vec<IoClass> {
    out.drain(..)
        .map(|output| match output {
            Output::Io(_, _, class) => class,
            _ => unreachable!(),
        })
        .collect()
}

#[test]
fn only_appends_closes_and_unlocks_are_inline_unless_reads_are_opted_in() {
    let read = || IoRequest::Read {
        file: log(1),
        offset: 0,
        len: 1,
    };
    for inline_reads in [false, true] {
        let mut gate = IoGate::<()>::new(8, inline_reads);
        let mut out = VecDeque::new();
        gate.issue(IoId(1), read(), (), &mut out);
        gate.issue(IoId(2), IoRequest::Append(log(2), vec![1]), (), &mut out);
        gate.issue(IoId(3), IoRequest::Sync(log(3)), (), &mut out);
        gate.issue(IoId(4), IoRequest::Close(log(4)), (), &mut out);
        gate.issue(IoId(5), IoRequest::ReadAll(log(5)), (), &mut out);
        let read_class = if inline_reads {
            IoClass::Inline
        } else {
            IoClass::Pooled
        };
        assert_eq!(
            classes(&mut out),
            [
                read_class,
                IoClass::Inline,
                IoClass::Pooled,
                IoClass::Inline,
                IoClass::Pooled
            ]
        );
    }
    assert_eq!(IoClass::of(&IoRequest::Unlock, false), IoClass::Inline);
    assert_eq!(IoClass::of(&IoRequest::SyncDir, true), IoClass::Pooled);
    let table = FileId::Table(FileNum::new(7).expect("file number"));
    assert_eq!(
        IoClass::of(&IoRequest::Append(table, vec![1]), true),
        IoClass::Pooled
    );
    assert_eq!(
        IoClass::of(&IoRequest::Append(log(3), vec![1]), false),
        IoClass::Inline
    );
}

#[test]
fn engine_marks_reads_inline_when_the_options_ask() {
    for inline_reads in [false, true] {
        let opt = opts().inline_reads(inline_reads);
        let engine = Engine::open(opt, Time::ZERO).expect("open");
        assert_eq!(engine.ox.gate.inline_reads, inline_reads);
    }
}

#[test]
fn gate_holds_conflicting_requests_in_order_and_overlaps_the_rest() {
    let mut gate = IoGate::<()>::new(8, false);
    let mut out = VecDeque::new();
    gate.submit(
        IoId(1),
        IoRequest::Read {
            file: log(1),
            offset: 0,
            len: 1,
        },
        (),
    );
    gate.submit(IoId(2), IoRequest::ReadAll(log(1)), ());
    gate.submit(IoId(3), IoRequest::Close(log(1)), ());
    gate.submit(
        IoId(4),
        IoRequest::Read {
            file: log(1),
            offset: 0,
            len: 1,
        },
        (),
    );
    gate.submit(IoId(5), IoRequest::Append(log(2), vec![1]), ());
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [1, 2, 5]);
    gate.finish(IoId(1), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), Vec::<u64>::new());
    gate.finish(IoId(2), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [3]);
    gate.finish(IoId(3), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [4]);
}

#[test]
fn a_failed_open_cancels_only_what_was_queued_before_a_reopen() {
    let mut gate = IoGate::<()>::new(8, false);
    let mut out = VecDeque::new();
    let read = |n| IoRequest::Read {
        file: log(n),
        offset: 0,
        len: 1,
    };
    gate.issue(IoId(1), IoRequest::Open(log(1)), (), &mut out);
    gate.submit(IoId(2), read(1), ());
    gate.submit(IoId(3), IoRequest::Close(log(1)), ());
    gate.submit(IoId(4), IoRequest::Open(log(1)), ());
    gate.submit(IoId(5), read(1), ());
    gate.submit(IoId(6), IoRequest::Close(log(1)), ());
    assert_eq!(emitted(&mut out), [1]);
    gate.finish(IoId(1), false);
    let (cancelled, reopened) = gate.open_failed(log(1));
    let cancelled: Vec<u64> = cancelled.into_iter().map(|(id, ())| id.0).collect();
    assert_eq!(cancelled, [2, 3]);
    assert!(reopened);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [4]);
    gate.finish(IoId(4), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [5]);
    gate.finish(IoId(5), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [6]);
    assert!(!gate.open_failed(log(2)).1);
}

#[test]
fn gate_releases_many_reads_queued_behind_one_open_in_order() {
    let mut gate = IoGate::<()>::new(8, false);
    let mut out = VecDeque::new();
    gate.submit(IoId(1), IoRequest::Open(log(1)), ());
    for id in 2..=5001 {
        let request = IoRequest::Read {
            file: log(1),
            offset: id,
            len: 1,
        };
        gate.submit(IoId(id), request, ());
    }
    gate.submit(IoId(6000), IoRequest::Close(log(1)), ());
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [1]);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), Vec::<u64>::new());
    gate.finish(IoId(1), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), (2..=5001).collect::<Vec<u64>>());
    for id in 2..=5001 {
        gate.finish(IoId(id), true);
    }
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [6000]);
}

#[test]
fn gate_runs_a_barrier_alone_and_in_order() {
    let mut gate = IoGate::<()>::new(8, false);
    let mut out = VecDeque::new();
    gate.submit(IoId(1), IoRequest::Append(log(1), vec![1]), ());
    gate.submit(IoId(2), IoRequest::List, ());
    gate.submit(IoId(3), IoRequest::Append(log(2), vec![1]), ());
    gate.submit(IoId(4), IoRequest::Append(log(3), vec![1]), ());
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [1]);
    gate.finish(IoId(1), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [2]);
    gate.finish(IoId(2), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [3, 4]);
}

fn settle(
    host: &mut MemHost,
    engine: &mut Engine,
    done: &mut HashMap<OpId, Result<Response>>,
    reversed: bool,
) {
    loop {
        for output in host.run(engine) {
            if let Output::Done(op, result) = output {
                done.insert(op, result);
            }
        }
        if host.deferred.is_empty() {
            return;
        }
        let index = if reversed { host.deferred.len() - 1 } else { 0 };
        for output in host.complete_deferred(engine, index) {
            if let Output::Done(op, result) = output {
                done.insert(op, result);
            }
        }
    }
}

fn open_reversed(host: &mut MemHost, opt: Options) -> Engine {
    let mut engine = Engine::open(opt, Time::ZERO).unwrap();
    let mut done = HashMap::new();
    settle(host, &mut engine, &mut done, true);
    engine
}

fn submit_all(
    host: &mut MemHost,
    engine: &mut Engine,
    requests: Vec<(u64, Request)>,
) -> HashMap<OpId, Result<Response>> {
    for (id, request) in requests {
        engine.handle(Time::ZERO, Input::Request(OpId(id), request));
    }
    let mut done = HashMap::new();
    settle(host, engine, &mut done, true);
    done
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

#[test]
fn everything_works_when_the_host_completes_requests_in_reverse() {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    let mut host = MemHost::new();
    host.defer = true;
    let mut engine = open_reversed(&mut host, opt.clone());
    let writes = (0..300)
        .map(|i| (i as u64, put(&key(i), &[b'v'; 64])))
        .collect();
    let done = submit_all(&mut host, &mut engine, writes);
    assert!(
        done.values()
            .all(|result| matches!(result, Ok(Response::Written)))
    );
    let done = submit_all(
        &mut host,
        &mut engine,
        vec![
            (1000, Request::Flush),
            (
                1001,
                Request::CompactRange {
                    from: None,
                    to: None,
                },
            ),
        ],
    );
    assert!(matches!(done[&OpId(1000)], Ok(Response::Flushed)));
    assert!(matches!(done[&OpId(1001)], Ok(Response::Compacted)));
    let reads = (0..300).map(|i| (2000 + i as u64, get(&key(i)))).collect();
    let done = submit_all(&mut host, &mut engine, reads);
    for i in 0..300_u64 {
        assert!(
            matches!(&done[&OpId(2000 + i)], Ok(Response::Value(Some(v))) if v == &[b'v'; 64]),
            "key {i}"
        );
    }
    let done = submit_all(
        &mut host,
        &mut engine,
        vec![(3000, Request::Close { flush: true })],
    );
    assert!(matches!(done[&OpId(3000)], Ok(Response::Closed)));
    assert!(host.open.is_empty());
    let mut engine = open_reversed(&mut host, opt);
    let reads = (0..300).map(|i| (i as u64, get(&key(i)))).collect();
    let done = submit_all(&mut host, &mut engine, reads);
    for i in 0..300_u64 {
        assert!(
            matches!(&done[&OpId(i)], Ok(Response::Value(Some(_)))),
            "key {i}"
        );
    }
    let done = submit_all(
        &mut host,
        &mut engine,
        vec![(3000, Request::Close { flush: false })],
    );
    assert!(matches!(done[&OpId(3000)], Ok(Response::Closed)));
    assert!(host.open.is_empty());
}

#[test]
fn open_handles_stay_within_the_table_cache_and_are_balanced() {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    opt.max_file_size = 4096;
    opt.max_open_files = NUM_NON_TABLE_CACHE_FILES + 64;
    let mut host = MemHost::new();
    let mut engine = Engine::open(opt.clone(), Time::ZERO).unwrap();
    let mut done = HashMap::new();
    settle(&mut host, &mut engine, &mut done, false);
    for i in 0..3000 {
        call(&mut host, &mut engine, i as u64, put(&key(i), &[b'v'; 64])).unwrap();
    }
    call(&mut host, &mut engine, 1, Request::Close { flush: true }).unwrap();
    host.locked = false;
    let mut engine = Engine::open(opt.clone(), Time::ZERO).unwrap();
    settle(&mut host, &mut engine, &mut done, false);
    let reads = (0..3000).map(|i| (5000 + i as u64, get(&key(i)))).collect();
    let done = submit_all(&mut host, &mut engine, reads);
    assert!(
        done.values()
            .all(|result| matches!(result, Ok(Response::Value(Some(_)))))
    );
    assert!(
        host.opens > 64,
        "{} opens {} files",
        host.opens,
        engine.level_file_count()
    );
    assert!(host.max_open <= 64, "{} handles were open", host.max_open);
    let done = submit_all(
        &mut host,
        &mut engine,
        vec![(9000, Request::Close { flush: false })],
    );
    assert!(matches!(done[&OpId(9000)], Ok(Response::Closed)));
    assert_eq!(host.opens, host.closes);
    assert!(host.open.is_empty());
}

#[test]
fn every_open_create_and_open_append_is_matched_by_a_close() {
    let mut opt = opts();
    opt.write_buffer_size = 4096;
    opt.max_file_size = 4096;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt.clone());
    for i in 0..400 {
        call(&mut host, &mut engine, i as u64, put(&key(i), &[b'v'; 64])).unwrap();
    }
    call(&mut host, &mut engine, 1000, Request::Flush).unwrap();
    call(
        &mut host,
        &mut engine,
        1001,
        Request::CompactRange {
            from: None,
            to: None,
        },
    )
    .unwrap();
    assert!(host.opens > 4);
    assert!(
        host.open
            .iter()
            .all(|file| matches!(file, FileId::Log(_) | FileId::Manifest(_))),
        "{:?}",
        host.open
    );
    call(&mut host, &mut engine, 1002, Request::Close { flush: true }).unwrap();
    assert!(host.open.is_empty());
    assert_eq!(host.opens, host.closes);
}

#[test]
fn reused_logs_and_manifests_are_opened_for_appending_and_closed() {
    let mut opt = opts();
    opt.reuse_logs = true;
    opt.reuse_manifest = true;
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opt.clone());
    call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
    call(&mut host, &mut engine, 2, Request::Close { flush: false }).unwrap();
    let before = host.opens;
    let mut engine = open(&mut host, opt);
    assert!(host.opens > before);
    call(&mut host, &mut engine, 3, put(b"b", b"2")).unwrap();
    call(&mut host, &mut engine, 4, Request::Close { flush: false }).unwrap();
    assert!(host.open.is_empty());
    assert_eq!(host.opens, host.closes);
}

#[test]
fn an_open_starts_a_new_file_when_an_old_one_cannot_be_appended_to() {
    let refusals: [fn(&FileId) -> bool; 3] = [
        |file| matches!(file, FileId::Log(_)),
        |file| matches!(file, FileId::Manifest(_)),
        |_| true,
    ];
    let read =
        |host: &mut MemHost, engine: &mut Engine, key: &[u8]| match call(host, engine, 9, get(key))
        {
            Ok(Response::Value(Some(value))) => value,
            other => panic!("{other:?}"),
        };
    for refuse in refusals {
        let mut opt = opts();
        opt.reuse_logs = true;
        opt.reuse_manifest = true;
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opt.clone());
        call(&mut host, &mut engine, 1, put(b"a", b"1")).unwrap();
        call(&mut host, &mut engine, 2, Request::Close { flush: false }).unwrap();
        let replaced: Vec<FileId> = host
            .files
            .keys()
            .copied()
            .filter(|file| matches!(file, FileId::Log(_) | FileId::Manifest(_)) && refuse(file))
            .collect();
        assert_ne!(replaced, []);

        host.fail_open_append = Some(refuse);
        let mut engine = open(&mut host, opt.clone());
        assert_eq!(read(&mut host, &mut engine, b"a"), b"1");
        call(&mut host, &mut engine, 3, put(b"b", b"2")).unwrap();
        call(&mut host, &mut engine, 4, Request::Close { flush: false }).unwrap();
        assert!(replaced.iter().all(|old| !host.files.contains_key(old)));

        host.fail_open_append = None;
        let mut engine = open(&mut host, opt);
        assert_eq!(read(&mut host, &mut engine, b"a"), b"1");
        assert_eq!(read(&mut host, &mut engine, b"b"), b"2");
        call(&mut host, &mut engine, 5, Request::Close { flush: false }).unwrap();
        assert_eq!(host.opens, host.closes);
    }
}

#[test]
fn gate_counts_only_reading_handles_against_the_budget() {
    let mut gate = IoGate::<()>::new(1, false);
    let mut out = VecDeque::new();
    gate.submit(IoId(1), IoRequest::Create(log(1)), ());
    gate.submit(IoId(2), IoRequest::Open(log(2)), ());
    gate.submit(IoId(3), IoRequest::Close(log(1)), ());
    gate.submit(IoId(4), IoRequest::Open(log(3)), ());
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [1, 2]);
    gate.finish(IoId(1), true);
    gate.finish(IoId(2), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [3]);
    gate.finish(IoId(3), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), Vec::<u64>::new());
    gate.submit(IoId(5), IoRequest::Close(log(2)), ());
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [5]);
    gate.finish(IoId(5), true);
    gate.release(&mut out);
    assert_eq!(emitted(&mut out), [4]);
}

#[test]
fn gate_work_stays_linear_for_many_held_requests_on_distinct_files() {
    let count = 5000u64;
    let mut gate = IoGate::<()>::new(1, false);
    for n in 0..count {
        gate.submit(IoId(n), IoRequest::Open(log(n + 1)), ());
    }
    for n in 0..count {
        gate.submit(IoId(count + n), IoRequest::Close(log(n + 1)), ());
    }
    let mut done = 0u64;
    let mut order = Vec::new();
    let mut running = VecDeque::new();
    gate.release_with(|id, _, _| running.push_back(id));
    while let Some(id) = running.pop_front() {
        order.push(id.0);
        done += 1;
        gate.finish(id, true);
        gate.release_with(|id, _, _| running.push_back(id));
    }
    assert_eq!(done, 2 * count);
    let expected: Vec<u64> = (0..count).flat_map(|n| [n, count + n]).collect();
    assert_eq!(order, expected);
    assert_eq!(gate.pending(), 0);
    assert!(
        gate.steps <= 12 * count,
        "{} steps for {count} requests",
        gate.steps
    );
}

fn script_requests(mut script: FileScript) -> Vec<String> {
    let mut seen = Vec::new();
    while let Some(request) = script.next_request() {
        seen.push(match request {
            IoRequest::Create(_) => "create".to_string(),
            IoRequest::OpenAppend(_) => "open_append".to_string(),
            IoRequest::Append(_, bytes) => format!("append {}", bytes.len()),
            IoRequest::Sync(_) => "sync".to_string(),
            IoRequest::Close(_) => "close".to_string(),
            IoRequest::Rename { .. } => "rename".to_string(),
            _ => "other".to_string(),
        });
    }
    seen
}

fn chunks(sizes: &[usize]) -> Chunks {
    Chunks {
        parts: sizes.iter().map(|size| vec![0; *size]).collect(),
        len: sizes.iter().sum(),
    }
}

#[test]
fn chunk_sink_emits_owned_chunks_of_at_most_the_chunk_size() {
    use std::io::Write;
    let mut sink = ChunkSink::new(16);
    sink.write_all(&vec![1; IO_CHUNK / 2]).unwrap();
    sink.write_all(&vec![2; IO_CHUNK * 2]).unwrap();
    sink.write_all(&[3; 7]).unwrap();
    let chunks = sink.into_chunks();
    let sizes: Vec<usize> = chunks.parts.iter().map(Vec::len).collect();
    assert_eq!(sizes, [IO_CHUNK, IO_CHUNK, IO_CHUNK / 2 + 7]);
    assert_eq!(chunks.len(), IO_CHUNK * 5 / 2 + 7);
    assert!(chunks.concat()[IO_CHUNK / 2..].starts_with(&[2]));
}

#[test]
fn file_script_syncs_once_at_the_end_and_closes_before_the_rename() {
    let script = FileScript::new(log(1), vec![0; IO_CHUNK + 5])
        .creating()
        .syncing(Syncs::AtEnd)
        .closing()
        .then(IoRequest::Rename {
            from: log(1),
            to: log(2),
        });
    let expected = [
        "create".to_string(),
        format!("append {}", IO_CHUNK + 5),
        "sync".to_string(),
        "close".to_string(),
        "rename".to_string(),
    ];
    assert_eq!(script_requests(script), expected);
}

#[test]
fn file_script_syncs_after_every_chunk_when_asked() {
    let script = FileScript::new(log(1), chunks(&[IO_CHUNK, 5]))
        .syncing(Syncs::EachChunk)
        .closing();
    let expected = [
        format!("append {IO_CHUNK}"),
        "sync".to_string(),
        "append 5".to_string(),
        "sync".to_string(),
        "close".to_string(),
    ];
    assert_eq!(script_requests(script), expected);
}

#[test]
fn file_script_sends_each_chunk_as_its_own_append_without_syncs() {
    let script = FileScript::new(log(1), chunks(&[IO_CHUNK, IO_CHUNK, 3]))
        .appending()
        .syncing(Syncs::Never);
    assert_eq!(
        script_requests(script),
        [
            "open_append".to_string(),
            format!("append {IO_CHUNK}"),
            format!("append {IO_CHUNK}"),
            "append 3".to_string()
        ]
    );
}

#[test]
fn file_script_never_syncs_without_durability_and_sends_data_whole() {
    let script = FileScript::new(log(1), vec![0; IO_CHUNK * 2])
        .appending()
        .syncing(Syncs::Never);
    assert_eq!(
        script_requests(script),
        [
            "open_append".to_string(),
            format!("append {}", IO_CHUNK * 2)
        ]
    );
}
