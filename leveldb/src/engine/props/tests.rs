use crate::engine::core::{Request, Response};
use crate::engine::machine::Engine;
use crate::engine::test_host::{MemHost, call, open, opts, put};

fn property(host: &mut MemHost, engine: &mut Engine, name: &str) -> Option<String> {
    match call(host, engine, 1 << 20, Request::property_raw(name)).unwrap() {
        Response::Property(value) => value,
        other => panic!("unexpected {other:?}"),
    }
}

fn flushed(host: &mut MemHost, engine: &mut Engine) {
    call(host, engine, 1, put(b"key", &[b'v'; 300])).unwrap();
    call(host, engine, 2, Request::Flush).unwrap();
}

fn number(host: &mut MemHost, engine: &mut Engine, name: &str) -> usize {
    property(host, engine, name).unwrap().parse().unwrap()
}

#[test]
fn unknown_names_and_names_without_the_prefix_are_none() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    for name in ["", "stats", "leveldb.", "leveldb.nothing", "rocksdb.stats"] {
        assert_eq!(property(&mut host, &mut engine, name), None, "{name:?}");
    }
}

#[test]
fn the_file_count_of_a_level_is_a_number_and_bad_levels_are_none() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    flushed(&mut host, &mut engine);
    let total: usize = (0..7)
        .map(|level| {
            let name = format!("leveldb.num-files-at-level{level}");
            number(&mut host, &mut engine, &name)
        })
        .sum();
    assert_eq!(total, 1);
    for bad in ["7", "", "-1", "+1", "x", "01x", "99999999999999999999"] {
        let name = format!("leveldb.num-files-at-level{bad}");
        assert_eq!(property(&mut host, &mut engine, &name), None, "{name}");
    }
}

#[test]
fn sstables_lists_every_level_and_the_files_in_it() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    let empty = property(&mut host, &mut engine, "leveldb.sstables").unwrap();
    assert_eq!(empty.matches("--- level").count(), 7);
    flushed(&mut host, &mut engine);
    let listed = property(&mut host, &mut engine, "leveldb.sstables").unwrap();
    assert!(listed.lines().any(|line| line.starts_with(' ')), "{listed}");
}

#[test]
fn stats_have_a_header_and_a_row_for_each_level_with_files() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    let empty = property(&mut host, &mut engine, "leveldb.stats").unwrap();
    assert!(empty.contains("Compactions"));
    assert_eq!(empty.lines().count(), 3);
    flushed(&mut host, &mut engine);
    let stats = property(&mut host, &mut engine, "leveldb.stats").unwrap();
    assert_eq!(stats.lines().count(), 4, "{stats}");
}

#[test]
fn memory_usage_grows_with_the_memtable() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    let name = "leveldb.approximate-memory-usage";
    let before = number(&mut host, &mut engine, name);
    call(&mut host, &mut engine, 1, put(b"key", &[b'v'; 4000])).unwrap();
    let after = number(&mut host, &mut engine, name);
    assert!(after >= before + 4000, "{before} {after}");
}

#[test]
fn the_block_cache_reports_hits_misses_and_capacity() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    let report = property(&mut host, &mut engine, "leveldb.block-cache").unwrap();
    for field in ["hits 0", "misses 0", "hit-rate 0.0%", "usage 0", "capacity"] {
        assert!(report.contains(field), "{field} in {report}");
    }
}

#[test]
fn iterators_and_snapshots_are_counted_and_capped() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts().max_iterators(2).max_snapshots(1));
    call(&mut host, &mut engine, 1, put(b"k", b"v")).unwrap();
    let count = |host: &mut MemHost, engine: &mut Engine| {
        (
            number(host, engine, "leveldb.num-iterators"),
            number(host, engine, "leveldb.num-snapshots"),
            number(host, engine, "leveldb.memtable-pins"),
        )
    };
    assert_eq!(count(&mut host, &mut engine), (0, 0, 0));
    let mut iters = Vec::new();
    for op in 10..12 {
        match call(&mut host, &mut engine, op, Request::new_iterator(None)).unwrap() {
            Response::Iterator(id) => iters.push(id),
            other => panic!("{other:?}"),
        }
    }
    let refused = call(&mut host, &mut engine, 12, Request::new_iterator(None));
    assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Busy);
    let snapshot = || Request::snapshot(crate::ReadOptions::default());
    let Response::Snapshot(snap) = call(&mut host, &mut engine, 13, snapshot()).unwrap() else {
        panic!("a snapshot was expected");
    };
    let refused = call(&mut host, &mut engine, 14, snapshot());
    assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Busy);
    assert_eq!(count(&mut host, &mut engine), (2, 1, 2));
    for (op, id) in (20..).zip(iters) {
        call(&mut host, &mut engine, op, Request::CloseIterator(id)).unwrap();
    }
    call(&mut host, &mut engine, 30, Request::ReleaseSnapshot(snap)).unwrap();
    assert_eq!(count(&mut host, &mut engine), (0, 0, 0));
}
