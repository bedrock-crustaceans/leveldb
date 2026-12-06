mod support;

use bevy_leveldb::Property;
use bevy_leveldb::{Drive, LevelDb, MemFiles, Options, ReadOptions, WriteBatch, WriteOptions};
use std::time::{Duration, Instant};
use support::*;

fn mem(options: Options) -> LevelDb {
    open_ready(LevelDb::open_in_memory(options).unwrap())
}

#[test]
fn test_a_read_of_applied_data_needs_no_drive() {
    let mut db = mem(small_options());
    assert!(db.is_ready());
    let put = db.put(b"a", b"1");
    assert!(!db.is_done(&put));
    db.wait(put).unwrap();
    let mut get = db.get(b"a");
    assert!(db.is_done(&get));
    assert_eq!(db.take(&mut get).unwrap().unwrap(), Some(b"1".to_vec()));
    assert!(db.take(&mut get).is_none());
}

#[test]
fn test_crud_through_tickets() {
    let mut db = mem(small_options());
    assert_eq!(get(&mut db, b"k"), None);
    put(&mut db, b"k", b"v1");
    assert_eq!(get(&mut db, b"k"), Some(b"v1".to_vec()));
    put(&mut db, b"k", b"v2");
    assert_eq!(get(&mut db, b"k"), Some(b"v2".to_vec()));
    let delete = db.delete(b"k");
    wait(&mut db, delete).unwrap();
    assert_eq!(get(&mut db, b"k"), None);

    let mut batch = WriteBatch::new();
    batch.put(b"x", b"1");
    batch.put(b"y", b"2");
    batch.delete(b"x");
    let write = db.write_with(batch, WriteOptions::synced());
    wait(&mut db, write).unwrap();
    assert_eq!(get(&mut db, b"x"), None);
    assert_eq!(get(&mut db, b"y"), Some(b"2".to_vec()));
}

#[test]
fn test_get_many_keeps_the_order_of_the_keys() {
    let mut db = mem(small_options());
    for i in 0..50 {
        put(&mut db, &key(i), &value(i));
    }
    let wanted: Vec<Vec<u8>> = vec![key(40), key(999), key(3), key(0), key(49)];
    let refs: Vec<&[u8]> = wanted.iter().map(Vec::as_slice).collect();
    let ticket = db.get_many(&refs);
    let values = wait(&mut db, ticket).unwrap();
    assert_eq!(
        values,
        vec![
            Some(value(40)),
            None,
            Some(value(3)),
            Some(value(0)),
            Some(value(49))
        ]
    );
    let empty = db.get_many(Vec::<&[u8]>::new());
    assert_eq!(wait(&mut db, empty).unwrap(), Vec::<Option<Vec<u8>>>::new());
}

#[test]
fn test_snapshots_see_the_past() {
    let mut db = mem(small_options());
    put(&mut db, b"k", b"old");
    let snapshot = db.snapshot();
    let snapshot = wait(&mut db, snapshot).unwrap();
    put(&mut db, b"k", b"new");
    put(&mut db, b"other", b"x");

    let at = db.at(&snapshot).get(b"k");
    assert_eq!(wait(&mut db, at).unwrap(), Some(b"old".to_vec()));
    let at = db.at(&snapshot).get(b"other");
    assert_eq!(wait(&mut db, at).unwrap(), None);
    assert_eq!(get(&mut db, b"k"), Some(b"new".to_vec()));

    let iter = db.at(&snapshot).cursor();
    let iter = wait(&mut db, iter).unwrap();
    assert_eq!(
        forward(&mut db, &iter),
        vec![(b"k".to_vec(), b"old".to_vec())]
    );
    let closed = db.close_iter(iter);
    wait(&mut db, closed).unwrap();
}

#[test]
fn test_iterators_walk_both_ways_and_seek() {
    let mut db = mem(small_options());
    for i in 0..200 {
        put(&mut db, &key(i), &value(i));
    }
    let deleted = db.delete(key(100));
    wait(&mut db, deleted).unwrap();
    let flush = db.flush();
    wait(&mut db, flush).unwrap();
    put(&mut db, &key(500), b"late");

    let iter = db.cursor();
    let iter = wait(&mut db, iter).unwrap();
    let up = forward(&mut db, &iter);
    let mut down = backward(&mut db, &iter);
    down.reverse();
    assert_eq!(up.len(), 200);
    assert_eq!(up, down);
    assert!(up.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert!(!up.iter().any(|(k, _)| *k == key(100)));

    let seek = iter.seek(&mut db, &key(100));
    assert_eq!(wait(&mut db, seek).unwrap().unwrap().0, key(101));
    let back = iter.prev(&mut db);
    assert_eq!(wait(&mut db, back).unwrap().unwrap().0, key(99));
    let seek = iter.seek(&mut db, b"zzz");
    assert_eq!(wait(&mut db, seek).unwrap(), None);
    let closed = db.close_iter(iter);
    wait(&mut db, closed).unwrap();
}

#[test]
fn test_flush_and_compact_range_are_driven_to_completion() {
    let mut db = mem(small_options());
    for round in 0..4 {
        for i in 0..300 {
            put(&mut db, &key(i), &value(i + round));
        }
    }
    let flush = db.flush();
    wait(&mut db, flush).unwrap();
    let compact = db.compact_range(None, None);
    wait(&mut db, compact).unwrap();
    let idle = db.wait_idle();
    wait(&mut db, idle).unwrap();

    let level0 = db.property(Property::NumFilesAtLevel(0));
    assert_eq!(wait(&mut db, level0).unwrap().as_deref(), Some("0"));
    let sizes = db.approximate_sizes(&[(&key(0), &key(300))]);
    assert!(wait(&mut db, sizes).unwrap()[0] > 0);
    for i in 0..300 {
        assert_eq!(get(&mut db, &key(i)), Some(value(i + 3)));
    }
    assert!(!db.wants_drive());
    assert_eq!(pump(&mut db), Drive::Idle);
}

#[test]
fn test_slowdown_delay_does_not_hang() {
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(512);
    let mut db = mem(options);
    let tickets: Vec<_> = (0..1500).map(|i| db.put(key(i % 100), value(i))).collect();
    let started = Instant::now();
    for ticket in tickets {
        wait(&mut db, ticket).unwrap();
    }
    assert!(started.elapsed() < Duration::from_secs(60));
    for i in 1400..1500 {
        assert_eq!(get(&mut db, &key(i % 100)), Some(value(i)));
    }
}

#[test]
fn test_discarded_tickets_free_their_results() {
    let mut db = mem(small_options());
    for i in 0..100 {
        let ticket = db.put(key(i), b"v");
        db.discard(ticket);
    }
    let options = ReadOptions::default().wait_for_pending_writes(true);
    let get = db.get_with(key(1), options);
    assert_eq!(wait(&mut db, get).unwrap(), Some(b"v".to_vec()));
    let debug = format!("{db:?}");
    assert!(debug.contains("pending_results: 0"), "{debug}");
}

#[test]
fn test_requests_before_ready_wait_for_the_open() {
    let dir = TempDir::new("early");
    let mut db = LevelDb::open(dir.path(), small_options()).unwrap();
    let put = db.put(b"a", b"1");
    wait(&mut db, put).unwrap();
    let get = db.get(b"a");
    assert_eq!(wait(&mut db, get).unwrap(), Some(b"1".to_vec()));
    assert!(db.is_ready());
}

#[test]
fn test_open_error_resolves_every_request_to_it() {
    let dir = TempDir::new("missing");
    let options = Options::default().create_if_missing(false);
    let mut db = LevelDb::open(dir.path(), options).unwrap();
    let get = db.get(b"a");
    assert!(wait(&mut db, get).is_err());
    assert!(!db.is_ready());
    assert!(db.open_error().is_some());
}

#[test]
fn test_close_releases_the_lock_and_data_survives_reopen() {
    let dir = TempDir::new("reopen");
    let mut db = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());
    for i in 0..400 {
        put(&mut db, &key(i), &value(i));
    }
    let close = db.close();
    wait(&mut db, close).unwrap();
    let after = db.get(b"a");
    assert!(wait(&mut db, after).is_err());

    let mut reopened = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());
    for i in 0..400 {
        assert_eq!(get(&mut reopened, &key(i)), Some(value(i)));
    }
    drop(db);
}

#[test]
fn test_reopen_on_disk_without_close_recovers_the_log() {
    let dir = TempDir::new("recover");
    {
        let mut db = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());
        for i in 0..100 {
            put(&mut db, &key(i), &value(i));
        }
    }
    let mut db = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());
    for i in 0..100 {
        assert_eq!(get(&mut db, &key(i)), Some(value(i)));
    }
}

#[test]
fn test_two_databases_on_one_directory_conflict_on_the_lock() {
    let dir = TempDir::new("lock");
    let first = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());
    let mut second = LevelDb::open(dir.path(), small_options()).unwrap();
    let get = second.get(b"a");
    assert_eq!(
        second.wait(get).unwrap_err().kind(),
        bevy_leveldb::ErrorKind::Locked
    );
    assert!(second.open_error().is_some());
    drop(first);
}

#[test]
fn test_a_database_runs_on_files_of_its_own() {
    let mut db = open_ready(LevelDb::open_with(MemFiles::new(), small_options()).unwrap());
    put(&mut db, b"k", b"v");
    assert_eq!(get(&mut db, b"k"), Some(b"v".to_vec()));
}

fn drain(db: &mut LevelDb, mut scan: bevy_leveldb::PagedScan) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match scan.poll(db) {
            std::task::Poll::Ready(Some(entry)) => keys.push(entry.unwrap().0.to_vec()),
            std::task::Poll::Ready(None) => return keys,
            std::task::Poll::Pending => {
                assert!(Instant::now() < deadline, "the scan never finished");
                pump(db);
            }
        }
    }
}

#[test]
fn test_a_scan_waits_for_the_open_and_ends_with_its_error() {
    let dir = TempDir::new("scan-missing");
    let options = Options::default().create_if_missing(false);
    let mut db = LevelDb::open(dir.path(), options).unwrap();
    let mut scan = db.iter();
    assert!(scan.poll(&mut db).is_pending());
    let deadline = Instant::now() + Duration::from_secs(10);
    let result = loop {
        match scan.poll(&mut db) {
            std::task::Poll::Ready(result) => break result,
            std::task::Poll::Pending => {
                assert!(Instant::now() < deadline, "the scan never finished");
                pump(&mut db);
            }
        }
    };
    assert!(result.unwrap().is_err());
    assert!(scan.is_done());
}

#[test]
fn test_paged_scans_walk_ranges_and_prefixes_across_flushed_tables() {
    let mut db = mem(small_options());
    for i in 0..400 {
        put(&mut db, &key(i), &value(i));
    }
    let flush = db.flush();
    wait(&mut db, flush).unwrap();
    for i in 400..450 {
        put(&mut db, &key(i), &value(i));
    }

    let scan = db.iter();
    assert_eq!(drain(&mut db, scan).len(), 450);
    let scan = db.range(key(100)..key(110));
    let expected: Vec<_> = (100..110).map(key).collect();
    assert_eq!(drain(&mut db, scan), expected);
    let scan = db.range(key(395)..key(405)).rev();
    let mut expected: Vec<_> = (395..405).map(key).collect();
    expected.reverse();
    assert_eq!(drain(&mut db, scan), expected);
    let scan = db.prefix(&key(0)[..key(0).len() - 1]);
    assert_eq!(drain(&mut db, scan).len(), 10);
}

#[test]
fn test_gets_on_blocks_handed_out_for_decoding_resolve_under_the_request_drive() {
    let mut db = mem(small_options().inline_decode_limit(0));
    for i in 0..200 {
        put(&mut db, &key(i), &value(i));
    }
    let flush = db.flush();
    wait(&mut db, flush).unwrap();
    for i in [0, 77, 199] {
        let mut ticket = db.get(key(i));
        let started = Instant::now();
        while !db.is_done(&ticket) {
            db.drive_requests(Instant::now() + Duration::from_millis(5));
            assert!(started.elapsed() < Duration::from_secs(30));
        }
        assert_eq!(db.take(&mut ticket).unwrap().unwrap(), Some(value(i)));
    }
}
