use leveldb::engine::{FileId, IoRequest};
use leveldb::{ErrorKind, Options};
use leveldb_test_utils::{Host, Mem, Order, key, run_destroy, run_repair, value};

fn options() -> Options {
    Options::default().create_if_missing(true)
}

fn populate(flushed: usize, total: usize) -> Mem {
    let mut host = Host::open(Mem::new(), options(), Order::Forward);
    for i in 0..total {
        host.put(&key(i), &value(i)).unwrap();
        if i + 1 == flushed {
            host.flush();
        }
    }
    host.mem.unlocked()
}

#[test]
fn repair_machine_rebuilds_a_database_when_requests_complete_in_reverse() {
    let mut mem = populate(100, 250);
    mem.files.remove(&FileId::Current);
    let manifests: Vec<FileId> = mem
        .files
        .keys()
        .filter(|f| matches!(f, FileId::Manifest(_)))
        .copied()
        .collect();
    for manifest in manifests {
        mem.files.remove(&manifest);
    }

    let run = run_repair(&mut mem, options());
    assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
    assert!(run.working > 0, "the scans run in bounded units");
    assert_ne!(mem.archived().len(), 0);
    assert!(mem.files.contains_key(&FileId::Current));
    assert_eq!(
        run.log.last().map(String::as_str),
        Some("Unlock"),
        "{:?}",
        run.log
    );

    let mut host = Host::open(mem, options(), Order::Reverse);
    for i in 0..250 {
        assert_eq!(host.get(&key(i)), Some(value(i)), "{i}");
    }
}

#[test]
fn repair_machine_writes_a_large_recovered_table_as_several_appends() {
    let mut host = Host::open(Mem::new(), options(), Order::Forward);
    let big = |i: usize| -> Vec<u8> {
        let mut state = i as u64 + 1;
        (0..2048)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                (state >> 56) as u8
            })
            .collect()
    };
    for i in 0..400 {
        host.put(&key(i), &big(i)).unwrap();
    }
    let mut mem = host.mem.unlocked();
    mem.files.remove(&FileId::Current);
    let manifests: Vec<FileId> = mem
        .files
        .keys()
        .filter(|f| matches!(f, FileId::Manifest(_)))
        .copied()
        .collect();
    for manifest in manifests {
        mem.files.remove(&manifest);
    }

    let run = run_repair(&mut mem, options());
    assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
    let table_appends = run
        .log
        .iter()
        .filter(|request| request.starts_with("Append(Table"))
        .count();
    assert!(table_appends > 1, "{table_appends}");

    let mut host = Host::open(mem, options(), Order::Reverse);
    for i in 0..400 {
        assert_eq!(host.get(&key(i)), Some(big(i)), "{i}");
    }
}

#[test]
fn repair_machine_fails_on_empty_storage_and_unlocks() {
    let mut mem = Mem::new();
    let run = run_repair(&mut mem, options());
    let error = run.finished.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Io);
    assert_eq!(run.log.last().map(String::as_str), Some("Unlock"));
}

#[test]
fn repair_machine_stops_at_the_lock_error_of_an_open_database() {
    let mut mem = populate(10, 20);
    mem.execute(IoRequest::Lock).unwrap();
    let run = run_repair(&mut mem, options());
    assert_eq!(run.finished.unwrap().unwrap_err().kind(), ErrorKind::Locked);
    assert_eq!(run.log, ["Lock"]);
}

#[test]
fn destroy_machine_removes_files_concurrently_in_any_order() {
    let mut mem = populate(100, 150);
    assert!(mem.files.len() > 3);

    let run = run_destroy(&mut mem);
    assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
    assert!(run.widest > 1, "the removals overlap");
    assert!(mem.files.is_empty());
}

#[test]
fn destroy_machine_refuses_an_open_database() {
    let mut mem = populate(10, 20);
    mem.execute(IoRequest::Lock).unwrap();
    let run = run_destroy(&mut mem);
    assert_eq!(run.finished.unwrap().unwrap_err().kind(), ErrorKind::Locked);
    assert_eq!(run.log, ["Lock"]);
    assert!(!mem.files.is_empty());
}

#[test]
fn destroy_removes_a_closed_database_and_refuses_a_live_one() {
    let mut host = Host::open(Mem::new(), options(), Order::Forward);
    host.put(b"key", b"value").unwrap();
    host.flush();
    assert!(!host.mem.files.is_empty());

    let mut open_image = host.mem.clone();
    let refused = run_destroy(&mut open_image).finished.unwrap().unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Locked);
    assert!(!open_image.files.is_empty());

    host.close(true).unwrap();
    let run = run_destroy(&mut host.mem);
    assert!(matches!(run.finished, Some(Ok(()))));
    assert!(host.mem.files.is_empty());
}
