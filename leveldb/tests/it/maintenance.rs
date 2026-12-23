use leveldb::engine::{FileId, IoRequest, Request};
use leveldb::{ErrorKind, FileNum, Options, WriteBatch};
use leveldb_test_utils::{Host, Mem, Order, crash_repair, key, run_destroy, run_repair, value};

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

fn largest_table(mem: &Mem) -> FileId {
    mem.files
        .iter()
        .filter(|(file, _)| matches!(file, FileId::Table(_)))
        .max_by_key(|(_, data)| data.len())
        .map(|(file, _)| *file)
        .unwrap()
}

fn table_and_logs(damage_table: bool) -> Mem {
    let logs = |mem: &Mem| -> Vec<(FileId, Vec<u8>)> {
        mem.files
            .iter()
            .filter(|(file, _)| matches!(file, FileId::Log(_)))
            .map(|(file, data)| (*file, data.clone()))
            .collect()
    };
    let mut host = Host::open(Mem::new(), options(), Order::Forward);
    for i in 0..300 {
        host.put(&key(i), &[b'o'; 100]).unwrap();
    }
    host.flush();
    host.put(&key(5), b"mid").unwrap();
    let flushed_log = logs(&host.mem);
    host.flush();
    host.put(&key(5), b"new").unwrap();
    let mut mem = host.mem.unlocked();
    mem.files.extend(flushed_log);
    assert_eq!(logs(&mem).len(), 2);
    if damage_table {
        let damaged = largest_table(&mem);
        let table = mem.files.get_mut(&damaged).unwrap();
        let middle = table.len() / 2;
        table[middle] ^= 0xff;
    }
    mem
}

#[test]
fn a_rebuilt_table_does_not_shadow_newer_data_from_a_log() {
    let mut mem = table_and_logs(true);
    let damaged = largest_table(&mem);
    let run = run_repair(&mut mem, options());
    assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
    assert!(mem.archived().iter().any(|(file, _)| *file == damaged));
    let mut host = Host::open(mem, options(), Order::Forward);
    assert_eq!(host.get(&key(5)), Some(b"new".to_vec()));
    assert_eq!(host.get(&key(6)), Some(vec![b'o'; 100]));
}

fn table_number(file: &FileId) -> Option<FileNum> {
    match file {
        FileId::Table(number) => Some(*number),
        _ => None,
    }
}

#[test]
fn repaired_tables_are_read_by_sequence_even_if_their_numbers_disagree() {
    let mut host = Host::open(Mem::new(), options(), Order::Forward);
    host.put(&key(1), b"old").unwrap();
    host.put(&key(2), b"old").unwrap();
    host.flush();
    host.put(&key(1), b"new").unwrap();
    let mut batch = WriteBatch::new();
    batch.delete(&key(2));
    host.call(Request::Write { batch, sync: true }).unwrap();
    host.flush();
    let mut mem = host.mem.unlocked();
    let mut tables: Vec<FileNum> = mem.files.keys().filter_map(table_number).collect();
    tables.sort_unstable();
    let [older, newer] = tables[..] else {
        panic!("{tables:?}");
    };
    let old_data = mem.files.remove(&FileId::Table(older)).unwrap();
    let new_data = mem.files.insert(FileId::Table(newer), old_data).unwrap();
    mem.files.insert(FileId::Table(older), new_data);

    let run = run_repair(&mut mem, options());
    assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
    let mut host = Host::open(mem, options(), Order::Forward);
    assert_eq!(host.get(&key(1)), Some(b"new".to_vec()));
    assert_eq!(host.get(&key(2)), None);
    host.put(&key(1), b"newest").unwrap();
    host.flush();
    assert_eq!(host.get(&key(1)), Some(b"newest".to_vec()));
}

#[test]
fn a_repair_after_a_repair_that_crashed_recovers_the_newest_data() {
    let uncompacted = options()
        .l0_stop_writes_trigger(100)
        .l0_slowdown_writes_trigger(100)
        .l0_compaction_trigger(100);
    for damage_table in [false, true] {
        let image = table_and_logs(damage_table);
        for after in 0.. {
            let mut crashed = false;
            for _ in 0..4 {
                let mut mem = Mem::from_files(image.files.clone().into_iter().collect());
                crashed = crash_repair(&mut mem, options(), after);
                let mut mem = Mem::from_files(mem.files.into_iter().collect());
                let run = run_repair(&mut mem, options());
                assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
                let mut host = Host::open(mem, uncompacted.clone(), Order::Forward);
                assert_eq!(host.get(&key(5)), Some(b"new".to_vec()), "{after}");
                assert_eq!(host.get(&key(6)), Some(vec![b'o'; 100]), "{after}");
            }
            if !crashed {
                break;
            }
        }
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
