use integer_encoding::VarInt;
use leveldb::compressor::SnappyCompressor;
use leveldb::engine::{FileId, IoDone, IoRequest, Request, Response};
use leveldb::maintenance::{Maintenance, MaintenanceInput, MaintenanceOutput, Repair};
use leveldb::{Comparator, Compressor, ErrorKind, FileNum, Options, Property, WriteBatch};
use leveldb_test_utils::{
    Host, Mem, Order, crash_destroy, crash_repair, key, run_destroy, run_repair, value,
};
use std::cmp::Ordering;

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

fn forget_manifests(mem: &mut Mem) {
    mem.files
        .retain(|file, _| !matches!(file, FileId::Current | FileId::Manifest(_)));
}

struct Descending;

impl Comparator for Descending {
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        b.cmp(a)
    }

    fn name(&self) -> &'static str {
        "test.Descending"
    }
}

#[test]
fn repair_with_the_wrong_comparator_changes_nothing() {
    for manifest in [true, false] {
        let mut mem = populate(100, 250);
        if !manifest {
            forget_manifests(&mut mem);
        }
        let before = mem.files.clone();
        let run = run_repair(&mut mem, options().comparator(Descending));
        let error = run.finished.unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ComparatorMismatch, "{error}");
        assert_eq!(mem.files, before);
        assert_eq!(mem.archived(), []);

        let run = run_repair(&mut mem, options());
        assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
        let mut host = Host::open(mem, options(), Order::Forward);
        for i in 0..250 {
            assert_eq!(host.get(&key(i)), Some(value(i)), "{i}");
        }
    }
}

#[test]
fn repair_machine_rebuilds_a_database_when_requests_complete_in_reverse() {
    let mut mem = populate(100, 250);
    forget_manifests(&mut mem);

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
    forget_manifests(&mut mem);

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
    batch.delete(key(2));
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

fn metaindex_offset(table: &[u8]) -> usize {
    let (offset, _) = u64::decode_var(&table[table.len() - 48..]).unwrap();
    usize::try_from(offset).unwrap()
}

#[test]
fn repair_rebuilds_a_table_with_a_damaged_filter_or_metaindex() {
    let filtered = || options().bloom_filter(10).verify_checksums(false);
    for before_metaindex in [10, 0] {
        let mut host = Host::open(Mem::new(), filtered(), Order::Forward);
        for i in 0..300 {
            host.put(&key(i), &value(i)).unwrap();
        }
        host.flush();
        let mut mem = host.mem.unlocked();
        let file = largest_table(&mem);
        let table = mem.files.get_mut(&file).unwrap();
        let at = metaindex_offset(table) - before_metaindex;
        table[at] ^= 0x10;

        let run = run_repair(&mut mem, filtered());
        assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
        assert!(mem.archived().iter().any(|(archived, _)| *archived == file));
        let mut host = Host::open(mem, filtered(), Order::Forward);
        for i in 0..300 {
            assert_eq!(host.get(&key(i)), Some(value(i)), "{i}");
        }
    }
}

#[test]
fn repair_recovers_every_readable_block_of_a_table_with_a_damaged_index() {
    let stored = |i: usize| format!("{i:->200}").into_bytes();
    let mut host = Host::open(Mem::new(), options().bloom_filter(10), Order::Forward);
    for i in 0..1000 {
        host.put(&key(i), &stored(i)).unwrap();
    }
    host.flush();
    let image = host.mem.unlocked();
    let file = largest_table(&image);
    let size = image.files[&file].len();
    let index = metaindex_offset(&image.files[&file]) + 60;
    let damages: [(&[usize], usize); 5] = [
        (&[index + 5], 0),
        (&[size - 60], 0),
        (&[size - 45], 0),
        (&[size - 3], 0),
        (&[index + 5, size / 2], 40),
    ];
    for (at, most_lost) in damages {
        let mut mem = Mem::from_files(image.files.clone());
        for &at in at {
            mem.files.get_mut(&file).unwrap()[at] ^= 0x04;
        }
        let run = run_repair(&mut mem, options().verify_checksums(false));
        assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
        assert!(mem.archived().iter().any(|(archived, _)| *archived == file));
        let mut host = Host::open(mem, options(), Order::Forward);
        let mut lost = 0;
        for i in 0..1000 {
            match host.get(&key(i)) {
                Some(found) => assert_eq!(found, stored(i), "{i}"),
                None => lost += 1,
            }
        }
        assert!(lost <= most_lost, "{at:?}: {lost}");
    }
}

#[test]
fn repair_loses_only_the_damaged_record_of_a_log() {
    let mut mem = populate(0, 100);
    let log = mem
        .files
        .iter_mut()
        .find(|(file, _)| matches!(file, FileId::Log(_)))
        .map(|(_, data)| data)
        .unwrap();
    let damaged = value(40);
    let at = log
        .windows(damaged.len())
        .position(|window| window == damaged)
        .unwrap();
    log[at] ^= 1;

    let run = run_repair(&mut mem, options());
    assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
    let mut host = Host::open(mem, options(), Order::Forward);
    for i in 0..100 {
        let kept = (i != 40).then(|| value(i));
        assert_eq!(host.get(&key(i)), kept, "{i}");
    }
}

struct RunsOnly;

impl Compressor for RunsOnly {
    fn id(&self) -> std::num::NonZeroU8 {
        std::num::NonZeroU8::new(42).unwrap()
    }

    fn encode(&self, block: &[u8]) -> leveldb::Result<Vec<u8>> {
        if block.windows(64).any(|run| run == [b'x'; 64]) {
            SnappyCompressor.encode(block)
        } else {
            Ok(block.to_vec())
        }
    }

    fn decode(&self, block: &[u8], limit: usize) -> leveldb::Result<Vec<u8>> {
        SnappyCompressor.decode(block, limit)
    }
}

#[test]
fn repair_without_the_codec_of_some_blocks_fails_and_keeps_the_files() {
    let with_codec = || options().compressor(RunsOnly);
    let stored = |i: usize| {
        if i < 200 { value(i) } else { vec![b'x'; 1000] }
    };
    let mut host = Host::open(Mem::new(), with_codec(), Order::Forward);
    for i in 0..400 {
        host.put(&key(i), &stored(i)).unwrap();
    }
    host.flush();
    let mut mem = host.mem.unlocked();
    let before = mem.files.clone();

    let run = run_repair(&mut mem, options());
    let error = run.finished.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotSupported, "{error}");
    assert_eq!(mem.files, before);
    assert_eq!(mem.archived(), []);

    let run = run_repair(&mut mem, with_codec());
    assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
    let mut host = Host::open(mem, with_codec(), Order::Forward);
    for i in 0..400 {
        assert_eq!(host.get(&key(i)), Some(stored(i)), "{i}");
    }
}

struct SameIdAsRunsOnly;

impl Compressor for SameIdAsRunsOnly {
    fn id(&self) -> std::num::NonZeroU8 {
        RunsOnly.id()
    }

    fn encode(&self, block: &[u8]) -> leveldb::Result<Vec<u8>> {
        Ok(block.to_vec())
    }

    fn decode(&self, _block: &[u8], _limit: usize) -> leveldb::Result<Vec<u8>> {
        Err(leveldb::Error::new(ErrorKind::Corruption, "bad magic"))
    }
}

#[test]
fn repair_with_another_codec_of_the_same_id_fails_and_keeps_the_files() {
    let right = || options().compressor(RunsOnly);
    let mut host = Host::open(Mem::new(), right(), Order::Forward);
    for i in 0..100 {
        host.put(&key(i), &[b'x'; 1000]).unwrap();
    }
    host.flush();
    let mut mem = host.mem.unlocked();
    let before = mem.files.clone();

    let run = run_repair(&mut mem, options().compressor(SameIdAsRunsOnly));
    let error = run.finished.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotSupported, "{error}");
    assert!(error.message().contains("id 42"), "{error}");
    assert_eq!(mem.files, before);
    assert_eq!(mem.archived(), []);

    let run = run_repair(&mut mem, right());
    assert!(matches!(run.finished, Some(Ok(()))), "{:?}", run.finished);
    let mut host = Host::open(mem, right(), Order::Forward);
    assert_eq!(host.get(&key(7)), Some(vec![b'x'; 1000]));
}

#[test]
fn repair_recovers_a_table_with_two_file_names_once() {
    let mut mem = populate(100, 100);
    let mut repair = Repair::new(options()).unwrap();
    loop {
        match repair.poll().unwrap() {
            MaintenanceOutput::Io(id, request) => {
                let mut result = mem.execute(request);
                if let Ok(IoDone::Listing(files)) = &mut result {
                    files.extend(files.clone().iter().filter(|f| table_number(f).is_some()));
                }
                repair.handle(MaintenanceInput::Completed(id, result));
            }
            MaintenanceOutput::Working => {}
            MaintenanceOutput::Finished(result) => break result.unwrap(),
        }
    }
    let mut host = Host::open(mem, options(), Order::Forward);
    let tables = host
        .call(Request::property(Property::NumFilesAtLevel(0)))
        .unwrap();
    assert!(
        matches!(&tables, Response::Property(Some(count)) if count == "1"),
        "{tables:?}"
    );
    assert_eq!(host.get(&key(5)), Some(value(5)));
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

#[test]
fn an_interrupted_destroy_never_leaves_a_partial_database() {
    let mut host = Host::open(populate(100, 250), options(), Order::Forward);
    host.put(&key(250), b"later").unwrap();
    let image = host.mem.unlocked();
    for after in 0.. {
        let mut mem = Mem::from_files(image.files.clone());
        let finished = !crash_destroy(&mut mem, after);
        let whole = mem.files == image.files;
        if let Ok(mut host) = Host::try_start(mem.unlocked(), options(), Order::Forward)
            && matches!(host.ready, Some(Ok(())))
        {
            let found = (0..=250).filter(|i| host.get(&key(*i)).is_some()).count();
            assert_eq!(found, if whole { 251 } else { 0 }, "{after}");
        }
        let mut mem = mem.unlocked();
        assert!(matches!(run_destroy(&mut mem).finished, Some(Ok(()))));
        assert!(mem.files.is_empty());
        if finished {
            break;
        }
    }
}
