use super::*;
use crate::log::LogWriter;
use crate::options;
use crate::table::table_builder::TableBuilder;
use crate::util::key_types::{UserKey, ValueType};

fn batch_record(seq: u64, entries: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut batch = WriteBatch::new();
    for (key, value) in entries {
        batch.put(key, value);
    }
    batch.encode(SequenceNumber::of(seq))
}

fn log_of(records: &[&[u8]]) -> Vec<u8> {
    let mut writer = LogWriter::new();
    for record in records {
        writer.add_record(record);
    }
    writer.take_buffered()
}

fn salvaged_table(job: &mut LogJob, tables: &Arc<TableOptions>) -> Option<Chunks> {
    while job.builder.is_none() {
        assert!(job.step(tables).is_none());
    }
    loop {
        if let Some(done) = job.build() {
            return done.unwrap();
        }
    }
}

#[test]
fn log_job_skips_records_that_are_not_batches() {
    let opt = options::for_test();
    let tables = Arc::new(opt.table_options());
    let first = batch_record(5, &[(b"a", b"1")]);
    let last = batch_record(6, &[(b"b", b"2")]);
    let data = log_of(&[&first, b"junk", &last]);

    let mut job = LogJob::new(&opt, FileNum::of(3), &data);
    let table = salvaged_table(&mut job, &tables);
    assert!(table.is_some());
    assert_eq!(job.mem.len(), 2);
}

#[test]
fn log_job_keeps_entries_before_a_batch_with_a_wrong_count() {
    let opt = options::for_test();
    let tables = Arc::new(opt.table_options());
    let mut broken = batch_record(5, &[(b"a", b"1")]);
    broken[8] = 2;
    let data = log_of(&[&broken, &batch_record(7, &[(b"b", b"2")])]);

    let mut job = LogJob::new(&opt, FileNum::of(3), &data);
    assert!(salvaged_table(&mut job, &tables).is_some());
    assert_eq!(job.mem.len(), 2);
}

#[test]
fn log_job_with_no_usable_record_produces_no_table() {
    let opt = options::for_test();
    let tables = Arc::new(opt.table_options());
    let data = log_of(&[b"junk"]);
    let mut job = LogJob::new(&opt, FileNum::of(3), &data);
    assert!(salvaged_table(&mut job, &tables).is_none());
    assert_eq!(job.mem.len(), 0);
}

fn table_of(entries: &[(Vec<u8>, &[u8])]) -> Arc<Table> {
    let opt = options::for_test();
    let table_opts = Arc::new(opt.table_options());
    let mut out = Vec::new();
    let mut builder = TableBuilder::new(table_opts.clone(), &mut out);
    for (key, value) in entries {
        builder.add(key, value).unwrap();
    }
    builder.finish().unwrap();
    let len = out.len();
    Table::new(FileNum::of(9), table_opts, bytes::Bytes::from(out), len).unwrap()
}

fn internal(user: &[u8], seq: u64) -> Vec<u8> {
    InternalKeyBuf::new(
        UserKey::from(user),
        SequenceNumber::of(seq),
        ValueType::Value,
    )
    .as_key()
    .as_bytes()
    .to_vec()
}

#[test]
fn scan_job_of_a_table_without_parsable_keys_is_corrupt() {
    let table = table_of(&[(b"short".to_vec(), b"v"), (b"tiny".to_vec(), b"w")]);
    let mut job = ScanJob::new(FileNum::of(9), 100, table);
    while !job.step() {}
    assert_eq!(job.entries, 0);
    let e = job.finish().err().unwrap();
    assert_eq!(e.kind(), ErrorKind::Corruption);
}

#[test]
fn scan_job_counts_parsable_keys_and_tracks_the_highest_sequence() {
    let table = table_of(&[
        (internal(b"a", 4), b"1"),
        (internal(b"b", 9), b"2"),
        (b"short".to_vec(), b"v"),
    ]);
    let mut job = ScanJob::new(FileNum::of(9), 100, table);
    while !job.step() {}
    assert_eq!(job.entries, 2);
    match job.finish().unwrap() {
        TableScan::Whole(recovered) => {
            assert_eq!(recovered.max_sequence, SequenceNumber::of(9));
            assert_eq!(recovered.meta.size, 100);
        }
        TableScan::Damaged(_) => panic!("an undamaged table was marked damaged"),
    }
}

fn rebuild_job(table: &Arc<Table>) -> RebuildJob {
    let opt = options::for_test();
    RebuildJob {
        number: FileNum::of(9),
        copy: FileNum::of(10),
        builder: Some(TableBuilder::new(
            Arc::new(opt.table_options()),
            ChunkSink::new(IO_CHUNK),
        )),
        iter: table.salvage_iter(),
        cmp: opt.cmp.clone(),
        smallest: None,
        largest: None,
        max_sequence: SequenceNumber::ZERO,
    }
}

#[test]
fn rebuild_skips_unparsable_and_out_of_order_keys() {
    let table = table_of(&[(internal(b"a", 1), b"v")]);
    let mut job = rebuild_job(&table);
    job.add(&internal(b"b", 3), b"1").unwrap();
    job.add(b"short", b"x").unwrap();
    job.add(&internal(b"a", 2), b"2").unwrap();
    job.add(&internal(b"b", 3), b"dup").unwrap();
    job.add(&internal(b"c", 8), b"3").unwrap();

    let rebuilt = job.finish().unwrap();
    assert_eq!(rebuilt.entries, 2);
    assert_eq!(rebuilt.recovered.max_sequence, SequenceNumber::of(8));
    assert_eq!(rebuilt.recovered.meta.num, FileNum::of(10));
}

#[test]
fn rebuild_without_salvageable_entries_is_corruption() {
    let table = table_of(&[(internal(b"a", 1), b"v")]);
    let mut job = rebuild_job(&table);
    job.add(b"short", b"x").unwrap();
    let e = job.finish().err().unwrap();
    assert_eq!(e.kind(), ErrorKind::Corruption);
}

#[test]
fn rebuild_cannot_be_finished_or_extended_twice() {
    let table = table_of(&[(internal(b"a", 1), b"v")]);
    let mut job = rebuild_job(&table);
    job.add(&internal(b"a", 1), b"v").unwrap();
    job.finish().unwrap();
    assert_eq!(job.finish().err().unwrap().kind(), ErrorKind::Corruption);
    assert_eq!(
        job.add(&internal(b"b", 2), b"v").err().unwrap().kind(),
        ErrorKind::Corruption
    );
}

#[test]
fn rebuild_step_reports_an_unusable_table_when_nothing_is_salvageable() {
    let table = table_of(&[(b"short".to_vec(), b"v")]);
    let mut job = rebuild_job(&table);
    let outcome = loop {
        if let Some(done) = job.step() {
            break done;
        }
    };
    let e = outcome.err().unwrap();
    assert_eq!(e.kind(), ErrorKind::Corruption);
    assert!(e.message().contains("could not be rebuilt"), "{e}");
}
