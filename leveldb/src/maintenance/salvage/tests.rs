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
    loop {
        if let Some(done) = job.step(tables) {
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

fn table_of(entries: &[(Vec<u8>, &[u8])]) -> BlockWalk {
    let opt = options::for_test();
    let table_opts = Arc::new(opt.table_options());
    let mut out = Vec::new();
    let mut builder = TableBuilder::new(table_opts, &mut out);
    for (key, value) in entries {
        builder.add(key, value).unwrap();
    }
    builder.finish().unwrap();
    BlockWalk::open(bytes::Bytes::from(out), opt.internal_table_options()).unwrap()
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

fn scan_job(table: BlockWalk) -> ScanJob {
    let order = options::for_test().internal_table_options().cmp.clone();
    ScanJob::new(FileId::Table(FileNum::of(9)), FileNum::of(9), table, order)
}

#[test]
fn scan_job_of_a_table_without_parsable_keys_is_corrupt() {
    let table = table_of(&[(b"short".to_vec(), b"v"), (b"tiny".to_vec(), b"w")]);
    let mut job = scan_job(table);
    while !job.step().unwrap() {}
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
    let mut job = scan_job(table);
    while !job.step().unwrap() {}
    assert_eq!(job.entries, 2);
    match job.finish().unwrap() {
        TableScan::Whole(recovered) => {
            assert_eq!(recovered.max_sequence, SequenceNumber::of(9));
            assert_eq!(recovered.meta.num, FileNum::of(9));
        }
        _ => panic!("an undamaged table was marked damaged"),
    }
}

fn rebuild(entries: &[(Vec<u8>, &[u8])]) -> Result<Rebuilt> {
    let opt = options::for_test();
    let table = table_of(entries);
    let mut job = RebuildJob::new(
        FileNum::of(9),
        table,
        &opt.internal_table_options(),
        opt.cmp.clone(),
    );
    loop {
        if let Some(done) = job.step()? {
            return Ok(done);
        }
    }
}

#[test]
fn rebuild_sorts_entries_and_skips_unparsable_keys() {
    let rebuilt = rebuild(&[
        (internal(b"a", 2), b"1"),
        (internal(b"a", 9), b"2"),
        (b"b".to_vec(), b"x"),
        (internal(b"c", 8), b"3"),
    ])
    .unwrap();
    assert_eq!(rebuilt.entries, 3);
    let Recovered { meta, max_sequence } = rebuilt.recovered;
    assert_eq!(max_sequence, SequenceNumber::of(9));
    assert_eq!(meta.num, FileNum::of(9));
    assert_eq!(meta.smallest.as_key().as_bytes(), internal(b"a", 9));
    assert_eq!(meta.largest.as_key().as_bytes(), internal(b"c", 8));
}

#[test]
fn rebuild_without_salvageable_entries_is_corruption() {
    let e = rebuild(&[(b"short".to_vec(), b"v")]).err().unwrap();
    assert_eq!(e.kind(), ErrorKind::Corruption);
}

fn stored_with_unknown_codec(contents: &[u8]) -> Vec<u8> {
    let mut stored = contents.to_vec();
    stored.push(50);
    let crc = crate::util::crc::mask_crc(crate::util::crc::crc32(&stored));
    stored.extend(crc.to_le_bytes());
    stored
}

#[test]
fn a_chance_checksum_match_in_a_table_without_index_does_not_stop_the_repair() {
    let opt = options::for_test();
    let check_file = |file: Vec<u8>| {
        let walk = BlockWalk::open(file.into(), opt.internal_table_options()).unwrap();
        let mut job = scan_job(walk);
        while !job.step().unwrap() {}
        job.take_codecs().check()
    };
    let check = |blocks: &[&[u8]]| {
        let file: Vec<u8> = blocks
            .iter()
            .flat_map(|contents| stored_with_unknown_codec(contents))
            .chain([0; 100])
            .collect();
        check_file(file)
    };
    check(&[b"garbage"]).unwrap();
    let mut metaindex = [0, 0, 0, 0, 1, 0, 0, 0, 0].to_vec();
    let crc = crate::util::crc::mask_crc(crate::util::crc::crc32(&metaindex));
    metaindex.extend(crc.to_le_bytes());
    let followed = [
        stored_with_unknown_codec(b"only block"),
        metaindex,
        vec![0; 100],
    ]
    .concat();
    assert_eq!(
        check_file(followed).unwrap_err().kind(),
        ErrorKind::NotSupported
    );
    let error = check(&[b"one block", b"another block"]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotSupported);
}
