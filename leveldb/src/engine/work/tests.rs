use super::*;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::key_types::ValueType;

fn mixed_memtable(opt: &Options, count: usize) -> Arc<MemTable> {
    let mut mem = MemTable::new(opt.cmp.clone());
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    for i in 0..count {
        let len = 1 + usize::try_from(state % 3000).unwrap();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let value: Vec<u8> = (0..len)
            .map(|j| {
                if j % 5 == 0 {
                    state.to_le_bytes()[0]
                } else {
                    b'v'
                }
            })
            .collect();
        let kind = if i % 11 == 0 {
            ValueType::Deletion
        } else {
            ValueType::Value
        };
        assert!(mem.add(
            SequenceNumber::of(i as u64 + 1),
            kind,
            format!("key{i:06}").as_bytes(),
            &value,
        ));
    }
    Arc::new(mem)
}

fn finished(job: Job) -> JobOutput {
    match job.run() {
        JobReport::Done(output) => output,
        other => panic!("the job did not finish: {other:?}"),
    }
}

fn table_of(opt: &Options, file: &TableFile) -> Arc<Table> {
    let bytes = file.bytes.concat();
    let size = bytes.len();
    Table::new(
        FileNum::of(1),
        opt.internal_table_options(),
        Bytes::from(bytes),
        size,
    )
    .unwrap()
}

fn contents(table: &Arc<Table>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut iter = table.iter();
    let mut out = Vec::new();
    while let Some(entry) = iter.next_entry() {
        out.push(entry);
    }
    iter.failure().unwrap();
    out
}

#[test]
fn a_flush_built_in_parts_reads_back_as_one_built_whole() {
    let opt = Options::default()
        .bloom_filter(10)
        .block_size(4096)
        .flush_parts(4);
    let mem = mixed_memtable(&opt, 3000);
    let whole = finished(Job::flush(opt.internal_table_options(), mem.clone()))
        .into_flush()
        .unwrap()
        .unwrap();
    let parts = Job::flush_parts(&opt.internal_table_options(), &mem, 4);
    assert_eq!(parts.len(), 4);
    let runs: Vec<Run> = parts
        .into_iter()
        .map(|job| finished(job).into_flush_part().unwrap())
        .collect();
    assert!(runs.iter().all(|run| run.entries() > 0));
    let built = finished(Job::assemble(opt.internal_table_options(), runs))
        .into_flush()
        .unwrap()
        .unwrap();
    assert_eq!(
        built.smallest.as_key().as_bytes(),
        whole.smallest.as_key().as_bytes()
    );
    assert_eq!(
        built.largest.as_key().as_bytes(),
        whole.largest.as_key().as_bytes()
    );
    let (whole, built) = (table_of(&opt, &whole), table_of(&opt, &built));
    let expected = contents(&whole);
    assert_eq!(expected.len(), 3000);
    assert_eq!(contents(&built), expected);
    for (key, value) in &expected {
        let found = built.get_with(key, |_, v| Some(v.to_vec())).unwrap();
        assert_eq!(found.as_ref(), Some(value));
    }
}

#[test]
fn flush_parts_cover_an_empty_or_tiny_memtable() {
    let opt = Options::default();
    let empty = Arc::new(MemTable::new(opt.cmp.clone()));
    let runs: Vec<Run> = Job::flush_parts(&opt.internal_table_options(), &empty, 4)
        .into_iter()
        .map(|job| finished(job).into_flush_part().unwrap())
        .collect();
    assert!(
        finished(Job::assemble(opt.internal_table_options(), runs))
            .into_flush()
            .unwrap()
            .is_none()
    );
    let tiny = mixed_memtable(&opt, 2);
    let jobs = Job::flush_parts(&opt.internal_table_options(), &tiny, 8);
    assert!(jobs.len() <= 2);
    let runs: Vec<Run> = jobs
        .into_iter()
        .map(|job| finished(job).into_flush_part().unwrap())
        .collect();
    let table = finished(Job::assemble(opt.internal_table_options(), runs))
        .into_flush()
        .unwrap()
        .unwrap();
    assert_eq!(contents(&table_of(&opt, &table)).len(), 2);
}

fn flush_of_large_values(count: usize) -> Job {
    let opt = Options::default();
    let mut mem = MemTable::new(opt.cmp.clone());
    for i in 0..count {
        assert!(mem.add(
            SequenceNumber::of(i as u64 + 1),
            ValueType::Value,
            format!("key{i:06}").as_bytes(),
            &vec![7u8; 100 * 1024],
        ));
    }
    let mem = Arc::new(mem);
    Job::flush(opt.internal_table_options(), mem)
}

#[test]
fn a_step_stops_after_a_bounded_amount_of_bytes() {
    let mut job = flush_of_large_values(120);
    let mut steps = 0;
    while !matches!(job.step(), JobStep::Report(JobReport::Done(_))) {
        steps += 1;
        assert!(steps < 1000);
    }
    assert!(steps > 10);
}

#[test]
fn jobs_and_their_outputs_can_cross_threads() {
    fn assert_send<T: Send + 'static>() {}
    assert_send::<Job>();
    assert_send::<JobOutput>();
}

#[test]
fn stepping_a_spent_job_fails_with_its_own_kind() {
    let opt = Options::default();
    let mem = Arc::new(MemTable::new(opt.cmp.clone()));
    let mut job = Job::flush(opt.internal_table_options(), mem);
    assert!(matches!(
        job.step_entries(1),
        JobStep::Report(JobReport::Done(_))
    ));
    assert_eq!(job.kind(), JobKind::Flush);
    let JobStep::Report(JobReport::Done(again)) = job.step_entries(1) else {
        panic!("a spent job must answer");
    };
    let Err(status) = again.into_flush() else {
        panic!("a spent job must fail");
    };
    assert_eq!(status.kind(), ErrorKind::InvalidArgument);
}
