use crate::engine::core::{Request, Response};
use crate::engine::machine::Engine;
use crate::engine::test_host::{MemHost, call, open, opts};
use crate::engine::write_batch::WriteBatch;

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn fill(host: &mut MemHost, engine: &mut Engine, keys: std::ops::Range<usize>) {
    let mut batch = WriteBatch::new();
    for i in keys {
        batch.put(&key(i), &[b'v'; 200]);
    }
    call(host, engine, 1, Request::Write { batch, sync: false }).unwrap();
    call(host, engine, 2, Request::Flush).unwrap();
}

fn sizes(host: &mut MemHost, engine: &mut Engine, ranges: &[(Vec<u8>, Vec<u8>)]) -> Vec<u64> {
    let request = Request::ApproximateSizes(ranges.to_vec());
    match call(host, engine, 3, request).unwrap() {
        Response::Sizes(sizes) => sizes,
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn an_empty_database_and_no_ranges_have_no_sizes() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    assert_eq!(sizes(&mut host, &mut engine, &[]), Vec::<u64>::new());
    assert_eq!(sizes(&mut host, &mut engine, &[(key(0), key(9))]), [0]);
}

#[test]
fn memtable_contents_are_not_counted() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    let mut batch = WriteBatch::new();
    batch.put(&key(1), &[b'v'; 500]);
    let write = Request::Write { batch, sync: false };
    call(&mut host, &mut engine, 1, write).unwrap();
    assert_eq!(sizes(&mut host, &mut engine, &[(key(0), key(9))]), [0]);
}

#[test]
fn a_range_covering_a_table_counts_about_its_size_and_a_subrange_less() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    fill(&mut host, &mut engine, 0..400);
    let ranges = [
        (key(0), key(1000)),
        (key(0), key(200)),
        (key(5000), key(6000)),
    ];
    let found = sizes(&mut host, &mut engine, &ranges);
    let (whole, half, outside) = (found[0], found[1], found[2]);
    assert!(whole >= 400 * 200, "{whole}");
    assert!(half > 0 && half < whole, "{half} {whole}");
    assert_eq!(outside, 0);
}

#[test]
fn sizes_follow_the_order_of_the_ranges_and_a_reversed_range_is_empty() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    fill(&mut host, &mut engine, 0..400);
    let ranges = [(key(300), key(100)), (key(0), key(1000)), (key(0), key(0))];
    let found = sizes(&mut host, &mut engine, &ranges);
    assert_eq!(found[0], 0);
    assert!(found[1] > 0);
    assert_eq!(found[2], 0);
}

#[test]
fn sizes_are_computed_from_tables_that_must_first_be_read_from_storage() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    fill(&mut host, &mut engine, 0..400);
    let warm = sizes(&mut host, &mut engine, &[(key(0), key(200))]);
    drop(engine);
    host.locked = false;
    let mut engine = open(&mut host, opts());
    let cold = sizes(&mut host, &mut engine, &[(key(0), key(200))]);
    assert_eq!(warm, cold);
    assert!(cold[0] > 0);
}

#[test]
fn sizes_add_up_across_tables() {
    let mut host = MemHost::new();
    let mut engine = open(&mut host, opts());
    fill(&mut host, &mut engine, 0..200);
    let first = sizes(&mut host, &mut engine, &[(key(0), key(10_000))])[0];
    fill(&mut host, &mut engine, 200..400);
    let both = sizes(&mut host, &mut engine, &[(key(0), key(10_000))])[0];
    assert!(both > first, "{both} {first}");
}

#[test]
fn too_many_ranges_are_refused() {
    let mut host = crate::engine::test_host::MemHost::new();
    let mut engine = crate::engine::test_host::open(&mut host, crate::engine::test_host::opts());
    let ranges = vec![(b"a".to_vec(), b"b".to_vec()); super::MAX_RANGES + 1];
    let request = crate::engine::core::Request::ApproximateSizes(ranges);
    let refused = crate::engine::test_host::call(&mut host, &mut engine, 1, request);
    assert_eq!(
        refused.unwrap_err().kind(),
        crate::util::error::ErrorKind::InvalidArgument
    );
}
