mod support;

use bytes::Bytes;
use leveldb::cursor::Bounds;
use leveldb::engine::{Request, Response};
use leveldb::{ErrorKind, Options, ReadOptions};
use support::{Host, Mem, Order, keys, scan};

fn open() -> Host {
    Host::open(
        Mem::new(),
        Options::default().create_if_missing(true),
        Order::Reverse,
    )
}

fn fill(host: &mut Host, count: usize) {
    for i in 0..count {
        host.put(
            format!("key{i:04}").as_bytes(),
            format!("value{i}").as_bytes(),
        )
        .unwrap();
    }
}

fn all(host: &mut Host, reverse: bool) -> Vec<String> {
    keys(&scan(host, &Bounds::all(), None, reverse).unwrap())
}

#[test]
fn test_a_scan_yields_every_entry_in_order_across_pages() {
    let mut host = open();
    fill(&mut host, 300);
    let entries = scan(&mut host, &Bounds::all(), None, false).unwrap();
    assert_eq!(entries.len(), 300);
    assert_eq!(
        entries[0],
        (
            Bytes::from_static(b"key0000"),
            Bytes::from_static(b"value0")
        )
    );
    assert!(entries.windows(2).all(|pair| pair[0].0 < pair[1].0));
}

#[test]
fn test_a_reversed_scan_yields_the_entries_backwards() {
    let mut host = open();
    fill(&mut host, 300);
    let mut expected = all(&mut host, false);
    expected.reverse();
    assert_eq!(all(&mut host, true), expected);
}

#[test]
fn test_a_range_stops_at_its_bounds_and_reverses() {
    let mut host = open();
    fill(&mut host, 50);
    let range = Bounds::range("key0010".."key0013");
    assert_eq!(
        keys(&scan(&mut host, &range, None, false).unwrap()),
        ["key0010", "key0011", "key0012"]
    );
    let range = Bounds::range("key0010"..="key0013");
    assert_eq!(
        keys(&scan(&mut host, &range, None, true).unwrap()),
        ["key0013", "key0012", "key0011", "key0010"]
    );
    let range = Bounds::range(..="key0001");
    assert_eq!(
        keys(&scan(&mut host, &range, None, false).unwrap()),
        ["key0000", "key0001"]
    );
}

#[test]
fn test_a_prefix_yields_only_the_keys_that_start_with_it() {
    let mut host = open();
    for key in ["a1", "a2", "b1", "ab", "b", "\u{7f}"] {
        host.put(key.as_bytes(), b"v").unwrap();
    }
    let a = Bounds::prefix("a");
    assert_eq!(
        keys(&scan(&mut host, &a, None, false).unwrap()),
        ["a1", "a2", "ab"]
    );
    let b = Bounds::prefix("b");
    assert_eq!(keys(&scan(&mut host, &b, None, true).unwrap()), ["b1", "b"]);
    let zz = Bounds::prefix("zz");
    assert_eq!(
        keys(&scan(&mut host, &zz, None, false).unwrap()),
        Vec::<String>::new()
    );
}

#[test]
fn test_a_scan_over_a_snapshot_ignores_later_writes() {
    let mut host = open();
    fill(&mut host, 5);
    let Response::Snapshot(snapshot) = host
        .call(Request::snapshot(ReadOptions::default()))
        .unwrap()
    else {
        panic!("a snapshot was expected");
    };
    host.put(b"key9999", b"late").unwrap();
    let at = scan(&mut host, &Bounds::all(), Some(snapshot), false).unwrap();
    assert_eq!(at.len(), 5);
    assert_eq!(all(&mut host, false).len(), 6);
    host.call(Request::ReleaseSnapshot(snapshot)).unwrap();
}

#[test]
fn test_a_snapshot_of_another_database_is_rejected() {
    let mut a = open();
    let mut b = open();
    fill(&mut a, 2);
    let Response::Snapshot(foreign) = b.call(Request::snapshot(ReadOptions::default())).unwrap()
    else {
        panic!("a snapshot was expected");
    };
    let error = a
        .call(Request::get(
            "key0000",
            Some(foreign),
            ReadOptions::default(),
        ))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}
