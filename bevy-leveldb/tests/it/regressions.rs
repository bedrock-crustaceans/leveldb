use crate::support::*;
use bevy_leveldb::{ErrorKind, LevelDb};
use std::task::Poll;

#[test]
fn regression_api4_ticket_from_another_db_does_not_take_its_result() {
    let mut a = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    let mut b = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    put(&mut a, b"k", b"value-of-A");
    put(&mut b, b"k", b"value-of-B");
    let mut ta = a.get(b"k");
    let tb = b.get(b"k");
    let foreign = b
        .take(&mut ta)
        .expect("a foreign ticket is answered at once");
    assert!(
        foreign.is_err(),
        "a foreign ticket must be rejected: {foreign:?}"
    );
    assert_eq!(
        b.wait(tb).unwrap().as_deref(),
        Some(b"value-of-B".as_slice())
    );
    assert_eq!(
        a.wait(ta).unwrap().as_deref(),
        Some(b"value-of-A".as_slice())
    );
}

#[test]
fn a_cursor_is_refused_by_another_database() {
    let mut a = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    let mut b = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    put(&mut a, b"a", b"of-a");
    put(&mut b, b"b", b"of-b");
    let opening = a.cursor();
    let on_a = wait(&mut a, opening).unwrap();
    let opening = b.cursor();
    let on_b = wait(&mut b, opening).unwrap();
    assert_eq!(on_a.id(), on_b.id());
    assert_ne!(on_a, on_b);

    let step = on_a.seek_to_first(&mut b);
    let refused = wait(&mut b, step).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
    let close = b.close_iter(on_a);
    let refused = wait(&mut b, close).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidArgument);

    let step = on_b.seek_to_first(&mut b);
    let entry = wait(&mut b, step).unwrap().unwrap();
    assert_eq!(entry.1, b"of-b"[..]);
}

#[test]
fn a_scan_and_a_snapshot_are_refused_by_another_database() {
    let mut a = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    let mut b = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    put(&mut a, b"a", b"of-a");
    put(&mut b, b"b", b"of-b");

    let mut scan = a.iter();
    let Poll::Ready(Some(Err(refused))) = scan.poll(&mut b) else {
        panic!("the scan was not refused");
    };
    assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
    let first = loop {
        match scan.poll(&mut a) {
            Poll::Ready(entry) => break entry,
            Poll::Pending => drop(pump(&mut a)),
        }
    };
    assert_eq!(first.unwrap().unwrap().1, b"of-a"[..]);

    let snapshot = a.snapshot();
    let snapshot = wait(&mut a, snapshot).unwrap();
    let get = b.at(&snapshot).get(b"b");
    let refused = wait(&mut b, get).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
}
