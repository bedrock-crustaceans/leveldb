use super::*;
use crate::cursor::Bounds;
use crate::engine::IterId;
use crate::{ReadOptions, WriteOptions};

fn get() -> Request {
    Request::get(b"k", None, ReadOptions::default())
}

#[test]
fn ops_deliver_to_waiters_and_number_in_order() {
    let mut ops = Ops::new();
    let a = ops.track(&get(), "a");
    let b = ops.untracked();
    assert_eq!((a, b), (OpId(0), OpId(1)));
    assert!(matches!(
        ops.route(a, Ok(Response::Value(None))),
        Routed::Deliver("a", Ok(Response::Value(None)))
    ));
    assert!(matches!(
        ops.route(b, Ok(Response::Iterator(IterId(3)))),
        Routed::Release(Request::CloseIterator(IterId(3)))
    ));
    assert!(ops.is_empty());
}

#[test]
fn ops_track_as_delivers_under_the_given_id() {
    let mut ops = Ops::new();
    ops.track_as(OpId(40), &get(), "a");
    assert!(!ops.is_empty());
    assert!(matches!(
        ops.route(OpId(40), Ok(Response::Value(None))),
        Routed::Deliver("a", Ok(Response::Value(None)))
    ));
    assert!(ops.is_empty());
}

#[test]
fn ops_abandon_cancels_flush_and_wait_idle() {
    let mut ops = Ops::new();
    for request in [Request::Flush, Request::WaitIdle] {
        let op = ops.track(&request, ());
        assert!(matches!(
            ops.abandon(op),
            (Some(()), Some(Request::Cancel(target))) if target == op
        ));
    }
}

#[test]
fn ops_abandon_cancels_once_and_releases_the_late_answer() {
    let mut ops = Ops::new();
    let waiting = ReadOptions::default().wait_for_pending_writes(true);
    let read = ops.track(
        &Request::new_bounded_iterator(None, &Bounds::all(), waiting),
        1,
    );
    let write = ops.track(&Request::put(b"k", b"v", WriteOptions::default()), 2);
    assert!(matches!(
        ops.abandon(read),
        (Some(1), Some(Request::Cancel(op))) if op == read
    ));
    assert!(matches!(ops.abandon(read), (None, None)));
    assert!(matches!(ops.abandon(write), (Some(2), None)));
    assert!(matches!(
        ops.route(read, Ok(Response::Iterator(IterId(9)))),
        Routed::Release(Request::CloseIterator(IterId(9)))
    ));
    assert!(matches!(
        ops.route(write, Ok(Response::Written)),
        Routed::Dropped
    ));
}
