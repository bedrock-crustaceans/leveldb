use super::*;
use crate::engine::write_batch::WriteBatch;

fn write(size: usize) -> Request {
    let mut batch = WriteBatch::new();
    batch.put(b"k", vec![0; size]);
    Request::Write { batch, sync: false }
}

fn get() -> Request {
    Request::get(b"k", None, crate::ReadOptions::default())
}

fn gate<T>(limit: usize) -> WriteGate<T> {
    WriteGate::new(&Options::default().max_queued_write_bytes(limit))
}

#[test]
fn a_write_over_the_limit_waits_for_an_answer_and_keeps_requests_behind_it_in_order() {
    let mut gate = gate(10);
    assert!(gate.submit(OpId(1), write(100), 'a').is_some());
    assert!(gate.submit(OpId(2), write(1), 'b').is_none());
    assert!(gate.submit(OpId(3), get(), 'c').is_none());
    assert!(gate.release().is_none());
    gate.complete(OpId(1));
    assert_eq!(
        gate.release().map(|(op, _, p)| (op, p)),
        Some((OpId(2), 'b'))
    );
    assert_eq!(
        gate.release().map(|(op, _, p)| (op, p)),
        Some((OpId(3), 'c'))
    );
    assert!(gate.release().is_none());
    assert!(gate.is_empty());
}

#[test]
fn reads_pass_while_nothing_is_held() {
    let mut gate = gate(0);
    assert!(gate.submit(OpId(1), write(1), ()).is_some());
    assert!(gate.submit(OpId(2), get(), ()).is_some());
}

#[test]
fn a_held_request_can_be_cancelled_and_holding_turned_off() {
    let mut gate = gate(0);
    assert!(gate.submit(OpId(1), write(5), ()).is_some());
    assert!(gate.submit(OpId(2), write(5), ()).is_none());
    assert!(gate.submit(OpId(3), write(5), ()).is_none());
    assert!(gate.cancel(OpId(2)));
    assert!(!gate.cancel(OpId(2)));
    gate.set_enabled(false);
    assert!(!gate.can_release());
    assert!(gate.submit(OpId(4), write(5), ()).is_none());
    gate.complete(OpId(1));
    assert_eq!(gate.release().map(|(op, _, ())| op), Some(OpId(3)));
    gate.complete(OpId(3));
    assert_eq!(gate.release().map(|(op, _, ())| op), Some(OpId(4)));
    assert!(gate.submit(OpId(5), write(5), ()).is_some());
}
