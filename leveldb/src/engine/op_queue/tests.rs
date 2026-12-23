use crate::engine::op_queue::OpQueue;
use crate::engine::protocol::OpId;

#[test]
fn entries_leave_in_arrival_order_and_removed_ones_are_skipped() {
    let mut queue = OpQueue::default();
    for i in 0..6 {
        queue.push(OpId(i), i * 10);
    }
    assert_eq!(queue.remove(OpId(0)), Some(0));
    assert_eq!(queue.remove(OpId(3)), Some(30));
    assert_eq!(queue.remove(OpId(3)), None);
    assert_eq!(queue.front(), Some(&10));
    assert_eq!(queue.pop(), Some((OpId(1), 10)));
    assert!(queue.contains(OpId(2)) && !queue.contains(OpId(1)));
    queue.push(OpId(1), 60);
    let left: Vec<u64> = queue.take().map(|(_, entry)| entry).collect();
    assert_eq!(left, [20, 40, 50, 60]);
    assert!(queue.is_empty());
}

#[test]
fn an_id_used_twice_keeps_both_entries_in_order() {
    let mut queue = OpQueue::default();
    queue.push(OpId(1), 'a');
    queue.push(OpId(1), 'b');
    assert_eq!(queue.pop(), Some((OpId(1), 'a')));
    assert_eq!(queue.get(OpId(1)), Some(&'b'));
    assert_eq!(queue.pop(), Some((OpId(1), 'b')));
    assert_eq!(queue.pop(), None);
}
