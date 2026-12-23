use super::*;
use crate::task::Reply;
use leveldb::engine::Request;

fn unanswered(cancel: Option<OpId>) -> (Answer, Reply, mpsc::UnboundedReceiver<Command>) {
    let (reply, receiver) = oneshot::channel();
    let (commands, submitted) = mpsc::unbounded_channel();
    let answer = Answer {
        receiver,
        commands,
        cancel,
        answered: false,
    };
    (answer, reply, submitted)
}

#[test]
fn a_reply_sent_after_the_answer_is_dropped_comes_back_to_the_task() {
    let (answer, reply, mut submitted) = unanswered(Some(OpId(1)));
    drop(answer);
    assert!(matches!(submitted.try_recv(), Ok(Command::Cancel(OpId(1)))));
    let late = reply.send(Ok(Response::Value(None)));
    assert!(late.is_err(), "the task would think the caller took it");
}

#[test]
fn an_iterator_answered_before_the_drop_is_closed_by_the_answer() {
    let (answer, reply, mut submitted) = unanswered(Some(OpId(2)));
    let iterator = leveldb::engine::IterId(7);
    reply.send(Ok(Response::Iterator(iterator))).unwrap();
    drop(answer);
    assert!(matches!(
        submitted.try_recv(),
        Ok(Command::Fire(Request::CloseIterator(id))) if id == iterator
    ));
    assert!(submitted.try_recv().is_err());
}

#[test]
fn the_public_types_are_send_and_sync() {
    fn shareable<T: Send + Sync>() {}
    shareable::<crate::Db>();
    shareable::<crate::Snapshot>();
    shareable::<crate::Cursor>();
    shareable::<crate::Entries>();
    shareable::<Pending<Vec<u8>>>();
}
