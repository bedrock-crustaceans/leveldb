use super::*;
use crate::files::MemFiles;
use leveldb::ReadOptions;
use tokio::sync::oneshot::error::TryRecvError;

fn task() -> Task<MemFiles> {
    let (_, received) = mpsc::unbounded_channel();
    let (opened, _) = oneshot::channel();
    let options = Options::default().create_if_missing(true);
    let pool = Arc::new(IoPool::new(1).unwrap());
    Task::new(
        MemFiles::new(),
        options,
        received,
        opened,
        pool,
        Arc::new(Shared::default()),
    )
    .unwrap()
}

fn read(task: &mut Task<MemFiles>, op: u64) -> oneshot::Receiver<Result<Response>> {
    let (reply, answer) = oneshot::channel();
    task.accept(Command::Submit {
        op: OpId(op),
        request: Request::get(b"k", None, ReadOptions::default()),
        reply: Some(reply),
    });
    answer
}

#[test]
fn a_cancel_command_abandons_only_the_read_it_names() {
    let mut task = task();
    let mut first = read(&mut task, 1000);
    let mut second = read(&mut task, 1001);
    task.accept(Command::Cancel(OpId(1000)));
    assert_eq!(first.try_recv().unwrap_err(), TryRecvError::Closed);
    assert_eq!(second.try_recv().unwrap_err(), TryRecvError::Empty);
    task.accept(Command::Cancel(OpId(1000)));
    assert_eq!(second.try_recv().unwrap_err(), TryRecvError::Empty);
}

#[test]
fn an_answered_read_is_delivered_under_its_caller_assigned_id() {
    let mut task = task();
    let mut answer = read(&mut task, 1007);
    task.route(OpId(1007), Ok(Response::Value(None)));
    assert!(matches!(answer.try_recv(), Ok(Ok(Response::Value(None)))));
    task.accept(Command::Cancel(OpId(1007)));
    assert!(task.ops.is_empty());
}

#[test]
fn ids_the_task_picks_do_not_collide_with_the_handles() {
    let task = task();
    let first = task.shared.next_op();
    let second = task.shared.next_op();
    assert_ne!(first, second);
}
