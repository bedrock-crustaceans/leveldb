use super::*;
use leveldb::engine::IoRequest;
use leveldb_files::{Handles, MemFiles, Prepared};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

fn work(request: IoRequest) -> Work<<MemFiles as Files>::Handle> {
    match Handles::<_, ()>::new().prepare(request) {
        Prepared::Run(work) => work,
        Prepared::Answered(_) => unreachable!("the request needs a file operation"),
    }
}

#[test]
fn work_completes_through_the_sink() {
    let pool = IoPool::new(2).unwrap();
    let (sender, receiver) = mpsc::channel();
    pool.run(
        Arc::new(MemFiles::new()),
        work(IoRequest::List),
        move |result, _| {
            sender.send(result).unwrap();
        },
    );
    assert!(receiver.recv().unwrap().is_ok());
}

#[test]
fn dropping_the_pool_finishes_everything_queued() {
    let finished = Arc::new(AtomicUsize::new(0));
    let pool = IoPool::new(1).unwrap();
    for _ in 0..50 {
        let finished = finished.clone();
        pool.run(
            Arc::new(MemFiles::new()),
            work(IoRequest::List),
            move |_, _| {
                finished.fetch_add(1, Ordering::SeqCst);
            },
        );
    }
    drop(pool);
    assert_eq!(finished.load(Ordering::SeqCst), 50);
}

#[test]
fn a_panicking_sink_does_not_kill_the_thread() {
    let pool = IoPool::new(1).unwrap();
    pool.run(Arc::new(MemFiles::new()), work(IoRequest::List), |_, _| {
        std::panic::resume_unwind(Box::new("sink"));
    });
    let (sender, receiver) = mpsc::channel();
    pool.run(
        Arc::new(MemFiles::new()),
        work(IoRequest::List),
        move |_, _| {
            sender.send(()).unwrap();
        },
    );
    receiver.recv().unwrap();
}

#[test]
fn a_pool_dropped_by_its_own_thread_does_not_wait_for_itself() {
    let pool = Arc::new(IoPool::new(2).unwrap());
    let (release, released) = mpsc::channel();
    let (sender, dropped) = mpsc::channel();
    let last = pool.clone();
    pool.run(
        Arc::new(MemFiles::new()),
        work(IoRequest::List),
        move |_, _| {
            released.recv().unwrap();
            drop(last);
            sender.send(()).unwrap();
        },
    );
    drop(pool);
    release.send(()).unwrap();
    dropped
        .recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();
}
