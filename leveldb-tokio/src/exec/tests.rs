use super::*;
use crate::files::MemFiles;
use leveldb::engine::FileId;
use leveldb::{ErrorKind, FileNum};

fn pool(threads: usize) -> Arc<IoPool> {
    Arc::new(IoPool::new(threads).unwrap())
}

fn table() -> FileId {
    FileId::Table(FileNum::new(5).unwrap())
}

#[tokio::test]
async fn an_inline_request_is_answered_without_the_pool() {
    let mut exec = Executor::new(MemFiles::new(), pool(1));
    exec.submit(IoId(1), IoRequest::Create(table()), IoClass::Inline);
    let (id, result) = exec.next().await.unwrap();
    assert_eq!(id, IoId(1));
    assert!(result.is_ok());
    assert_eq!(exec.in_flight, 0);
}

#[tokio::test]
async fn a_pooled_request_completes_through_the_channel() {
    let mut exec = Executor::new(MemFiles::new(), pool(2));
    exec.submit(IoId(2), IoRequest::List, IoClass::Pooled);
    assert!(!exec.is_idle());
    let (id, result) = exec.next().await.unwrap();
    assert_eq!(id, IoId(2));
    assert!(result.is_ok());
    assert!(exec.is_idle());
}

#[tokio::test]
async fn unlock_after_the_pool_drained_is_answered_inline() {
    let mut exec = Executor::new(MemFiles::new(), pool(1));
    exec.submit(IoId(1), IoRequest::Lock, IoClass::Pooled);
    let (_, locked) = exec.next().await.unwrap();
    assert!(locked.is_ok());
    exec.submit(IoId(2), IoRequest::Unlock, IoClass::Inline);
    let (id, result) = exec.next().await.unwrap();
    assert_eq!(id, IoId(2));
    assert!(result.is_ok());
    assert!(exec.is_idle());
}

#[tokio::test]
async fn a_request_for_a_file_without_a_handle_fails() {
    let mut exec = Executor::new(MemFiles::new(), pool(1));
    exec.submit(IoId(4), IoRequest::Sync(table()), IoClass::Pooled);
    let (_, result) = exec.next().await.unwrap();
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Internal);
}
