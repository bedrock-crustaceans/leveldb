use leveldb_tokio::{
    BytewiseComparator, Comparator, Db, Error, ErrorKind, FilterPolicy, MemFiles, Options,
};
use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as Atomic};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

#[derive(Clone, Default)]
struct Bomb(Arc<AtomicBool>);

impl Bomb {
    fn arm(&self) {
        self.0.store(true, Atomic::Release);
    }

    fn check(&self) {
        assert!(!self.0.load(Atomic::Acquire), "armed");
    }
}

impl Comparator for Bomb {
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.check();
        a.cmp(b)
    }

    fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        BytewiseComparator.separator(from, to)
    }

    fn successor(&self, key: &[u8]) -> Vec<u8> {
        BytewiseComparator.successor(key)
    }

    fn name(&self) -> &'static str {
        BytewiseComparator.name()
    }
}

impl FilterPolicy for Bomb {
    fn name(&self) -> &'static str {
        "bomb"
    }

    fn build_filter(&self, _: &[&[u8]], _: &mut Vec<u8>) {
        self.check();
    }

    fn may_contain(&self, _: &[u8], _: &[u8]) -> bool {
        true
    }
}

async fn failure<T: std::fmt::Debug>(
    request: impl Future<Output = leveldb_tokio::Result<T>>,
) -> Error {
    tokio::time::timeout(Duration::from_secs(20), request)
        .await
        .expect("the request hung")
        .unwrap_err()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_job_step_fails_the_close_and_releases_the_lock() {
    let bomb = Bomb::default();
    let files = MemFiles::new();
    let options = Options::default().create_if_missing(true);
    let db = Db::open_with(files.clone(), options.clone().filter_policy(bomb.clone()))
        .await
        .unwrap();
    db.put(b"a", b"1").await.unwrap();
    bomb.arm();
    let error = failure(db.close()).await;
    assert_eq!(error.kind(), ErrorKind::Internal, "{error}");
    let again = Db::open_with(files, options).await.unwrap();
    assert_eq!(again.get(b"a").await.unwrap(), Some(b"1".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_comparator_fails_the_database_and_releases_the_lock() {
    let bomb = Bomb::default();
    let files = MemFiles::new();
    let options = Options::default().create_if_missing(true);
    let db = Db::open_with(files.clone(), options.clone().comparator(bomb.clone()))
        .await
        .unwrap();
    db.put(b"a", b"1").await.unwrap();
    bomb.arm();
    let error = failure(db.put(b"b", b"2")).await;
    assert_eq!(error.kind(), ErrorKind::Internal, "{error}");
    failure(db.get(b"a")).await;
    failure(db.close()).await;
    let failed_open = Db::open_with(files.clone(), options.clone().comparator(bomb));
    assert_eq!(failure(failed_open).await.kind(), ErrorKind::Internal);
    let again = Db::open_with(files, options).await.unwrap();
    assert_eq!(again.get(b"a").await.unwrap(), Some(b"1".to_vec()));
}

struct PanickingWaker;

impl Wake for PanickingWaker {
    fn wake(self: Arc<Self>) {
        panic!("the waker of one caller");
    }
}

#[tokio::test]
async fn a_panicking_waker_of_one_caller_leaves_the_database_working() {
    let options = Options::default().create_if_missing(true);
    let db = Db::open_with(MemFiles::new(), options).await.unwrap();
    let waker = Waker::from(Arc::new(PanickingWaker));
    let mut put = std::pin::pin!(db.put(b"a", b"1"));
    assert!(
        put.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    db.put(b"b", b"2").await.unwrap();
    put.await.unwrap();
    assert_eq!(db.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    db.close().await.unwrap();
}
