use crate::support::forward::{Forward, Role, forward_files};
use leveldb_tokio::files::Files;
use leveldb_tokio::{
    BytewiseComparator, Comparator, Db, Error, ErrorKind, FilterPolicy, HostOptions, IoPool,
    MemFiles, Options, WriteOptions,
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

struct StuckSync {
    mem: MemFiles,
    stuck: Arc<AtomicBool>,
}

impl Forward for StuckSync {
    type Inner = MemFiles;
    type Handle = <MemFiles as Files>::Handle;

    fn inner(&self) -> &MemFiles {
        &self.mem
    }

    fn wrap(&self, handle: Self::Handle, _role: Role) -> Self::Handle {
        handle
    }

    fn unwrap(handle: &Self::Handle) -> &Self::Handle {
        handle
    }

    fn sync(&self, handle: &Self::Handle) -> leveldb_tokio::Result<()> {
        while self.stuck.load(Atomic::Acquire) {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.mem.sync(handle)
    }
}

forward_files!(StuckSync);

fn unanswered_after_a_shutdown(max_queued_write_bytes: usize) -> usize {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let pool = Arc::new(IoPool::new(1).unwrap());
    let stuck = Arc::new(AtomicBool::new(false));
    let bad = Waker::from(Arc::new(PanickingWaker));
    let mut puts = runtime.block_on(async {
        let files = StuckSync {
            mem: MemFiles::new(),
            stuck: stuck.clone(),
        };
        let options = Options::default()
            .create_if_missing(true)
            .max_queued_write_bytes(max_queued_write_bytes);
        let db = HostOptions::new()
            .io_pool(pool.clone())
            .open(files, options)
            .await
            .unwrap();
        stuck.store(true, Atomic::Release);
        let mut puts: Vec<_> = (0..20_u8)
            .map(|i| Box::pin(db.put_with([i], b"v", WriteOptions::synced())))
            .collect();
        for (i, put) in puts.iter_mut().enumerate() {
            let waker = if i % 8 == 1 { &bad } else { Waker::noop() };
            let polled = put.as_mut().poll(&mut Context::from_waker(waker));
            assert!(polled.is_pending());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        puts
    });
    drop(runtime);
    stuck.store(false, Atomic::Release);
    puts.iter_mut()
        .filter_map(|put| {
            let polled = put.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            polled.is_pending().then_some(())
        })
        .count()
}

#[test]
fn a_panicking_waker_at_a_runtime_shutdown_leaves_the_other_callers_answered() {
    assert_eq!(unanswered_after_a_shutdown(1 << 20), 0);
}

#[test]
fn panicking_wakers_of_held_writes_at_a_runtime_shutdown_are_harmless() {
    assert_eq!(unanswered_after_a_shutdown(1), 0);
}
