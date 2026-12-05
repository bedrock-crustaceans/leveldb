use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options};
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

#[cfg(unix)]
#[test]
#[ignore = "known bug DUR-3"]
fn known_bug_dur3_dir_sync_failure_is_reported() {
    use leveldb::engine::{FileId, parse_file_name};
    use leveldb_tokio::files::{Files, StdFiles};
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("m0-dur3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let files = StdFiles::new(&dir);
    let temp = parse_file_name("000005.dbtmp").unwrap();
    drop(files.create(temp).unwrap());
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o300)).unwrap();
    let renamed = files.rename(temp, FileId::Current);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(renamed.is_err());
}

#[test]
#[ignore = "known bug HOST-15"]
fn known_bug_host15_open_outside_a_runtime_does_not_panic() {
    let result = std::panic::catch_unwind(|| {
        let future = Db::open_in_memory(Options::default().create_if_missing(true));
        let mut future = pin!(future);
        let mut cx = Context::from_waker(Waker::noop());
        matches!(
            future.as_mut().poll(&mut cx),
            Poll::Ready(_) | Poll::Pending
        )
    });
    assert!(result.is_ok());
}

#[test]
#[ignore = "known bug HOST-10"]
fn known_bug_host10_memfiles_crash_image_excludes_unsynced_writes() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let files = MemFiles::new();
        let db = Db::open_with(files.clone(), Options::default().create_if_missing(true))
            .await
            .unwrap();
        db.put("k", "unsynced-value").await.unwrap();
        let found = files
            .files()
            .values()
            .any(|data| data.windows(14).any(|w| w == b"unsynced-value"));
        let _ = db.close().await;
        assert!(
            !found,
            "the crash image contains a write that was never synced"
        );
    });
}
