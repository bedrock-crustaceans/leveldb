use leveldb::Options;
use leveldb_tokio::Db;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "known bug HOST-3"]
async fn known_bug_host3_unawaited_puts_do_not_surface_busy() {
    let db = Db::open_in_memory(Options::default()).await.unwrap();
    let pending: Vec<_> = (0..200_000u32)
        .map(|i| db.put(i.to_be_bytes(), vec![0u8; 1024]))
        .collect();
    let mut busy = 0;
    for p in pending {
        if matches!(p.await, Err(e) if e.kind() == leveldb_tokio::ErrorKind::Busy) {
            busy += 1;
        }
    }
    assert_eq!(busy, 0);
}
