use leveldb_tokio::files::{Files, MemFiles};

#[test]
#[ignore = "known bug HOST-11"]
fn known_bug_host11_stale_lock_handle_drop_keeps_new_holders_lock() {
    let files = MemFiles::new();
    let old = files.lock().unwrap();
    files.unlock();
    let new = files.lock().unwrap();
    drop(old);
    let third = files.lock();
    assert!(
        third.is_err(),
        "a stale handle's drop released the new holder's lock"
    );
    drop(new);
}
