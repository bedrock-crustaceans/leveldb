mod support;

use leveldb::engine::Request;
use support::power_loss::{Run, reopen};

#[test]
#[ignore = "known bug DUR-2"]
fn known_bug_dur2_sync_write_after_log_switch_covers_earlier_unsynced_writes() {
    let mut run = Run::new(false);
    run.put(b"a", b"1", false).unwrap();
    run.hold_work = true;
    let _ = run.call(Request::Flush);
    assert!(!run.held.is_empty(), "flush job is held");
    run.put(b"b", b"2", true).unwrap();
    let mut host = reopen(run.disk.crash_image()).expect("reopens");
    assert_eq!(host.get(b"b"), Some(b"2".to_vec()));
    assert_eq!(
        host.get(b"a"),
        Some(b"1".to_vec()),
        "a synced write must not survive while an earlier write is lost"
    );
}

#[test]
#[ignore = "known bug DUR-1"]
fn known_bug_dur1_new_table_dir_entry_is_synced_before_manifest_commit() {
    let mut run = Run::new(true);
    run.put(b"a", b"1", true).unwrap();
    run.call(Request::Flush).unwrap().unwrap();
    let mut host = reopen(run.disk.crash_image()).expect("the image must reopen");
    assert_eq!(host.get(b"a"), Some(b"1".to_vec()));
}
