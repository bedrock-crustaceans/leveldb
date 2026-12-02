mod support;

use leveldb::{ErrorKind, Options};
use support::{Host, Order, run_destroy};

#[test]
fn test_destroy_removes_a_closed_database_and_refuses_an_open_one() {
    let options = Options::default().create_if_missing(true);
    let mut host = Host::open(support::Mem::new(), options, Order::Forward);
    host.put(b"key", b"value").unwrap();
    host.flush();
    assert!(!host.mem.files().is_empty());

    let mut open_image = host.mem.clone();
    let refused = run_destroy(&mut open_image).finished.unwrap().unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Locked);
    assert!(!open_image.files().is_empty());

    host.close(true).unwrap();
    let run = run_destroy(&mut host.mem);
    assert!(matches!(run.finished, Some(Ok(()))));
    assert!(host.mem.files().is_empty());
}
