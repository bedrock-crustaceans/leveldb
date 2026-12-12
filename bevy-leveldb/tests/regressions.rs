mod support;

use bevy_leveldb::LevelDb;
use support::*;

#[test]
fn regression_api4_ticket_from_another_db_does_not_take_its_result() {
    let mut a = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    let mut b = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    put(&mut a, b"k", b"value-of-A");
    put(&mut b, b"k", b"value-of-B");
    let mut ta = a.get(b"k");
    let tb = b.get(b"k");
    let foreign = b
        .take(&mut ta)
        .expect("a foreign ticket is answered at once");
    assert!(
        foreign.is_err(),
        "a foreign ticket must be rejected: {foreign:?}"
    );
    assert_eq!(
        b.wait(tb).unwrap().as_deref(),
        Some(b"value-of-B".as_slice())
    );
    assert_eq!(
        a.wait(ta).unwrap().as_deref(),
        Some(b"value-of-A".as_slice())
    );
}
