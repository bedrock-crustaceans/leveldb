use super::*;
use crate::options;

fn fresh() -> MemTable {
    MemTable::new(options::for_test().cmp)
}

#[test]
fn unknown_memtable_id_is_a_corruption_error() {
    let tables = Memtables::new(fresh());
    let e = tables.table(7).err().unwrap();
    assert_eq!(e.kind(), ErrorKind::Corruption);
    assert!(tables.table(0).unwrap().first().is_none());
}

#[test]
fn pinned_memtable_stays_readable_after_retire_until_unpinned() {
    let mut tables = Memtables::new(fresh());
    tables.pin(0);
    tables.freeze(fresh());
    assert_eq!(tables.immutable_id(), Some(0));
    assert_eq!(tables.active_id(), 1);
    tables.retire();
    assert!(tables.immutable().is_none());
    assert!(tables.table(0).is_ok());
    tables.unpin(0);
    assert!(tables.table(0).is_err());
}

#[test]
fn a_memtable_stays_pinned_until_every_pin_is_released() {
    let mut tables = Memtables::new(fresh());
    tables.pin(0);
    tables.pin(0);
    tables.freeze(fresh());
    tables.retire();
    assert_eq!(tables.retained(), (2, 1));
    tables.unpin(0);
    assert_eq!(tables.retained(), (1, 1));
    assert!(tables.table(0).is_ok());
    tables.unpin(0);
    assert_eq!(tables.retained(), (0, 0));
    assert!(tables.table(0).is_err());
}

#[test]
fn unpinning_an_id_that_was_never_pinned_changes_nothing() {
    let mut tables = Memtables::new(fresh());
    tables.pin(0);
    tables.unpin(5);
    assert_eq!(tables.retained(), (1, 0));
}

#[test]
fn a_pin_on_the_immutable_memtable_does_not_retain_it_twice() {
    let mut tables = Memtables::new(fresh());
    tables.freeze(fresh());
    tables.pin(0);
    assert_eq!(tables.retained(), (1, 0));
    tables.retire();
    assert_eq!(tables.retained(), (1, 1));
    tables.unpin(0);
    assert_eq!(tables.retained(), (0, 0));
}

#[test]
fn unpinned_memtable_is_dropped_on_retire() {
    let mut tables = Memtables::new(fresh());
    tables.freeze(fresh());
    tables.retire();
    assert!(tables.table(0).is_err());
}
