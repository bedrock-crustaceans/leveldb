use super::*;
use crate::options;
use crate::util::key_types::InternalKeyBuf;

const PUT: ValueType = ValueType::Value;
const DEL: ValueType = ValueType::Deletion;

fn seq(n: u64) -> SequenceNumber {
    SequenceNumber::new(n).unwrap()
}

fn decide(filter: &mut DropFilter, user_key: &[u8], at: u64, kind: ValueType, base: bool) -> bool {
    let cmp = options::for_test().cmp;
    let key = InternalKeyBuf::new(user_key, seq(at), kind);
    filter.should_drop(&cmp, key.as_key(), |_| base).unwrap()
}

#[test]
fn newest_entry_of_a_key_is_kept() {
    let mut filter = DropFilter::new(seq(100), false);
    assert!(!decide(&mut filter, b"a", 50, PUT, false));
}

#[test]
fn entry_shadowed_below_the_oldest_snapshot_is_dropped() {
    let mut filter = DropFilter::new(seq(100), false);
    assert!(!decide(&mut filter, b"a", 90, PUT, false));
    assert!(decide(&mut filter, b"a", 80, PUT, false));
    assert!(decide(&mut filter, b"a", 70, PUT, false));
}

#[test]
fn entry_visible_to_a_snapshot_is_kept() {
    let mut filter = DropFilter::new(seq(60), false);
    assert!(!decide(&mut filter, b"a", 90, PUT, false));
    assert!(!decide(&mut filter, b"a", 80, PUT, false));
    assert!(!decide(&mut filter, b"a", 50, PUT, false));
    assert!(decide(&mut filter, b"a", 40, PUT, false));
}

#[test]
fn the_shadow_state_resets_for_each_user_key() {
    let mut filter = DropFilter::new(seq(100), false);
    assert!(!decide(&mut filter, b"a", 90, PUT, false));
    assert!(decide(&mut filter, b"a", 80, PUT, false));
    assert!(!decide(&mut filter, b"b", 80, PUT, false));
}

#[test]
fn tombstone_is_kept_above_the_base_level() {
    let mut filter = DropFilter::new(seq(100), false);
    assert!(!decide(&mut filter, b"a", 50, DEL, false));
}

#[test]
fn tombstone_is_dropped_at_the_base_level() {
    let mut filter = DropFilter::new(seq(100), false);
    assert!(decide(&mut filter, b"a", 50, DEL, true));
}

#[test]
fn tombstone_newer_than_a_snapshot_is_kept_at_the_base_level() {
    let mut filter = DropFilter::new(seq(40), false);
    assert!(!decide(&mut filter, b"a", 50, DEL, true));
}

#[test]
fn tombstone_and_the_value_it_hides_are_both_dropped_at_the_base_level() {
    let mut filter = DropFilter::new(seq(100), false);
    assert!(decide(&mut filter, b"a", 50, DEL, true));
    assert!(decide(&mut filter, b"a", 40, PUT, true));
}

#[test]
fn snapshot_keeps_the_tombstone_and_the_value_it_hides() {
    let mut filter = DropFilter::new(seq(45), false);
    assert!(!decide(&mut filter, b"a", 50, DEL, true));
    assert!(!decide(&mut filter, b"a", 40, PUT, true));
    assert!(decide(&mut filter, b"a", 30, PUT, true));
}

#[test]
fn base_level_is_only_checked_for_a_tombstone_old_enough() {
    let cmp = options::for_test().cmp;
    let mut filter = DropFilter::new(seq(40), false);
    let key = InternalKeyBuf::new(&b"a"[..], seq(50), DEL);
    let dropped = filter
        .should_drop(&cmp, key.as_key(), |_| panic!("not consulted"))
        .unwrap();
    assert!(!dropped);
}

#[test]
fn a_key_too_short_for_a_tag_is_dropped_or_rejected_when_paranoid() {
    let cmp = options::for_test().cmp;
    let short = InternalKey::from_bytes(b"abc");
    let mut lax = DropFilter::new(seq(100), false);
    assert!(lax.should_drop(&cmp, short, |_| false).unwrap());
    let mut paranoid = DropFilter::new(seq(100), true);
    let e = paranoid.should_drop(&cmp, short, |_| false).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Corruption);
}

#[test]
fn an_unparseable_key_resets_the_shadow_state() {
    let cmp = options::for_test().cmp;
    let mut filter = DropFilter::new(seq(100), false);
    assert!(!decide(&mut filter, b"a", 90, PUT, false));
    let short = InternalKey::from_bytes(b"abc");
    filter.should_drop(&cmp, short, |_| false).unwrap();
    assert!(!decide(&mut filter, b"a", 80, PUT, false));
}

#[test]
fn a_repeated_entry_is_dropped_even_if_a_snapshot_needs_the_first_one() {
    let mut filter = DropFilter::new(seq(20), false);
    assert!(!decide(&mut filter, b"a", 50, PUT, false));
    assert!(decide(&mut filter, b"a", 50, PUT, false));
    assert!(!decide(&mut filter, b"a", 40, PUT, false));
}

#[test]
fn a_repeated_entry_of_an_unknown_type_is_dropped() {
    let cmp = options::for_test().cmp;
    let mut filter = DropFilter::new(seq(100), false);
    let mut unknown = InternalKeyBuf::new(&b"a"[..], seq(50), PUT)
        .as_key()
        .as_bytes()
        .to_vec();
    unknown[1] = 0x7f;
    let key = InternalKey::from_bytes(&unknown);
    assert!(key.parse().is_err());
    assert!(!filter.should_drop(&cmp, key, |_| false).unwrap());
    assert!(filter.should_drop(&cmp, key, |_| false).unwrap());
}
