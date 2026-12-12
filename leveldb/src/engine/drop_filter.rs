use crate::util::cmp::Comparator;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::key_types::{InternalKey, ParsedInternalKey, UserKey, ValueType};
use crate::util::types::SequenceNumber;
use std::cmp::Ordering;

pub(super) struct DropFilter {
    smallest_seq: SequenceNumber,
    paranoid: bool,
    current_ukey: Option<Vec<u8>>,
    last_seq_for_key: SequenceNumber,
}

impl DropFilter {
    pub(super) fn new(smallest_seq: SequenceNumber, paranoid: bool) -> DropFilter {
        DropFilter {
            smallest_seq,
            paranoid,
            current_ukey: None,
            last_seq_for_key: SequenceNumber::MAX,
        }
    }

    pub(super) fn should_drop(
        &mut self,
        cmp: &dyn Comparator,
        key: InternalKey<'_>,
        is_base_level: impl FnOnce(UserKey<'_>) -> bool,
    ) -> Result<bool> {
        let Ok(ParsedInternalKey {
            user_key,
            seq,
            value_type,
        }) = key.parse()
        else {
            if key.tag().is_none() && self.paranoid {
                return Err(Error::new(
                    ErrorKind::Corruption,
                    "internal key shorter than 8 bytes",
                ));
            }
            self.last_seq_for_key = SequenceNumber::MAX;
            self.current_ukey = None;
            return Ok(key.tag().is_none());
        };
        let same = self
            .current_ukey
            .as_deref()
            .is_some_and(|current| cmp.compare(user_key.as_bytes(), current) == Ordering::Equal);
        if !same {
            let current = self.current_ukey.get_or_insert_with(Vec::new);
            current.clear();
            current.extend_from_slice(user_key.as_bytes());
            self.last_seq_for_key = SequenceNumber::MAX;
        }
        let drop = self.last_seq_for_key <= self.smallest_seq
            || (value_type == ValueType::Deletion
                && seq <= self.smallest_seq
                && is_base_level(user_key));
        self.last_seq_for_key = seq;
        Ok(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use crate::util::key_types::InternalKeyBuf;

    const PUT: ValueType = ValueType::Value;
    const DEL: ValueType = ValueType::Deletion;

    fn seq(n: u64) -> SequenceNumber {
        SequenceNumber::new(n).unwrap()
    }

    fn decide(
        filter: &mut DropFilter,
        user_key: &[u8],
        at: u64,
        kind: ValueType,
        base: bool,
    ) -> bool {
        let cmp = options::for_test().cmp;
        let key = InternalKeyBuf::new(user_key, seq(at), kind);
        filter.should_drop(&cmp, key.as_key(), |_| base).unwrap()
    }

    #[test]
    fn test_newest_entry_of_a_key_is_kept() {
        let mut filter = DropFilter::new(seq(100), false);
        assert!(!decide(&mut filter, b"a", 50, PUT, false));
    }

    #[test]
    fn test_entry_shadowed_below_the_oldest_snapshot_is_dropped() {
        let mut filter = DropFilter::new(seq(100), false);
        assert!(!decide(&mut filter, b"a", 90, PUT, false));
        assert!(decide(&mut filter, b"a", 80, PUT, false));
        assert!(decide(&mut filter, b"a", 70, PUT, false));
    }

    #[test]
    fn test_entry_visible_to_a_snapshot_is_kept() {
        let mut filter = DropFilter::new(seq(60), false);
        assert!(!decide(&mut filter, b"a", 90, PUT, false));
        assert!(!decide(&mut filter, b"a", 80, PUT, false));
        assert!(!decide(&mut filter, b"a", 50, PUT, false));
        assert!(decide(&mut filter, b"a", 40, PUT, false));
    }

    #[test]
    fn test_the_shadow_state_resets_for_each_user_key() {
        let mut filter = DropFilter::new(seq(100), false);
        assert!(!decide(&mut filter, b"a", 90, PUT, false));
        assert!(decide(&mut filter, b"a", 80, PUT, false));
        assert!(!decide(&mut filter, b"b", 80, PUT, false));
    }

    #[test]
    fn test_tombstone_is_kept_above_the_base_level() {
        let mut filter = DropFilter::new(seq(100), false);
        assert!(!decide(&mut filter, b"a", 50, DEL, false));
    }

    #[test]
    fn test_tombstone_is_dropped_at_the_base_level() {
        let mut filter = DropFilter::new(seq(100), false);
        assert!(decide(&mut filter, b"a", 50, DEL, true));
    }

    #[test]
    fn test_tombstone_newer_than_a_snapshot_is_kept_at_the_base_level() {
        let mut filter = DropFilter::new(seq(40), false);
        assert!(!decide(&mut filter, b"a", 50, DEL, true));
    }

    #[test]
    fn test_tombstone_and_the_value_it_hides_are_both_dropped_at_the_base_level() {
        let mut filter = DropFilter::new(seq(100), false);
        assert!(decide(&mut filter, b"a", 50, DEL, true));
        assert!(decide(&mut filter, b"a", 40, PUT, true));
    }

    #[test]
    fn test_snapshot_keeps_the_tombstone_and_the_value_it_hides() {
        let mut filter = DropFilter::new(seq(45), false);
        assert!(!decide(&mut filter, b"a", 50, DEL, true));
        assert!(!decide(&mut filter, b"a", 40, PUT, true));
        assert!(decide(&mut filter, b"a", 30, PUT, true));
    }

    #[test]
    fn test_base_level_is_only_checked_for_a_tombstone_old_enough() {
        let cmp = options::for_test().cmp;
        let mut filter = DropFilter::new(seq(40), false);
        let key = InternalKeyBuf::new(&b"a"[..], seq(50), DEL);
        let dropped = filter
            .should_drop(&cmp, key.as_key(), |_| panic!("not consulted"))
            .unwrap();
        assert!(!dropped);
    }

    #[test]
    fn test_a_key_too_short_for_a_tag_is_dropped_or_rejected_when_paranoid() {
        let cmp = options::for_test().cmp;
        let short = InternalKey::from_bytes(b"abc");
        let mut lax = DropFilter::new(seq(100), false);
        assert!(lax.should_drop(&cmp, short, |_| false).unwrap());
        let mut paranoid = DropFilter::new(seq(100), true);
        let e = paranoid.should_drop(&cmp, short, |_| false).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Corruption);
    }

    #[test]
    fn test_an_unparseable_key_resets_the_shadow_state() {
        let cmp = options::for_test().cmp;
        let mut filter = DropFilter::new(seq(100), false);
        assert!(!decide(&mut filter, b"a", 90, PUT, false));
        let short = InternalKey::from_bytes(b"abc");
        filter.should_drop(&cmp, short, |_| false).unwrap();
        assert!(!decide(&mut filter, b"a", 80, PUT, false));
    }
}
