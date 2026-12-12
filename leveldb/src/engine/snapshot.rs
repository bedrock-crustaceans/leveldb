use rustc_hash::FxHashMap;
use std::collections::BTreeMap;

use crate::util::error::{ErrorKind, Result, err};
use crate::util::types::SequenceNumber;

/// The state of a database at one point in time, answered by `Request::GetSnapshot`.
///
/// It pins the versions it sees until released with `Request::ReleaseSnapshot`. Copies share one
/// release, and releasing again does nothing. Reading as of a released snapshot fails with
/// `InvalidArgument`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Snapshot {
    id: u64,
    seq: SequenceNumber,
    owner: u64,
}

impl Snapshot {
    /// The sequence number of the last write the snapshot sees.
    #[must_use]
    pub fn sequence(&self) -> SequenceNumber {
        self.seq
    }
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("sequence", &self.seq)
            .finish_non_exhaustive()
    }
}

/// The live snapshots of one database, by id, with a pin count per sequence number.
pub struct SnapshotList {
    held: FxHashMap<u64, SequenceNumber>,
    pins: BTreeMap<SequenceNumber, usize>,
    next_id: u64,
    owner: u64,
}

impl SnapshotList {
    pub fn new(owner: u64) -> SnapshotList {
        SnapshotList {
            held: FxHashMap::default(),
            pins: BTreeMap::new(),
            next_id: 0,
            owner,
        }
    }

    pub fn new_snapshot(&mut self, seq: SequenceNumber) -> Snapshot {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        self.held.insert(id, seq);
        let pinned = self.pins.entry(seq).or_default();
        *pinned = pinned.saturating_add(1);
        Snapshot {
            id,
            seq,
            owner: self.owner,
        }
    }

    pub fn release(&mut self, snapshot: Snapshot) {
        if self.check_live(&snapshot).is_err() {
            return;
        }
        self.held.remove(&snapshot.id);
        let Some(pinned) = self.pins.get_mut(&snapshot.seq) else {
            return;
        };
        *pinned = pinned.saturating_sub(1);
        if *pinned == 0 {
            self.pins.remove(&snapshot.seq);
        }
    }

    /// The lowest sequence number of all snapshots, or 0 if there are none.
    pub fn oldest(&self) -> SequenceNumber {
        self.pins
            .first_key_value()
            .map_or(SequenceNumber::ZERO, |(&seq, _)| seq)
    }

    /// The highest sequence number of all snapshots, or 0 if there are none.
    #[cfg(test)]
    pub fn newest(&self) -> SequenceNumber {
        self.pins
            .last_key_value()
            .map_or(SequenceNumber::ZERO, |(&seq, _)| seq)
    }

    pub fn len(&self) -> usize {
        self.held.len()
    }

    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// Fails with `InvalidArgument` unless `snapshot` was taken from this list and is not released.
    /// Compaction could drop entries a foreign or released snapshot needs.
    pub fn check_live(&self, snapshot: &Snapshot) -> Result<()> {
        if self.owner != snapshot.owner {
            return err(
                ErrorKind::InvalidArgument,
                "snapshot belongs to a different database",
            );
        }
        match self.held.get(&snapshot.id) {
            Some(seq) if *seq == snapshot.seq => Ok(()),
            _ => err(ErrorKind::InvalidArgument, "snapshot was released"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seq(n: u64) -> SequenceNumber {
        SequenceNumber::of(n)
    }

    #[test]
    fn extremes_follow_releases() {
        let mut list = SnapshotList::new(1);
        let low = list.new_snapshot(seq(10));
        let mid = list.new_snapshot(seq(20));
        let high = list.new_snapshot(seq(30));
        assert_eq!((list.oldest(), list.newest()), (seq(10), seq(30)));
        list.release(high);
        assert_eq!((list.oldest(), list.newest()), (seq(10), seq(20)));
        list.release(low);
        assert_eq!((list.oldest(), list.newest()), (seq(20), seq(20)));
        list.release(mid);
        assert_eq!((list.oldest(), list.newest()), (seq(0), seq(0)));
        assert!(list.is_empty());
    }

    #[test]
    fn oldest_orders_by_sequence_not_by_taking_order() {
        let mut list = SnapshotList::new(1);
        let _late = list.new_snapshot(seq(100));
        let early = list.new_snapshot(seq(5));
        assert_eq!(list.oldest(), seq(5));
        list.release(early);
        assert_eq!(list.oldest(), seq(100));
    }

    #[test]
    fn snapshots_at_one_sequence_pin_it_until_all_are_released() {
        let mut list = SnapshotList::new(1);
        let a = list.new_snapshot(seq(42));
        let b = list.new_snapshot(seq(42));
        assert_eq!(list.len(), 2);
        list.release(a);
        list.release(a);
        assert_eq!(list.oldest(), seq(42));
        assert!(list.check_live(&b).is_ok());
        list.release(b);
        assert!(list.is_empty());
        assert_eq!(list.oldest(), seq(0));
    }

    #[test]
    fn released_snapshots_are_not_live() {
        let mut list = SnapshotList::new(1);
        let a = list.new_snapshot(seq(9));
        let b = list.new_snapshot(seq(9));
        list.release(a);
        let refused = list.check_live(&a).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
        assert!(list.check_live(&b).is_ok());
    }

    #[test]
    fn foreign_snapshots_are_rejected_and_cannot_release() {
        let mut list = SnapshotList::new(1);
        let mut other = SnapshotList::new(2);
        let _mine = list.new_snapshot(seq(5));
        let theirs = other.new_snapshot(seq(5));
        let refused = list.check_live(&theirs).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
        list.release(theirs);
        assert_eq!(list.len(), 1);
        assert!(other.check_live(&theirs).is_ok());
    }
}
