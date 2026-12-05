use rustc_hash::FxHashMap;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use crate::util::error::{ErrorKind, Result, err};
use crate::util::types::SequenceNumber;

/// The state of a database at one point in time, answered by `Request::GetSnapshot`.
///
/// It is plain data with an identity of its own. It pins the versions it sees until it is given
/// back with `Request::ReleaseSnapshot`; copies share that one release, and releasing it again
/// does nothing. Reading as of a released snapshot fails with `InvalidArgument`.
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
            .field("sequence", &self.sequence())
            .finish()
    }
}

/// The live snapshots of one database, by id, and how many are live at each sequence number so
/// the oldest one is found in order, like upstream's ordered list. Owned by one place, no lock.
pub struct SnapshotList {
    live: FxHashMap<u64, SequenceNumber>,
    snapshots: BTreeMap<SequenceNumber, usize>,
    next_id: u64,
    owner: u64,
}

impl SnapshotList {
    pub fn new(owner: u64) -> SnapshotList {
        SnapshotList {
            live: FxHashMap::default(),
            snapshots: BTreeMap::new(),
            next_id: 0,
            owner,
        }
    }

    pub fn new_snapshot(&mut self, seq: SequenceNumber) -> Snapshot {
        let id = self.next_id;
        self.next_id += 1;
        self.live.insert(id, seq);
        *self.snapshots.entry(seq).or_insert(0) += 1;
        Snapshot {
            id,
            seq,
            owner: self.owner,
        }
    }

    pub fn release(&mut self, snapshot: Snapshot) {
        if self.check_live(&snapshot).is_ok() {
            self.live.remove(&snapshot.id);
            self.delete(snapshot.seq);
        }
    }

    fn delete(&mut self, seq: SequenceNumber) {
        if let Entry::Occupied(mut e) = self.snapshots.entry(seq) {
            *e.get_mut() -= 1;
            if *e.get() == 0 {
                e.remove();
            }
        }
    }

    /// The lowest sequence number of all snapshots, or 0 if there are none.
    pub fn oldest(&self) -> SequenceNumber {
        self.snapshots
            .keys()
            .next()
            .copied()
            .unwrap_or(SequenceNumber::ZERO)
    }

    /// The highest sequence number of all snapshots, or 0 if there are none.
    #[cfg(test)]
    pub fn newest(&self) -> SequenceNumber {
        self.snapshots
            .keys()
            .next_back()
            .copied()
            .unwrap_or(SequenceNumber::ZERO)
    }

    pub fn len(&self) -> usize {
        self.live.len()
    }

    pub fn is_empty(&self) -> bool {
        self.snapshots.is_empty()
    }

    /// Fails with `InvalidArgument` unless `snapshot` was taken from this list and is not released
    /// yet.
    /// This list pins neither a foreign nor a released snapshot, so compaction could drop the
    /// entries a read as of it would need.
    pub fn check_live(&self, snapshot: &Snapshot) -> Result<()> {
        if self.owner != snapshot.owner {
            return err(
                ErrorKind::InvalidArgument,
                "snapshot belongs to a different database",
            );
        }
        if self.live.get(&snapshot.id) != Some(&snapshot.seq) {
            return err(ErrorKind::InvalidArgument, "snapshot was released");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snapshot_list() {
        let mut l = SnapshotList::new(1);
        assert!(l.is_empty());
        let a = l.new_snapshot(SequenceNumber::of(1));
        let b = l.new_snapshot(SequenceNumber::of(2));
        let c = l.new_snapshot(SequenceNumber::of(3));
        assert!(!l.is_empty());
        assert_eq!(l.oldest(), SequenceNumber::of(1));
        assert_eq!(l.newest(), SequenceNumber::of(3));
        l.release(c);
        assert_eq!(l.newest(), SequenceNumber::of(2));
        assert_eq!(l.oldest(), SequenceNumber::of(1));
        l.release(b);
        assert_eq!(l.oldest(), SequenceNumber::of(1));
        l.release(a);
        assert_eq!(l.oldest(), SequenceNumber::of(0));
    }

    #[test]
    fn test_oldest_uses_sequence_not_handle_order() {
        let mut l = SnapshotList::new(1);
        let _high = l.new_snapshot(SequenceNumber::of(100));
        let low = l.new_snapshot(SequenceNumber::of(5));
        assert_eq!(l.oldest(), SequenceNumber::of(5));
        assert_eq!(l.newest(), SequenceNumber::of(100));
        l.release(low);
        assert_eq!(l.oldest(), SequenceNumber::of(100));
        assert_eq!(l.newest(), SequenceNumber::of(100));
    }

    #[test]
    fn test_empty_resets_after_all_released() {
        let mut l = SnapshotList::new(1);
        assert!(l.is_empty());
        let a = l.new_snapshot(SequenceNumber::of(7));
        assert!(!l.is_empty());
        l.release(a);
        assert!(l.is_empty());
        assert_eq!(l.oldest(), SequenceNumber::of(0));
        assert_eq!(l.newest(), SequenceNumber::of(0));
    }

    #[test]
    fn test_shared_sequence_refcount() {
        let mut l = SnapshotList::new(1);
        let a = l.new_snapshot(SequenceNumber::of(42));
        let b = l.new_snapshot(SequenceNumber::of(42));
        assert_eq!(l.oldest(), SequenceNumber::of(42));
        l.release(a);
        assert!(!l.is_empty());
        assert_eq!(l.oldest(), SequenceNumber::of(42));
        l.release(b);
        assert!(l.is_empty());
    }

    #[test]
    fn test_releasing_more_than_taken_changes_nothing() {
        let mut l = SnapshotList::new(1);
        let a = l.new_snapshot(SequenceNumber::of(3));
        l.release(a);
        l.release(a);
        assert!(l.is_empty());
    }

    #[test]
    fn test_a_double_release_does_not_unpin_another_snapshot_at_the_same_sequence() {
        let mut l = SnapshotList::new(1);
        let a = l.new_snapshot(SequenceNumber::of(42));
        let b = l.new_snapshot(SequenceNumber::of(42));
        l.release(a);
        l.release(a);
        assert_eq!(l.oldest(), SequenceNumber::of(42));
        assert!(l.check_live(&b).is_ok());
        l.release(b);
        assert!(l.is_empty());
    }

    #[test]
    fn test_check_live_rejects_a_released_snapshot() {
        let mut l = SnapshotList::new(1);
        let a = l.new_snapshot(SequenceNumber::of(9));
        let b = l.new_snapshot(SequenceNumber::of(9));
        l.release(a);
        assert_eq!(
            l.check_live(&a).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(l.check_live(&b).is_ok());
    }

    #[test]
    fn test_check_live_rejects_foreign_snapshots() {
        let mut l = SnapshotList::new(1);
        let mut other = SnapshotList::new(2);
        let a = l.new_snapshot(SequenceNumber::of(1));
        let b = other.new_snapshot(SequenceNumber::of(1));
        assert!(l.check_live(&a).is_ok());
        assert_eq!(
            l.check_live(&b).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(other.check_live(&b).is_ok());
    }

    #[test]
    fn test_releasing_a_foreign_snapshot_changes_nothing() {
        let mut l = SnapshotList::new(1);
        let mut other = SnapshotList::new(2);
        let _a = l.new_snapshot(SequenceNumber::of(1));
        let b = other.new_snapshot(SequenceNumber::of(1));
        l.release(b);
        assert!(!l.is_empty());
    }

    #[test]
    fn test_the_instance_tag_rejects_a_foreign_snapshot_that_matches_a_live_one() {
        let mut l = SnapshotList::new(1);
        let mut other = SnapshotList::new(2);
        let _a = l.new_snapshot(SequenceNumber::of(5));
        let b = other.new_snapshot(SequenceNumber::of(5));
        assert!(l.check_live(&b).is_err());
        l.release(b);
        assert!(!l.is_empty());
    }
}
