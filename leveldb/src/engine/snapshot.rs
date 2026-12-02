use std::collections::BTreeMap;

use crate::util::error::{ErrorKind, Result, err};
use crate::util::types::SequenceNumber;

use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_OWNER: AtomicU64 = AtomicU64::new(1);

/// The state of a database at one point in time, answered by `Request::GetSnapshot`.
///
/// It is plain data. It pins the versions it sees until it is given back with
/// `Request::ReleaseSnapshot`, once for each time it was taken; copies share that one release.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Snapshot {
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

/// A list of all live snapshots is kept in the DB.
///
/// Snapshots are stored in an ordered map keyed by sequence number, mirroring the ordered
/// linked list used by upstream LevelDB. Because several live `Snapshot` instances may share
/// the same sequence number, each entry keeps a reference count and is only removed once the
/// count reaches zero.
///
/// The list is owned by one place and needs no lock.
pub struct SnapshotList {
    snapshots: BTreeMap<SequenceNumber, usize>,
    owner: u64,
}

impl SnapshotList {
    pub fn new() -> SnapshotList {
        SnapshotList {
            snapshots: BTreeMap::new(),
            owner: NEXT_OWNER.fetch_add(1, Ordering::Relaxed),
        }
    }

    pub fn new_snapshot(&mut self, seq: SequenceNumber) -> Snapshot {
        *self.snapshots.entry(seq).or_insert(0) += 1;
        Snapshot {
            seq,
            owner: self.owner,
        }
    }

    pub fn release(&mut self, snapshot: Snapshot) {
        if snapshot.owner == self.owner {
            self.delete(snapshot.seq);
        }
    }

    /// delete decrements the reference count for the given sequence number, removing the entry
    /// entirely once no live snapshot references it.
    fn delete(&mut self, seq: SequenceNumber) {
        if let std::collections::btree_map::Entry::Occupied(mut e) = self.snapshots.entry(seq) {
            *e.get_mut() -= 1;
            if *e.get() == 0 {
                e.remove();
            }
        }
    }

    /// oldest returns the lowest sequence number of all snapshots. It returns 0 if no snapshots
    /// are present.
    pub fn oldest(&self) -> SequenceNumber {
        self.snapshots
            .keys()
            .next()
            .copied()
            .unwrap_or(SequenceNumber::ZERO)
    }

    /// newest returns the newest sequence number of all snapshots. If no snapshots are present, it
    /// returns 0.
    #[cfg(test)]
    pub fn newest(&self) -> SequenceNumber {
        self.snapshots
            .keys()
            .next_back()
            .copied()
            .unwrap_or(SequenceNumber::ZERO)
    }

    pub fn empty(&self) -> bool {
        self.snapshots.is_empty()
    }

    /// Fails with `InvalidArgument` unless `ss` was taken from this list, i.e. from this database
    /// handle. A foreign snapshot's sequence number means nothing here, and this list does not pin
    /// it, so compaction could drop the entries it would read.
    pub fn check_owned(&self, ss: &Snapshot) -> Result<()> {
        if self.owner == ss.owner {
            Ok(())
        } else {
            err(
                ErrorKind::InvalidArgument,
                "snapshot belongs to a different database",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snapshot_list() {
        let mut l = SnapshotList::new();
        assert!(l.empty());
        let a = l.new_snapshot(SequenceNumber::of(1));
        let b = l.new_snapshot(SequenceNumber::of(2));
        let c = l.new_snapshot(SequenceNumber::of(3));
        assert!(!l.empty());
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
        let mut l = SnapshotList::new();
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
        let mut l = SnapshotList::new();
        assert!(l.empty());
        let a = l.new_snapshot(SequenceNumber::of(7));
        assert!(!l.empty());
        l.release(a);
        assert!(l.empty());
        assert_eq!(l.oldest(), SequenceNumber::of(0));
        assert_eq!(l.newest(), SequenceNumber::of(0));
    }

    #[test]
    fn test_shared_sequence_refcount() {
        let mut l = SnapshotList::new();
        let a = l.new_snapshot(SequenceNumber::of(42));
        let b = l.new_snapshot(SequenceNumber::of(42));
        assert_eq!(l.oldest(), SequenceNumber::of(42));
        l.release(a);
        assert!(!l.empty());
        assert_eq!(l.oldest(), SequenceNumber::of(42));
        l.release(b);
        assert!(l.empty());
    }

    #[test]
    fn test_releasing_more_than_taken_changes_nothing() {
        let mut l = SnapshotList::new();
        let a = l.new_snapshot(SequenceNumber::of(3));
        l.release(a);
        l.release(a);
        assert!(l.empty());
    }

    #[test]
    fn test_check_owned() {
        let mut l = SnapshotList::new();
        let mut other = SnapshotList::new();
        let a = l.new_snapshot(SequenceNumber::of(1));
        let b = other.new_snapshot(SequenceNumber::of(1));
        assert!(l.check_owned(&a).is_ok());
        assert_eq!(
            l.check_owned(&b).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(other.check_owned(&b).is_ok());
    }

    #[test]
    fn test_releasing_a_foreign_snapshot_changes_nothing() {
        let mut l = SnapshotList::new();
        let mut other = SnapshotList::new();
        let _a = l.new_snapshot(SequenceNumber::of(1));
        let b = other.new_snapshot(SequenceNumber::of(1));
        l.release(b);
        assert!(!l.empty());
    }
}
