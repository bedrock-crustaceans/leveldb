use std::collections::BTreeMap;

use crate::util::error::{Result, StatusCode, err};
use crate::util::types::{SequenceNumber, Shared, share};

use std::sync::Arc;

/// An `InnerSnapshot` is shared by several `Snapshot`s. This enables cloning snapshots, and a
/// snapshot is released once the last instance is dropped.
#[derive(Clone)]
struct InnerSnapshot {
    seq: SequenceNumber,
    sl: Shared<InnerSnapshotList>,
}

impl Drop for InnerSnapshot {
    fn drop(&mut self) {
        self.sl.write().delete(self.seq);
    }
}

/// The state of a database at one point in time, from [`DB::get_snapshot`](crate::DB::get_snapshot).
/// Clones share the snapshot, which is released when the last one is dropped.
#[derive(Clone)]
pub struct Snapshot {
    inner: Arc<InnerSnapshot>,
}

impl Snapshot {
    /// The sequence number of the last write the snapshot sees.
    #[must_use]
    pub fn sequence(&self) -> SequenceNumber {
        self.inner.seq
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
struct InnerSnapshotList {
    snapshots: BTreeMap<SequenceNumber, usize>,
}

pub struct SnapshotList {
    inner: Shared<InnerSnapshotList>,
}

impl SnapshotList {
    pub fn new() -> SnapshotList {
        SnapshotList {
            inner: share(InnerSnapshotList {
                snapshots: BTreeMap::new(),
            }),
        }
    }

    pub fn new_snapshot(&mut self, seq: SequenceNumber) -> Snapshot {
        let inner = self.inner.clone();
        {
            let mut sl = self.inner.write();
            *sl.snapshots.entry(seq).or_insert(0) += 1;
        }

        Snapshot {
            inner: Arc::new(InnerSnapshot { seq, sl: inner }),
        }
    }

    /// oldest returns the lowest sequence number of all snapshots. It returns 0 if no snapshots
    /// are present.
    pub fn oldest(&self) -> SequenceNumber {
        self.inner
            .read()
            .snapshots
            .keys()
            .next()
            .copied()
            .unwrap_or(SequenceNumber::ZERO)
    }

    /// newest returns the newest sequence number of all snapshots. If no snapshots are present, it
    /// returns 0.
    #[cfg(test)]
    pub fn newest(&self) -> SequenceNumber {
        self.inner
            .read()
            .snapshots
            .keys()
            .next_back()
            .copied()
            .unwrap_or(SequenceNumber::ZERO)
    }

    pub fn empty(&self) -> bool {
        self.inner.read().snapshots.is_empty()
    }

    /// Fails with `InvalidArgument` unless `ss` was taken from this list, i.e. from this database
    /// handle. A foreign snapshot's sequence number means nothing here, and this list does not pin
    /// it, so compaction could drop the entries it would read.
    pub fn check_owned(&self, ss: &Snapshot) -> Result<()> {
        if Arc::ptr_eq(&self.inner, &ss.inner.sl) {
            Ok(())
        } else {
            err(
                StatusCode::InvalidArgument,
                "snapshot belongs to a different database",
            )
        }
    }
}

impl InnerSnapshotList {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[allow(unused_variables)]
    #[test]
    fn test_snapshot_list() {
        let mut l = SnapshotList::new();

        {
            assert!(l.empty());
            let a = l.new_snapshot(SequenceNumber::of(1));

            {
                let b = l.new_snapshot(SequenceNumber::of(2));

                {
                    let c = l.new_snapshot(SequenceNumber::of(3));

                    assert!(!l.empty());
                    assert_eq!(l.oldest(), SequenceNumber::of(1));
                    assert_eq!(l.newest(), SequenceNumber::of(3));
                }

                assert_eq!(l.newest(), SequenceNumber::of(2));
                assert_eq!(l.oldest(), SequenceNumber::of(1));
            }

            assert_eq!(l.oldest(), SequenceNumber::of(1));
        }
        assert_eq!(l.oldest(), SequenceNumber::of(0));
    }

    // oldest()/newest() must compare sequence numbers, not the order in which snapshots were
    // created. This acquires a snapshot with a smaller sequence number *after* one with a larger
    // sequence number, so a handle-ordered implementation would report the wrong value.
    #[test]
    fn test_oldest_uses_sequence_not_handle_order() {
        let mut l = SnapshotList::new();

        let _high = l.new_snapshot(SequenceNumber::of(100));
        let low = l.new_snapshot(SequenceNumber::of(5));

        assert_eq!(l.oldest(), SequenceNumber::of(5));
        assert_eq!(l.newest(), SequenceNumber::of(100));

        // Dropping the lower snapshot must move oldest up to the remaining one.
        drop(low);
        assert_eq!(l.oldest(), SequenceNumber::of(100));
        assert_eq!(l.newest(), SequenceNumber::of(100));
    }

    // empty() must report true again once the last snapshot is dropped, so compaction can resume
    // dropping shadowed entries.
    #[test]
    fn test_empty_resets_after_all_dropped() {
        let mut l = SnapshotList::new();
        assert!(l.empty());

        let a = l.new_snapshot(SequenceNumber::of(7));
        assert!(!l.empty());
        drop(a);

        assert!(l.empty());
        assert_eq!(l.oldest(), SequenceNumber::of(0));
        assert_eq!(l.newest(), SequenceNumber::of(0));
    }

    // Multiple live snapshots may share a sequence number; the entry must survive until the last
    // reference is dropped (refcount behavior).
    #[test]
    fn test_shared_sequence_refcount() {
        let mut l = SnapshotList::new();

        let a = l.new_snapshot(SequenceNumber::of(42));
        let b = l.new_snapshot(SequenceNumber::of(42));
        assert_eq!(l.oldest(), SequenceNumber::of(42));

        drop(a);
        // Still referenced by `b`.
        assert!(!l.empty());
        assert_eq!(l.oldest(), SequenceNumber::of(42));

        drop(b);
        assert!(l.empty());
    }

    #[test]
    fn test_check_owned() {
        let mut l = SnapshotList::new();
        let mut other = SnapshotList::new();
        let a = l.new_snapshot(SequenceNumber::of(1));
        let b = other.new_snapshot(SequenceNumber::of(1));
        assert!(l.check_owned(&a).is_ok());
        assert!(l.check_owned(&a.clone()).is_ok());
        assert_eq!(
            l.check_owned(&b).unwrap_err().code,
            StatusCode::InvalidArgument
        );
        assert!(other.check_owned(&b).is_ok());
    }
}
