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
mod tests;
