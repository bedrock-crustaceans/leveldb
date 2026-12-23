use crate::engine::protocol::OpId;

use rustc_hash::FxHashMap;
use std::collections::BTreeMap;

/// A queue in arrival order whose entries can also be found and removed by op id.
#[derive(Debug)]
pub(super) struct OpQueue<T> {
    entries: BTreeMap<u64, (OpId, T)>,
    places: FxHashMap<OpId, u64>,
    next_place: u64,
}

impl<T> Default for OpQueue<T> {
    fn default() -> OpQueue<T> {
        OpQueue {
            entries: BTreeMap::new(),
            places: FxHashMap::default(),
            next_place: 0,
        }
    }
}

impl<T> OpQueue<T> {
    pub(super) fn push(&mut self, op: OpId, entry: T) {
        self.places.insert(op, self.next_place);
        self.entries.insert(self.next_place, (op, entry));
        self.next_place += 1;
    }

    pub(super) fn front(&self) -> Option<&T> {
        self.entries.first_key_value().map(|(_, (_, entry))| entry)
    }

    pub(super) fn pop(&mut self) -> Option<(OpId, T)> {
        let (place, (op, entry)) = self.entries.pop_first()?;
        if self.places.get(&op) == Some(&place) {
            self.places.remove(&op);
        }
        Some((op, entry))
    }

    pub(super) fn get(&self, op: OpId) -> Option<&T> {
        let (_, entry) = self.entries.get(self.places.get(&op)?)?;
        Some(entry)
    }

    pub(super) fn remove(&mut self, op: OpId) -> Option<T> {
        let (_, entry) = self.entries.remove(&self.places.remove(&op)?)?;
        Some(entry)
    }

    pub(super) fn contains(&self, op: OpId) -> bool {
        self.places.contains_key(&op)
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn take(&mut self) -> impl Iterator<Item = (OpId, T)> + use<T> {
        std::mem::take(self).entries.into_values()
    }
}

#[cfg(test)]
mod tests;
