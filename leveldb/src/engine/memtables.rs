use crate::engine::memtable::MemTable;
use crate::util::cmp::Comparator;
use crate::util::error::{Error, ErrorKind, Result};
use rustc_hash::FxHashMap;
use std::sync::Arc;

pub(super) struct Memtables {
    pub(super) active: MemTable,
    active_id: u64,
    immutable: Option<(u64, Arc<MemTable>)>,
    next_id: u64,
    pins: FxHashMap<u64, usize>,
    retired: FxHashMap<u64, Arc<MemTable>>,
}

impl Memtables {
    pub(super) fn new(active: MemTable) -> Memtables {
        Memtables {
            active,
            active_id: 0,
            immutable: None,
            next_id: 1,
            pins: FxHashMap::default(),
            retired: FxHashMap::default(),
        }
    }

    pub(super) fn detached() -> Memtables {
        Memtables::new(MemTable::new(Comparator::Bytewise))
    }

    pub(super) fn active_id(&self) -> u64 {
        self.active_id
    }

    pub(super) fn immutable(&self) -> Option<&Arc<MemTable>> {
        self.immutable.as_ref().map(|(_, table)| table)
    }

    pub(super) fn immutable_id(&self) -> Option<u64> {
        self.immutable.as_ref().map(|(id, _)| *id)
    }

    pub(super) fn freeze(&mut self, fresh: MemTable) -> Arc<MemTable> {
        let frozen = Arc::new(std::mem::replace(&mut self.active, fresh));
        self.immutable = Some((self.active_id, frozen.clone()));
        self.active_id = self.next_id;
        self.next_id += 1;
        frozen
    }

    pub(super) fn retire(&mut self) {
        if let Some((id, flushed)) = self.immutable.take()
            && self.pins.contains_key(&id)
        {
            self.retired.insert(id, flushed);
        }
    }

    pub(super) fn pin(&mut self, id: u64) {
        *self.pins.entry(id).or_default() += 1;
    }

    pub(super) fn unpin(&mut self, id: u64) {
        let Some(count) = self.pins.get_mut(&id) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            self.pins.remove(&id);
            self.retired.remove(&id);
        }
    }

    pub(super) fn pin_count(&self) -> usize {
        self.pins.values().sum()
    }

    #[cfg(test)]
    pub(super) fn retained(&self) -> (usize, usize) {
        (self.pins.values().sum(), self.retired.len())
    }

    pub(super) fn table(&self, id: u64) -> Result<&MemTable> {
        let table = if id == self.active_id {
            Some(&self.active)
        } else {
            match &self.immutable {
                Some((imm_id, table)) if *imm_id == id => Some(&**table),
                _ => self.retired.get(&id).map(|table| &**table),
            }
        };
        table.ok_or_else(|| {
            Error::new(
                ErrorKind::Corruption,
                &format!("memtable {id} is no longer available"),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;

    fn fresh() -> MemTable {
        MemTable::new(options::for_test().cmp)
    }

    #[test]
    fn test_unknown_memtable_id_is_a_corruption_error() {
        let tables = Memtables::new(fresh());
        let e = tables.table(7).err().unwrap();
        assert_eq!(e.kind(), ErrorKind::Corruption);
        assert!(tables.table(0).unwrap().first().is_none());
    }

    #[test]
    fn test_pinned_memtable_stays_readable_after_retire_until_unpinned() {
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
    fn test_a_memtable_stays_pinned_until_every_pin_is_released() {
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
    fn test_unpinning_an_id_that_was_never_pinned_changes_nothing() {
        let mut tables = Memtables::new(fresh());
        tables.pin(0);
        tables.unpin(5);
        assert_eq!(tables.retained(), (1, 0));
    }

    #[test]
    fn test_a_pin_on_the_immutable_memtable_does_not_retain_it_twice() {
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
    fn test_unpinned_memtable_is_dropped_on_retire() {
        let mut tables = Memtables::new(fresh());
        tables.freeze(fresh());
        tables.retire();
        assert!(tables.table(0).is_err());
    }
}
