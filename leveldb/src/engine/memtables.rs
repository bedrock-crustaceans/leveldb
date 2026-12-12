use crate::engine::memtable::MemTable;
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
                format!("memtable {id} is no longer available"),
            )
        })
    }
}

#[cfg(test)]
mod tests;
