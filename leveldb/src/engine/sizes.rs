use crate::engine::core::{Core, OpId, Response};
use crate::engine::needs::{Awaited, ReadId, Waiter};
use crate::engine::outbox::Outbox;
use crate::options::ReadOptions;
use crate::table::table_reader::Table;
use crate::util::cmp::InternalKeyComparator;
use crate::util::error::mismatch;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::key_types::{InternalKey, LookupKey};
use crate::util::poll_cursor::{Need, Supplied};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::FileMetaHandle;
use crate::versions::level::Level;
use crate::versions::version::Version;

use rustc_hash::{FxHashMap, FxHashSet};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

pub(super) const MAX_RANGES: usize = 1024;

pub(super) struct SizesOp {
    pub(super) id: ReadId,
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
    version: Arc<Version>,
    missing: FxHashSet<FileNum>,
    tables: FxHashMap<FileNum, Arc<Table>>,
}

fn straddling(
    cmp: &InternalKeyComparator,
    version: &Version,
    key: InternalKey<'_>,
) -> Vec<FileMetaHandle> {
    let mut found = Vec::new();
    for (level, files) in version.files.iter_levels() {
        for f in files {
            if cmp.compare_keys(f.largest.as_key(), key) <= Ordering::Equal {
                continue;
            }
            if cmp.compare_keys(f.smallest.as_key(), key) == Ordering::Greater {
                if level > Level::ZERO {
                    break;
                }
                continue;
            }
            found.push(f.clone());
        }
    }
    found
}

fn offset_of(
    cmp: &InternalKeyComparator,
    version: &Version,
    key: InternalKey<'_>,
    tables: &FxHashMap<FileNum, Arc<Table>>,
) -> u64 {
    let mut offset = 0_u64;
    for (level, files) in version.files.iter_levels() {
        for f in files {
            if cmp.compare_keys(f.largest.as_key(), key) <= Ordering::Equal {
                offset = offset.saturating_add(f.size as u64);
            } else if cmp.compare_keys(f.smallest.as_key(), key) == Ordering::Greater {
                if level > Level::ZERO {
                    break;
                }
            } else if let Some(table) = tables.get(&f.num) {
                offset = offset.saturating_add(table.approx_offset_of(key.as_bytes()) as u64);
            }
        }
    }
    offset
}

impl SizesOp {
    fn compute(&self, cmp: &InternalKeyComparator) -> Vec<u64> {
        self.ranges
            .iter()
            .map(|(start, limit)| {
                let start = LookupKey::new(start, SequenceNumber::MAX);
                let limit = LookupKey::new(limit, SequenceNumber::MAX);
                let start = offset_of(cmp, &self.version, start.internal_key(), &self.tables);
                let limit = offset_of(cmp, &self.version, limit.internal_key(), &self.tables);
                limit.saturating_sub(start)
            })
            .collect()
    }
}

impl Core {
    pub(super) fn begin_sizes(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        ranges: Vec<(Vec<u8>, Vec<u8>)>,
    ) {
        if ranges.len() > MAX_RANGES {
            let e = Error::new(ErrorKind::InvalidArgument, "too many ranges in one request");
            ox.respond(op, Err(e));
            return;
        }
        let cmp = InternalKeyComparator(self.opt.cmp.clone());
        let version = self.versions.current().clone();
        let mut needed: BTreeMap<FileNum, FileMetaHandle> = BTreeMap::new();
        for (start, limit) in &ranges {
            for bound in [start, limit] {
                let key = LookupKey::new(bound, SequenceNumber::MAX);
                for f in straddling(&cmp, &version, key.internal_key()) {
                    needed.insert(f.num, f);
                }
            }
        }
        let id = self.reads.next_read_id();
        let mut sizes = SizesOp {
            id,
            ranges,
            version,
            missing: FxHashSet::default(),
            tables: FxHashMap::default(),
        };
        for (file, f) in needed {
            let need = Need::Table { file, size: f.size };
            let waiter = Waiter::Sizes(op, id);
            match self.await_need(ox, waiter, &need, ReadOptions::default()) {
                Ok(Awaited::Ready(Supplied::Table(table))) => {
                    sizes.tables.insert(file, table);
                }
                Ok(Awaited::Ready(Supplied::Block(_))) => {
                    ox.respond(op, Err(mismatch()));
                    return;
                }
                Ok(Awaited::Parked) => {
                    sizes.missing.insert(file);
                }
                Err(e) => {
                    ox.respond(op, Err(e));
                    return;
                }
            }
        }
        if sizes.missing.is_empty() {
            let result = sizes.compute(&cmp);
            ox.respond(op, Ok(Response::Sizes(result)));
        } else {
            self.reads.sizes.insert(op, sizes);
        }
    }

    pub(super) fn fail_sizes(&mut self, ox: &mut Outbox, op: OpId, id: ReadId, e: &Error) {
        if self
            .reads
            .sizes
            .get(&op)
            .is_some_and(|sizes| sizes.id == id)
        {
            self.reads.sizes.remove(&op);
            ox.respond(op, Err(e.clone()));
        }
    }

    pub(super) fn resume_sizes(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        id: ReadId,
        supplied: Result<Supplied>,
    ) {
        let table = match supplied {
            Ok(Supplied::Table(table)) => table,
            Ok(Supplied::Block(_)) => {
                self.fail_sizes(ox, op, id, &mismatch());
                return;
            }
            Err(e) => {
                self.fail_sizes(ox, op, id, &e);
                return;
            }
        };
        let Some(sizes) = self.reads.sizes.get_mut(&op).filter(|sizes| sizes.id == id) else {
            return;
        };
        let file = table.file_num();
        sizes.missing.remove(&file);
        sizes.tables.insert(file, table);
        if sizes.missing.is_empty()
            && let Some(sizes) = self.reads.sizes.remove(&op)
        {
            let cmp = InternalKeyComparator(self.opt.cmp.clone());
            let result = sizes.compute(&cmp);
            ox.respond(op, Ok(Response::Sizes(result)));
        }
    }
}

#[cfg(test)]
mod tests;
