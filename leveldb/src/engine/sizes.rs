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
    id: ReadId,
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
                offset += f.size as u64;
            } else if cmp.compare_keys(f.smallest.as_key(), key) == Ordering::Greater {
                if level > Level::ZERO {
                    break;
                }
            } else if let Some(table) = tables.get(&f.num) {
                offset += table.approx_offset_of(key.as_bytes()) as u64;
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
mod tests {
    use crate::engine::core::{Request, Response};
    use crate::engine::machine::Engine;
    use crate::engine::test_host::{MemHost, call, open, opts};
    use crate::engine::write_batch::WriteBatch;

    fn key(i: usize) -> Vec<u8> {
        format!("key{i:05}").into_bytes()
    }

    fn fill(host: &mut MemHost, engine: &mut Engine, keys: std::ops::Range<usize>) {
        let mut batch = WriteBatch::new();
        for i in keys {
            batch.put(&key(i), &[b'v'; 200]);
        }
        call(host, engine, 1, Request::Write { batch, sync: false }).unwrap();
        call(host, engine, 2, Request::Flush).unwrap();
    }

    fn sizes(host: &mut MemHost, engine: &mut Engine, ranges: &[(Vec<u8>, Vec<u8>)]) -> Vec<u64> {
        let request = Request::ApproximateSizes(ranges.to_vec());
        match call(host, engine, 3, request).unwrap() {
            Response::Sizes(sizes) => sizes,
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn test_an_empty_database_and_no_ranges_have_no_sizes() {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        assert_eq!(sizes(&mut host, &mut engine, &[]), Vec::<u64>::new());
        assert_eq!(sizes(&mut host, &mut engine, &[(key(0), key(9))]), [0]);
    }

    #[test]
    fn test_memtable_contents_are_not_counted() {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        let mut batch = WriteBatch::new();
        batch.put(&key(1), &[b'v'; 500]);
        let write = Request::Write { batch, sync: false };
        call(&mut host, &mut engine, 1, write).unwrap();
        assert_eq!(sizes(&mut host, &mut engine, &[(key(0), key(9))]), [0]);
    }

    #[test]
    fn test_a_range_covering_a_table_counts_about_its_size_and_a_subrange_less() {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        fill(&mut host, &mut engine, 0..400);
        let ranges = [
            (key(0), key(1000)),
            (key(0), key(200)),
            (key(5000), key(6000)),
        ];
        let found = sizes(&mut host, &mut engine, &ranges);
        let (whole, half, outside) = (found[0], found[1], found[2]);
        assert!(whole >= 400 * 200, "{whole}");
        assert!(half > 0 && half < whole, "{half} {whole}");
        assert_eq!(outside, 0);
    }

    #[test]
    fn test_sizes_follow_the_order_of_the_ranges_and_a_reversed_range_is_empty() {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        fill(&mut host, &mut engine, 0..400);
        let ranges = [(key(300), key(100)), (key(0), key(1000)), (key(0), key(0))];
        let found = sizes(&mut host, &mut engine, &ranges);
        assert_eq!(found[0], 0);
        assert!(found[1] > 0);
        assert_eq!(found[2], 0);
    }

    #[test]
    fn test_sizes_are_computed_from_tables_that_must_first_be_read_from_storage() {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        fill(&mut host, &mut engine, 0..400);
        let warm = sizes(&mut host, &mut engine, &[(key(0), key(200))]);
        drop(engine);
        host.locked = false;
        let mut engine = open(&mut host, opts());
        let cold = sizes(&mut host, &mut engine, &[(key(0), key(200))]);
        assert_eq!(warm, cold);
        assert!(cold[0] > 0);
    }

    #[test]
    fn test_sizes_add_up_across_tables() {
        let mut host = MemHost::new();
        let mut engine = open(&mut host, opts());
        fill(&mut host, &mut engine, 0..200);
        let first = sizes(&mut host, &mut engine, &[(key(0), key(10_000))])[0];
        fill(&mut host, &mut engine, 200..400);
        let both = sizes(&mut host, &mut engine, &[(key(0), key(10_000))])[0];
        assert!(both > first, "{both} {first}");
    }

    #[test]
    fn test_too_many_ranges_are_refused() {
        let mut host = crate::engine::test_host::MemHost::new();
        let mut engine =
            crate::engine::test_host::open(&mut host, crate::engine::test_host::opts());
        let ranges = vec![(b"a".to_vec(), b"b".to_vec()); super::MAX_RANGES + 1];
        let request = crate::engine::core::Request::ApproximateSizes(ranges);
        let refused = crate::engine::test_host::call(&mut host, &mut engine, 1, request);
        assert_eq!(
            refused.unwrap_err().kind(),
            crate::util::error::ErrorKind::InvalidArgument
        );
    }
}
