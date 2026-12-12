use crate::engine::io::{ChunkSink, IO_CHUNK};
use crate::engine::memtable::MemTable;
use crate::table::table_builder::{BlockRun, Run, TableBuilder};
use crate::table::table_options::TableOptions;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::InternalKeyBuf;

use std::cmp::Ordering;
use std::sync::Arc;

use super::{Pace, TableFile};

pub(super) struct FlushJob {
    pub(super) table_opt: Arc<TableOptions>,
    pub(super) mem: Arc<MemTable>,
    pub(super) builder: Option<TableBuilder<ChunkSink>>,
    pub(super) first: Option<Vec<u8>>,
    pub(super) last: Vec<u8>,
}

impl FlushJob {
    pub(super) fn step(&mut self, pace: &mut Pace) -> Option<Result<Option<TableFile>>> {
        let builder = self.builder.get_or_insert_with(|| {
            TableBuilder::new(
                self.table_opt.clone(),
                ChunkSink::new(self.mem.payload_bytes()),
            )
        });
        let after = (!self.last.is_empty()).then(|| self.last.clone());
        for (key, value) in self.mem.entries_after(after.as_deref()) {
            if self.first.is_none() {
                self.first = Some(key.to_vec());
            }
            self.last.clear();
            self.last.extend_from_slice(key);
            if let Err(e) = builder.add(key, value) {
                return Some(Err(e));
            }
            if pace.spent(key.len() + value.len()) {
                return None;
            }
        }
        let Some(builder) = self.builder.take() else {
            return Some(err(ErrorKind::Internal, "a table builder is not running"));
        };
        let Some(first) = self.first.take() else {
            return Some(Ok(None));
        };
        Some(builder.finish_with_dst().map(|(_, sink)| {
            Some(TableFile {
                smallest: InternalKeyBuf::from_vec(first),
                largest: InternalKeyBuf::from_vec(std::mem::take(&mut self.last)),
                bytes: sink.into_chunks(),
            })
        }))
    }
}

pub(super) struct FlushPartJob {
    pub(super) table_opt: Arc<TableOptions>,
    pub(super) mem: Arc<MemTable>,
    pub(super) run: Option<BlockRun>,
    pub(super) last: Option<Vec<u8>>,
    pub(super) until: Option<Vec<u8>>,
    pub(super) hint: usize,
}

impl FlushPartJob {
    pub(super) fn step(&mut self, pace: &mut Pace) -> Option<Result<Run>> {
        let run = self
            .run
            .get_or_insert_with(|| BlockRun::new(self.table_opt.clone(), self.hint));
        let mut stopped = false;
        let mut last = None;
        for (key, value) in self.mem.entries_after(self.last.as_deref()) {
            if self
                .until
                .as_deref()
                .is_some_and(|until| self.table_opt.cmp.compare(key, until) == Ordering::Greater)
            {
                break;
            }
            last = Some(key);
            if let Err(e) = run.add(key, value) {
                return Some(Err(e));
            }
            if pace.spent(key.len() + value.len()) {
                stopped = true;
                break;
            }
        }
        if let Some(key) = last {
            let held = self.last.get_or_insert_with(Vec::new);
            held.clear();
            held.extend_from_slice(key);
        }
        if stopped {
            return None;
        }
        let run = self.run.take()?;
        Some(run.finish())
    }
}

pub(super) struct AssembleJob {
    pub(super) table_opt: Arc<TableOptions>,
    pub(super) size: usize,
    pub(super) runs: std::vec::IntoIter<Run>,
    pub(super) table: Option<Assembled>,
}

pub(super) struct Assembled {
    pub(super) builder: TableBuilder<ChunkSink>,
    pub(super) smallest: Vec<u8>,
    pub(super) largest: Vec<u8>,
}

impl AssembleJob {
    pub(super) fn new(table_opt: Arc<TableOptions>, runs: Vec<Run>) -> AssembleJob {
        AssembleJob {
            table_opt,
            size: runs.iter().map(Run::size).sum(),
            runs: runs.into_iter(),
            table: None,
        }
    }

    pub(super) fn step(&mut self) -> Option<Result<Option<TableFile>>> {
        let Some(run) = self.runs.find(|run| run.entries() > 0) else {
            return Some(self.finish());
        };
        let table = self.table.get_or_insert_with(|| Assembled {
            builder: TableBuilder::new(
                self.table_opt.clone(),
                ChunkSink::new(self.size + IO_CHUNK),
            ),
            smallest: run.first_key().to_vec(),
            largest: Vec::new(),
        });
        table.largest.clear();
        table.largest.extend_from_slice(run.last_key());
        table.builder.append_run(run).err().map(Err)
    }

    pub(super) fn finish(&mut self) -> Result<Option<TableFile>> {
        let Some(table) = self.table.take() else {
            return Ok(None);
        };
        let (_, sink) = table.builder.finish_with_dst()?;
        Ok(Some(TableFile {
            smallest: InternalKeyBuf::from_vec(table.smallest),
            largest: InternalKeyBuf::from_vec(table.largest),
            bytes: sink.into_chunks(),
        }))
    }
}
