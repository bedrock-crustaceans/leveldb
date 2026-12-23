use crate::engine::drop_filter::DropFilter;
use crate::engine::io::{ChunkSink, IO_CHUNK};
use crate::engine::merging_iter::MergingIter;
use crate::options::Options;
use crate::table::table_builder::{StoredBlock, TableBuilder};
use crate::table::table_options::TableOptions;
use crate::util::cmp::KeyOrder;
use crate::util::entry_cursor::EntryCursor;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::{InternalKey, InternalKeyBuf, LookupKey};
use crate::util::poll_cursor::PollCursor;
use crate::util::types::SequenceNumber;
use crate::versions::compaction::{Compaction, OutputSplitter};
use crate::versions::level::Level;
use crate::versions::level_cursor::LevelCursor;

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use super::{Merged, Pace, Product, Source, Stepped, TableFile};

const TABLES_BETWEEN_WAITS: usize = 2;

pub(super) fn input_iterator(opt: &Options, compaction: &Compaction) -> MergingIter {
    let mut children: Vec<Box<dyn PollCursor + Send + Sync>> = Vec::new();
    let inputs = [
        (compaction.level(), &compaction.inputs().level),
        (compaction.output_level(), &compaction.inputs().next),
    ];
    for (level, files) in inputs {
        if files.is_empty() {
            continue;
        }
        let make = |files| {
            let iter = LevelCursor::over_files(files, opt.cmp.clone());
            if opt.compactions_verify() {
                iter.verifying_checksums()
            } else {
                iter
            }
        };
        if level == Level::ZERO {
            for file in files {
                children.push(Box::new(make(vec![file.clone()])));
            }
        } else {
            children.push(Box::new(make(files.clone())));
        }
    }
    let internal = KeyOrder::internal(opt.cmp.clone());
    MergingIter::new(internal, children)
}

pub(super) struct OpenOut {
    pub(super) smallest: InternalKeyBuf,
    pub(super) largest: InternalKeyBuf,
    pub(super) builder: TableBuilder<ChunkSink>,
}

pub(super) struct Outputs {
    pub(super) table_opt: Arc<TableOptions>,
    pub(super) max_file_size: usize,
    pub(super) open: Option<OpenOut>,
    pub(super) done: VecDeque<TableFile>,
}

impl Outputs {
    pub(super) fn finish(&mut self) -> Result<()> {
        if let Some(OpenOut {
            smallest,
            largest,
            builder,
        }) = self.open.take()
        {
            let (_, sink) = builder.finish_with_dst()?;
            self.done.push_back(TableFile {
                smallest,
                largest,
                bytes: sink.into_chunks(),
            });
        }
        Ok(())
    }

    pub(super) fn cut_before(&mut self, key: InternalKey<'_>) -> Result<()> {
        match &mut self.open {
            Some(out) => out.builder.cut_before(key.as_bytes()),
            None => Ok(()),
        }
    }

    pub(super) fn cut_reusing(&mut self, block: &StoredBlock) -> Result<()> {
        match &mut self.open {
            Some(out) => out.builder.cut_reusing(block),
            None => Ok(()),
        }
    }

    pub(super) fn add(&mut self, key: InternalKey<'_>, value: &[u8]) -> Result<()> {
        let table_opt = &self.table_opt;
        let out = self.open.get_or_insert_with(|| OpenOut {
            smallest: key.to_owned(),
            largest: key.to_owned(),
            builder: TableBuilder::new(table_opt.clone(), ChunkSink::new(IO_CHUNK)),
        });
        out.largest.assign(key);
        out.builder.add(key.as_bytes(), value)?;
        if out.builder.size_estimate() > self.max_file_size {
            self.finish()?;
        }
        Ok(())
    }
}

pub(super) enum Merge {
    Paused,
    Waiting,
    Finished,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Resume {
    Fresh,
    Merging,
    Merged,
}

pub(super) struct Passing {
    pub(super) block: StoredBlock,
    pub(super) left: usize,
}

/// The user keys from `start` up to but not including `end`. A missing bound is open.
#[derive(Clone, Debug, Default)]
pub(crate) struct UserKeyRange {
    pub(crate) start: Option<Vec<u8>>,
    pub(crate) end: Option<Vec<u8>>,
}

pub(super) struct CompactJob {
    pub(super) compaction: Arc<Compaction>,
    pub(super) range: UserKeyRange,
    pub(super) source: Source,
    pub(super) input: MergingIter,
    pub(super) filter: DropFilter,
    pub(super) passing: Option<Passing>,
    pub(super) resume: Resume,
    pub(super) produced: usize,
    pub(super) streamed: usize,
    pub(super) cursor: OutputSplitter,
    pub(super) out: Outputs,
}

impl CompactJob {
    pub(super) fn step(&mut self, pace: &mut Pace) -> Option<Stepped> {
        if self.streamed >= TABLES_BETWEEN_WAITS && self.resume != Resume::Merged {
            return Some(Stepped::Wait);
        }
        self.source.prefetch = pace.reads_ahead();
        if self.resume != Resume::Merged {
            match self.merge(pace) {
                Ok(Merge::Finished) => self.resume = Resume::Merged,
                Ok(Merge::Waiting) if self.out.done.is_empty() => return Some(Stepped::Wait),
                Ok(Merge::Paused | Merge::Waiting) => {}
                Err(e) => return Some(Stepped::Done(Err(e))),
            }
            if self.source.demand.is_none() && !self.source.outgoing.is_empty() {
                return Some(Stepped::Ahead(std::mem::take(&mut self.source.outgoing)));
            }
        }
        if let Some(table) = self.out.done.pop_front() {
            self.produced += 1;
            self.streamed += 1;
            return Some(Stepped::Output(table));
        }
        (self.resume == Resume::Merged).then(|| {
            Stepped::Done(Ok(Product::Compact(Box::new(Merged {
                tables: Vec::new(),
                produced: self.produced,
            }))))
        })
    }

    pub(super) fn merge(&mut self, pace: &mut Pace) -> Result<Merge> {
        if self.source.demand.is_some() {
            return Ok(Merge::Waiting);
        }
        let ready = if self.resume == Resume::Fresh {
            self.resume = Resume::Merging;
            self.input.rewind();
            let poll = match &self.range.start {
                Some(start) => {
                    let seek = LookupKey::new(start.as_slice(), SequenceNumber::MAX);
                    self.input.poll_seek_ge(seek.internal_key().as_bytes())
                }
                None => self.input.poll_step_forward(),
            };
            self.source.drive(&mut self.input, poll)
        } else {
            self.source.resume(&mut self.input)
        };
        if !ready {
            return Ok(Merge::Waiting);
        }
        loop {
            if !self.out.done.is_empty() {
                return Ok(Merge::Paused);
            }
            if !self.input.is_valid() {
                self.input.failure()?;
                self.out.finish()?;
                return Ok(Merge::Finished);
            }
            let Some((key, val)) = self.input.entry() else {
                return err(
                    ErrorKind::Internal,
                    "the merging iterator is not on an entry",
                );
            };
            let key = InternalKey::from_bytes(key);
            if let Some(end) = &self.range.end
                && self.source.opt.cmp.compare(key.user_key().as_bytes(), end) != Ordering::Less
            {
                self.out.finish()?;
                return Ok(Merge::Finished);
            }
            let compaction = &*self.compaction;
            if self.cursor.should_stop_before(compaction, key) {
                self.out.finish()?;
            }

            let cursor = &mut self.cursor;
            let drop = self.filter.should_drop(&self.source.opt.cmp, key, |ukey| {
                cursor.is_base_level_for(compaction, ukey)
            })?;
            if !drop
                && self.passing.is_none()
                && let Some(start) = self.input.clear_block_start()
            {
                let left = start.entries;
                if let Some(block) = self.source.stored_block(start) {
                    self.out.cut_before(key)?;
                    self.passing = Some(Passing { block, left });
                }
            }
            let bytes = key.as_bytes().len() + val.len();
            if !drop {
                self.out.add(key, val)?;
            }
            if let Some(passing) = &mut self.passing {
                passing.left = passing.left.saturating_sub(1);
                if passing.left == 0
                    && let Some(passing) = self.passing.take()
                {
                    self.out.cut_reusing(&passing.block)?;
                }
            }
            let poll = self.input.poll_step_forward();
            if !self.source.drive(&mut self.input, poll) {
                return Ok(Merge::Waiting);
            }
            if pace.spent(bytes) {
                return Ok(Merge::Paused);
            }
        }
    }
}
