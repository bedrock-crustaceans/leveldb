use crate::engine::io::{ChunkSink, Chunks, FileId, FileScript, IO_CHUNK, Syncs};
use crate::engine::memtable::MemTable;
use crate::engine::write_batch::WriteBatch;
use crate::log::{LogDecoder, Next};
use crate::options::Options;
use crate::table::table_builder::TableBuilder;
use crate::table::table_options::TableOptions;
use crate::table::table_reader::{Table, TableCursor};
use crate::util::cmp::KeyOrder;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::key_types::{InternalKey, InternalKeyBuf};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::files::NewFile;

use std::cmp::Ordering;
use std::sync::Arc;

use super::STEP_ENTRIES;

/// A fully read table: its manifest entry and highest sequence number.
pub(super) struct Recovered {
    pub(super) meta: NewFile,
    pub(super) max_sequence: SequenceNumber,
}

pub(super) fn synced_script(file: FileId, bytes: impl Into<Chunks>) -> FileScript {
    FileScript::new(file, bytes)
        .creating()
        .syncing(Syncs::AtEnd)
        .closing()
}

pub(super) struct LogJob {
    pub(super) number: FileNum,
    pub(super) decoder: LogDecoder,
    pub(super) mem: MemTable,
    pub(super) batch: WriteBatch,
    pub(super) builder: Option<TableBuilder<ChunkSink>>,
    pub(super) last: Option<Vec<u8>>,
}

impl LogJob {
    pub(super) fn new(opt: &Options, number: FileNum, data: &[u8]) -> LogJob {
        let mut decoder = LogDecoder::new(true);
        decoder.feed(data);
        decoder.finish();
        LogJob {
            number,
            decoder,
            mem: MemTable::new(opt.cmp.clone()),
            batch: WriteBatch::new(),
            builder: None,
            last: None,
        }
    }

    pub(super) fn step(&mut self, tables: &Arc<TableOptions>) -> Option<Result<Option<Chunks>>> {
        if self.builder.is_some() {
            return self.build();
        }
        for _ in 0..STEP_ENTRIES {
            let Next::Record(record) = self.decoder.next_record() else {
                for dropped in self.decoder.take_dropped() {
                    tracing::warn!(
                        "Log #{}: dropping {} bytes; {}",
                        self.number,
                        dropped.bytes,
                        dropped.reason
                    );
                }
                self.builder = Some(TableBuilder::new(tables.clone(), ChunkSink::new(IO_CHUNK)));
                return None;
            };
            if let Err(e) = self.batch.set_contents(record) {
                tracing::warn!("Log #{}: skipping record: {}", self.number, e);
                continue;
            }
            let inserted = self
                .batch
                .sequence()
                .and_then(|seq| self.batch.insert_into_memtable(seq, &mut self.mem));
            if let Err(e) = inserted {
                tracing::warn!("Log #{}: ignoring insert error: {}", self.number, e);
            }
            self.batch.clear();
        }
        None
    }

    pub(super) fn build(&mut self) -> Option<Result<Option<Chunks>>> {
        let builder = self.builder.as_mut()?;
        let mut added = 0usize;
        let mut last = None;
        for (key, value) in self
            .mem
            .entries_after(self.last.as_deref())
            .take(STEP_ENTRIES)
        {
            if let Err(e) = builder.add(key, value) {
                return Some(Err(e));
            }
            added = added.saturating_add(1);
            last = Some(key);
        }
        if added == STEP_ENTRIES {
            self.last = last.map(<[u8]>::to_vec);
            return None;
        }
        let builder = self.builder.take()?;
        if builder.entries() == 0 {
            return Some(Ok(None));
        }
        Some(
            builder
                .finish_with_dst()
                .map(|(_, sink)| Some(sink.into_chunks())),
        )
    }
}

pub(super) struct ScanJob {
    pub(super) number: FileNum,
    pub(super) size: usize,
    pub(super) table: Arc<Table>,
    pub(super) iter: TableCursor,
    pub(super) entries: usize,
    pub(super) smallest: Option<InternalKeyBuf>,
    pub(super) largest: Option<InternalKeyBuf>,
    pub(super) max_sequence: SequenceNumber,
}

pub(super) enum TableScan {
    Whole(Recovered),
    Damaged(Arc<Table>),
}

impl ScanJob {
    pub(super) fn new(number: FileNum, size: usize, table: Arc<Table>) -> ScanJob {
        let iter = table.salvage_iter();
        ScanJob {
            number,
            size,
            table,
            iter,
            entries: 0,
            smallest: None,
            largest: None,
            max_sequence: SequenceNumber::ZERO,
        }
    }

    pub(super) fn step(&mut self) -> bool {
        for _ in 0..STEP_ENTRIES {
            if !self.iter.step_forward() {
                return true;
            }
            let Some((key, _)) = self.iter.entry_to_vecs() else {
                continue;
            };
            let key = InternalKeyBuf::from_vec(key);
            let seq = match key.as_key().parse() {
                Ok(parsed) => parsed.seq,
                Err(e) => {
                    tracing::warn!("Table #{}: unparsable key {:?}: {}", self.number, key, e);
                    continue;
                }
            };
            self.entries = self.entries.saturating_add(1);
            if self.smallest.is_none() {
                self.smallest = Some(key.clone());
            }
            self.largest = Some(key);
            self.max_sequence = self.max_sequence.max(seq);
        }
        false
    }

    pub(super) fn finish(self) -> Result<TableScan> {
        let (Some(smallest), Some(largest)) = (self.smallest, self.largest) else {
            return Err(self
                .iter
                .failure()
                .err()
                .unwrap_or_else(|| Error::new(ErrorKind::Corruption, "table is empty")));
        };
        let recovered = Recovered {
            meta: NewFile {
                num: self.number,
                size: self.size,
                smallest,
                largest,
            },
            max_sequence: self.max_sequence,
        };
        if let Err(e) = self.iter.failure() {
            tracing::warn!(
                "Table #{}: {} entries readable, rebuilding: {}",
                self.number,
                self.entries,
                e
            );
            return Ok(TableScan::Damaged(self.table));
        }
        Ok(TableScan::Whole(recovered))
    }
}

pub(super) struct RebuildJob {
    pub(super) number: FileNum,
    pub(super) builder: Option<TableBuilder<ChunkSink>>,
    pub(super) iter: TableCursor,
    pub(super) cmp: KeyOrder,
    pub(super) smallest: Option<InternalKeyBuf>,
    pub(super) largest: Option<InternalKeyBuf>,
    pub(super) max_sequence: SequenceNumber,
}

pub(super) struct Rebuilt {
    pub(super) recovered: Recovered,
    pub(super) bytes: Chunks,
    pub(super) entries: usize,
}

pub(super) fn unusable(e: &Error) -> Error {
    tracing::warn!("Rebuilding failed: {}", e);
    Error::new(ErrorKind::Corruption, "the table could not be rebuilt")
}

impl RebuildJob {
    pub(super) fn new(number: FileNum, table: &Arc<Table>, opt: &Arc<TableOptions>) -> RebuildJob {
        RebuildJob {
            number,
            builder: Some(TableBuilder::new(opt.clone(), ChunkSink::new(IO_CHUNK))),
            iter: table.salvage_iter(),
            cmp: opt.cmp.clone(),
            smallest: None,
            largest: None,
            max_sequence: SequenceNumber::ZERO,
        }
    }

    pub(super) fn step(&mut self) -> Option<Result<Rebuilt>> {
        for _ in 0..STEP_ENTRIES {
            let Some((k, v)) = self.iter.next_entry() else {
                return Some(self.finish().map_err(|e| unusable(&e)));
            };
            if let Err(e) = self.add(&k, &v) {
                return Some(Err(unusable(&e)));
            }
        }
        None
    }

    pub(super) fn add(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
        let Some(builder) = self.builder.as_mut() else {
            return err(ErrorKind::Corruption, "the table was already rebuilt");
        };
        let key = InternalKey::from_bytes(k);
        let seq = match key.parse() {
            Ok(parsed) => parsed.seq,
            Err(e) => {
                tracing::warn!("Table #{}: skipping unparsable key: {}", self.number, e);
                return Ok(());
            }
        };
        if let Some(last) = &self.largest
            && self.cmp.compare(last.as_key().as_bytes(), k) != Ordering::Less
        {
            tracing::warn!("Table #{}: skipping an out-of-order key", self.number);
            return Ok(());
        }
        builder.add(k, v)?;
        if self.smallest.is_none() {
            self.smallest = Some(key.to_owned());
        }
        match &mut self.largest {
            Some(largest) => largest.assign(key),
            None => self.largest = Some(key.to_owned()),
        }
        self.max_sequence = self.max_sequence.max(seq);
        Ok(())
    }

    pub(super) fn finish(&mut self) -> Result<Rebuilt> {
        let Some(builder) = self.builder.take() else {
            return err(ErrorKind::Corruption, "the table was already rebuilt");
        };
        let entries = builder.entries();
        let (Some(smallest), Some(largest)) = (self.smallest.take(), self.largest.take()) else {
            return err(ErrorKind::Corruption, "no entries could be salvaged");
        };
        let (size, sink) = builder.finish_with_dst()?;
        Ok(Rebuilt {
            recovered: Recovered {
                meta: NewFile {
                    num: self.number,
                    size,
                    smallest,
                    largest,
                },
                max_sequence: self.max_sequence,
            },
            bytes: sink.into_chunks(),
            entries,
        })
    }
}

#[cfg(test)]
mod tests;
