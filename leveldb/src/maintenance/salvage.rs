use crate::engine::io::{ChunkSink, Chunks, FileId, FileScript, IO_CHUNK, Syncs};
use crate::engine::memtable::MemTable;
use crate::engine::write_batch::WriteBatch;
use crate::log::{LogDecoder, Next};
use crate::options::Options;
use crate::table::table_builder::TableBuilder;
use crate::table::table_options::TableOptions;
use crate::util::cmp::KeyOrder;
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::key_types::{InternalKey, InternalKeyBuf};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::edit::VersionEdit;
use crate::versions::files::NewFile;

use std::cmp::Ordering;
use std::sync::Arc;

use super::STEP_ENTRIES;
use super::block_walk::{BlockWalk, Codecs, Step};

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
    fill: Option<TableFill>,
}

/// Writes the entries of a memtable to a table, a bounded number at a time.
struct TableFill {
    builder: TableBuilder<ChunkSink>,
    last: Option<Vec<u8>>,
}

impl TableFill {
    fn new(opt: &Arc<TableOptions>) -> TableFill {
        TableFill {
            builder: TableBuilder::new(opt.clone(), ChunkSink::new(IO_CHUNK)),
            last: None,
        }
    }

    fn step(&mut self, mem: &MemTable) -> Result<bool> {
        let mut added = 0usize;
        let mut last = None;
        for (key, value) in mem.entries_after(self.last.as_deref()).take(STEP_ENTRIES) {
            self.builder.add(key, value)?;
            added = added.saturating_add(1);
            last = Some(key);
        }
        self.last = last.map(<[u8]>::to_vec);
        Ok(added < STEP_ENTRIES)
    }

    fn finish(self) -> Result<(usize, Chunks)> {
        let (size, sink) = self.builder.finish_with_dst()?;
        Ok((size, sink.into_chunks()))
    }
}

impl LogJob {
    pub(super) fn new(opt: &Options, number: FileNum, data: &[u8]) -> LogJob {
        let mut decoder = LogDecoder::salvaging();
        decoder.feed(data);
        decoder.finish();
        LogJob {
            number,
            decoder,
            mem: MemTable::new(opt.cmp.clone()),
            batch: WriteBatch::new(),
            fill: None,
        }
    }

    pub(super) fn step(&mut self, tables: &Arc<TableOptions>) -> Option<Result<Option<Chunks>>> {
        if let Some(mut fill) = self.fill.take() {
            return match fill.step(&self.mem) {
                Ok(true) => Some(fill.finish().map(|(_, bytes)| Some(bytes))),
                Ok(false) => {
                    self.fill = Some(fill);
                    None
                }
                Err(e) => Some(Err(e)),
            };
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
                if self.mem.len() == 0 {
                    return Some(Ok(None));
                }
                self.fill = Some(TableFill::new(tables));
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
}

/// Reads a whole table to learn its key range and whether it is damaged.
pub(super) struct ScanJob {
    pub(super) file: FileId,
    pub(super) number: FileNum,
    walk: BlockWalk,
    order: KeyOrder,
    disordered: bool,
    entries: usize,
    smallest: Option<InternalKeyBuf>,
    largest: Option<InternalKeyBuf>,
    max_sequence: SequenceNumber,
}

pub(super) enum TableScan {
    Whole(Recovered),
    Damaged,
    /// The keys are not in the order of the comparator.
    Disordered,
}

impl ScanJob {
    pub(super) fn new(file: FileId, number: FileNum, walk: BlockWalk, order: KeyOrder) -> ScanJob {
        ScanJob {
            file,
            number,
            walk,
            order,
            disordered: false,
            entries: 0,
            smallest: None,
            largest: None,
            max_sequence: SequenceNumber::ZERO,
        }
    }

    pub(super) fn step(&mut self) -> Result<bool> {
        for _ in 0..STEP_ENTRIES {
            match self.walk.step()? {
                Step::Entry => {}
                Step::Working => return Ok(false),
                Step::End => return Ok(true),
            }
            let Some((key, _)) = self.walk.entry() else {
                continue;
            };
            let key = InternalKey::from_bytes(key);
            let seq = match key.parse() {
                Ok(parsed) => parsed.seq,
                Err(e) => {
                    tracing::warn!("{:?}: unparsable key {:?}: {}", self.file, key, e);
                    continue;
                }
            };
            self.entries = self.entries.saturating_add(1);
            self.max_sequence = self.max_sequence.max(seq);
            if let Some(last) = &mut self.largest {
                self.disordered |= self.order.compare(last.as_key().as_bytes(), key.as_bytes())
                    == Ordering::Greater;
                last.assign(key);
            } else {
                self.smallest = Some(key.to_owned());
                self.largest = Some(key.to_owned());
            }
        }
        Ok(false)
    }

    pub(super) fn take_codecs(&mut self) -> Codecs {
        self.walk.take_codecs()
    }

    pub(super) fn finish(self) -> Result<TableScan> {
        let damage = self.walk.damage();
        let (Some(smallest), Some(largest)) = (self.smallest, self.largest) else {
            return Err(damage
                .cloned()
                .unwrap_or_else(|| Error::new(ErrorKind::Corruption, "table is empty")));
        };
        if self.disordered {
            return Ok(TableScan::Disordered);
        }
        if let Some(e) = damage {
            tracing::warn!(
                "{:?}: {} entries readable, rebuilding: {}",
                self.file,
                self.entries,
                e
            );
            return Ok(TableScan::Damaged);
        }
        Ok(TableScan::Whole(Recovered {
            meta: NewFile {
                num: self.number,
                size: self.walk.size(),
                smallest,
                largest,
            },
            max_sequence: self.max_sequence,
        }))
    }
}

/// Builds a new table from the readable entries of a damaged one. A memtable sorts them, because
/// damage can leave keys out of order.
pub(super) struct RebuildJob {
    pub(super) number: FileNum,
    walk: BlockWalk,
    opt: Arc<TableOptions>,
    mem: MemTable,
    max_sequence: SequenceNumber,
    fill: Option<TableFill>,
}

pub(super) struct Rebuilt {
    pub(super) recovered: Recovered,
    pub(super) bytes: Chunks,
    pub(super) entries: usize,
}

impl RebuildJob {
    pub(super) fn new(
        number: FileNum,
        walk: BlockWalk,
        opt: &Arc<TableOptions>,
        user_order: KeyOrder,
    ) -> RebuildJob {
        RebuildJob {
            number,
            walk,
            opt: opt.clone(),
            mem: MemTable::new(user_order),
            max_sequence: SequenceNumber::ZERO,
            fill: None,
        }
    }

    pub(super) fn step(&mut self) -> Result<Option<Rebuilt>> {
        if let Some(mut fill) = self.fill.take() {
            if fill.step(&self.mem)? {
                return self.finish(fill).map(Some);
            }
            self.fill = Some(fill);
            return Ok(None);
        }
        for _ in 0..STEP_ENTRIES {
            match self.walk.step()? {
                Step::Entry => self.add(),
                Step::Working => break,
                Step::End => {
                    self.fill = Some(TableFill::new(&self.opt));
                    break;
                }
            }
        }
        Ok(None)
    }

    fn add(&mut self) {
        let Some((key, value)) = self.walk.entry() else {
            return;
        };
        match InternalKey::from_bytes(key).parse() {
            Ok(key) => {
                self.max_sequence = self.max_sequence.max(key.seq);
                if !self.mem.add(key.seq, key.value_type, key.user_key, value) {
                    tracing::warn!("Table #{}: skipping a repeated key", self.number);
                }
            }
            Err(e) => tracing::warn!("Table #{}: skipping unparsable key: {}", self.number, e),
        }
    }

    fn finish(&mut self, fill: TableFill) -> Result<Rebuilt> {
        let (Some((smallest, _)), Some((largest, _))) = (self.mem.first(), self.mem.last()) else {
            return err(ErrorKind::Corruption, "no entries could be salvaged");
        };
        let entries = fill.builder.entries();
        let (size, bytes) = fill.finish()?;
        Ok(Rebuilt {
            recovered: Recovered {
                meta: NewFile {
                    num: self.number,
                    size,
                    smallest: InternalKeyBuf::from_vec(smallest.to_vec()),
                    largest: InternalKeyBuf::from_vec(largest.to_vec()),
                },
                max_sequence: self.max_sequence,
            },
            bytes,
            entries,
        })
    }
}

/// The comparator named by the first intact record of a MANIFEST that names one.
pub(super) fn recorded_comparator(manifest: &[u8]) -> Option<String> {
    let mut decoder = LogDecoder::new(true);
    decoder.feed(manifest);
    decoder.finish();
    while let Next::Record(record) = decoder.next_record() {
        if let Ok(edit) = VersionEdit::decode_from(record)
            && let Some(name) = edit.comparator_name()
        {
            return Some(name.to_owned());
        }
    }
    None
}

#[cfg(test)]
mod tests;
