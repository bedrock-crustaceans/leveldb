use crate::table::block::Block;
use crate::table::table_reader::Table;
use crate::util::cmp::KeyOrder;
use crate::util::error::Result;
use crate::util::error::mismatch;
use crate::util::key_types::{InternalKey, LookupKey, ValueType};
use crate::util::poll_cursor::{Need, Supplied};
use crate::versions::files::FileMetaHandle;
use crate::versions::level::Level;
use crate::versions::version::{GetStats, LookupProgress, Version};

use std::cmp::Ordering;
use std::sync::Arc;

/// What a lookup does next.
pub enum GetStep {
    Done(Option<Vec<u8>>, GetStats),
    Need(Need),
}

enum GetStage {
    Next,
    AwaitingTable,
    ReadingBlock { table: Arc<Table> },
}

/// A point lookup in progress. It asks for the bytes it needs through `GetStep::Need` and is
/// resumed with `supply`.
pub struct GetOp {
    key: LookupKey,
    cursor: LookupProgress,
    stats: GetStats,
    first_file: Option<(FileMetaHandle, Level)>,
    stage: GetStage,
}

impl GetOp {
    /// Starts a search for `key`. Every later call must pass the same `Version`, which the caller
    /// must keep alive until the search is done.
    ///
    /// If the search consulted at least two files, its `GetStats` records the first one.
    pub fn start(key: LookupKey) -> GetOp {
        GetOp {
            key,
            cursor: LookupProgress::default(),
            stats: GetStats::default(),
            first_file: None,
            stage: GetStage::Next,
        }
    }

    /// Moves to the next file that may hold the key, or ends the search without a value.
    pub fn poll(&mut self, version: &Version) -> GetStep {
        let Some((level, f)) = version.next_overlapping(self.key.internal_key(), &mut self.cursor)
        else {
            let stats = std::mem::take(&mut self.stats);
            return GetStep::Done(None, stats);
        };
        if self.stats.file.is_none() {
            if let Some(first) = self.first_file.take() {
                self.stats.file = Some(first);
            } else {
                self.first_file = Some((f.clone(), level));
            }
        }
        self.stage = GetStage::AwaitingTable;
        GetStep::Need(Need::Table {
            file: f.num,
            size: f.size,
        })
    }

    /// Resumes the search with what the last [`GetStep::Need`] asked for.
    pub fn supply(&mut self, supplied: Result<Supplied>, version: &Version) -> Result<GetStep> {
        match std::mem::replace(&mut self.stage, GetStage::Next) {
            GetStage::Next => Ok(self.poll(version)),
            GetStage::AwaitingTable => match supplied? {
                Supplied::Table(table) => match self.search(&table)? {
                    Some(step) => Ok(step),
                    None => Ok(self.poll(version)),
                },
                Supplied::Block(_) => Err(mismatch()),
            },
            GetStage::ReadingBlock { table } => match supplied? {
                Supplied::Block(block) => {
                    match self.search_block(&table, &block, &version.user_cmp)? {
                        Some(step) => Ok(step),
                        None => Ok(self.poll(version)),
                    }
                }
                Supplied::Table(_) => Err(mismatch()),
            },
        }
    }

    fn search(&mut self, table: &Arc<Table>) -> Result<Option<GetStep>> {
        let Some(handle) = table.locate_block(self.key.internal_key().as_bytes())? else {
            return Ok(None);
        };
        let request = table.plan_block(&handle)?;
        let need = Need::Block {
            file: table.file_num(),
            request,
            verify: table.verifies_checksums(),
        };
        self.stage = GetStage::ReadingBlock {
            table: table.clone(),
        };
        Ok(Some(GetStep::Need(need)))
    }

    fn search_block(
        &mut self,
        table: &Table,
        block: &Block,
        user_cmp: &KeyOrder,
    ) -> Result<Option<GetStep>> {
        let ikey = self.key.internal_key();
        let ukey = ikey.user_key();
        let found = table.get_in_block(block, ikey.as_bytes(), |k, v| {
            let parsed = match InternalKey::from_bytes(k).parse() {
                Ok(parsed) => parsed,
                Err(e) => return Some(Err(e)),
            };
            if user_cmp.compare(parsed.user_key.as_bytes(), ukey.as_bytes()) != Ordering::Equal {
                return None;
            }
            Some(Ok(match parsed.value_type {
                ValueType::Value => Some(v.to_vec()),
                ValueType::Deletion => None,
            }))
        })?;
        match found {
            Some(value) => {
                let stats = std::mem::take(&mut self.stats);
                Ok(Some(GetStep::Done(value?, stats)))
            }
            None => Ok(None),
        }
    }
}
