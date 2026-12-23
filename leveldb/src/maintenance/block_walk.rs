use crate::table::block::{Block, BlockCursor};
use crate::table::block_io::{fetch, plan_block_read, stored_checksum_matches};
use crate::table::blockhandle::BlockHandle;
use crate::table::format::{BLOCK_TRAILER_LEN, FULL_FOOTER_LENGTH, Footer, TABLE_BLOCK_CKSUM_LEN};
use crate::table::table_open::{parse_footer, plan_footer_read};
use crate::table::table_options::TableOptions;
use crate::util::compressor::{NO_COMPRESSION, Scratch};
use crate::util::crc::{self, Digest, mask_crc};
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::key_types::InternalKey;
use crate::util::poll_cursor::ReadRequest;

use bytes::Bytes;
use rustc_hash::FxHashSet;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

/// Which compressors decoded a block and which failed on a block whose checksum was valid.
#[derive(Default)]
pub(super) struct Codecs {
    decoded: FxHashSet<u8>,
    failed: BTreeMap<u8, Failure>,
}

struct Failure {
    error: Error,
    /// Whether the block was named by an index, another block starts right behind it, or there was
    /// more than one. A single block found by its checksum alone may be a chance match in damaged
    /// data.
    certain: bool,
}

impl Codecs {
    pub(super) fn merge(&mut self, other: Codecs) {
        self.decoded.extend(other.decoded);
        for (id, failure) in other.failed {
            self.failed(id, failure);
        }
    }

    fn failed(&mut self, id: u8, failure: Failure) {
        match self.failed.entry(id) {
            Entry::Occupied(mut known) => known.get_mut().certain = true,
            Entry::Vacant(unknown) => {
                unknown.insert(failure);
            }
        }
    }

    /// Fails if a compressor decoded none of the intact blocks stored with its id. The blocks were
    /// then most likely written by another compressor with the same id.
    pub(super) fn check(&self) -> Result<()> {
        let Some((id, Failure { error: e, .. })) = self
            .failed
            .iter()
            .find(|(id, failure)| failure.certain && !self.decoded.contains(id))
        else {
            return Ok(());
        };
        if e.kind() == ErrorKind::NotSupported {
            return Err(e.clone());
        }
        Err(Error::new(
            ErrorKind::NotSupported,
            format!(
                "the compressor registered for id {id} decodes none of the intact blocks with that \
                 id, so another compressor probably wrote them ({e})"
            ),
        ))
    }
}

pub(super) enum Step {
    /// The walk is on the next entry.
    Entry,
    /// A bounded amount of work was done without reaching an entry.
    Working,
    End,
}

const CHAIN_STEP: usize = 64 * 1024;

/// Finds blocks without an index. Blocks follow each other from the start of the file, each with
/// its checksum after it, so the end of a block that starts at a known offset is where the
/// checksum of the bytes so far matches the next four. Every byte is passed once at most.
struct Chain {
    start: usize,
    end: usize,
    crc: Digest,
    limit: usize,
}

enum Link {
    Found(ReadRequest),
    Searching,
    Missing,
}

impl Chain {
    fn new(limit: usize) -> Chain {
        Chain {
            start: 0,
            end: 0,
            crc: crc::digest(),
            limit,
        }
    }

    fn restart(&mut self, start: usize) {
        *self = Chain {
            start,
            end: start,
            ..Chain::new(self.limit)
        };
    }

    fn search(&mut self, file: &[u8], limit: usize) -> Link {
        for _ in 0..CHAIN_STEP {
            let Some((byte, rest)) = file.get(self.end..limit).and_then(<[u8]>::split_first) else {
                return Link::Missing;
            };
            let Some(stored) = rest.first_chunk::<TABLE_BLOCK_CKSUM_LEN>() else {
                return Link::Missing;
            };
            self.crc.update(std::slice::from_ref(byte));
            self.end = self.end.saturating_add(1);
            if mask_crc(self.crc.value()) == u32::from_le_bytes(*stored) {
                let len = self.end.saturating_sub(self.start);
                return Link::Found(ReadRequest {
                    offset: self.start as u64,
                    len: len.saturating_add(TABLE_BLOCK_CKSUM_LEN),
                });
            }
        }
        Link::Searching
    }
}

fn start_of(request: ReadRequest) -> usize {
    usize::try_from(request.offset).unwrap_or(usize::MAX)
}

fn end_of(request: ReadRequest) -> usize {
    start_of(request).saturating_add(request.len)
}

fn holds_entries(block: &Block) -> bool {
    let mut entries = block.iter();
    entries.step_forward()
        && entries
            .key()
            .is_some_and(|key| InternalKey::from_bytes(key).parse().is_ok())
}

/// Visits the entries of every intact data block of a table file, stepping over damaged ones.
/// Checksums are always verified. If the footer or index is damaged, the blocks are located by
/// their checksums and by what is left of the index.
pub(super) struct BlockWalk {
    file: Bytes,
    opt: Arc<TableOptions>,
    scratch: Scratch,
    blocks: VecDeque<ReadRequest>,
    chain: Option<Chain>,
    current: Option<BlockCursor>,
    damage: Option<Error>,
    codecs: Codecs,
    unconfirmed: Option<(usize, u8)>,
}

impl BlockWalk {
    /// Opens the table in `file`, or whatever is left of it. Damage is noted and shows up in [`damage`](BlockWalk::damage).
    ///
    /// # Errors
    ///
    /// Fails with `NotSupported` if a block needs a compressor that is not registered.
    pub(super) fn open(file: Bytes, opt: Arc<TableOptions>) -> Result<BlockWalk> {
        let mut walk = BlockWalk {
            file,
            opt,
            scratch: Scratch::default(),
            blocks: VecDeque::new(),
            chain: None,
            current: None,
            damage: None,
            codecs: Codecs::default(),
            unconfirmed: None,
        };
        let footer = walk.read_footer();
        let footer = walk.note(footer)?;
        let index = match &footer {
            Some(footer) => {
                let index = walk.read_named(&footer.index);
                walk.note(index)?
            }
            None => None,
        };
        match (footer, index) {
            (Some(footer), Some(index)) => {
                let followed = walk.follow_index(&index);
                walk.note(followed)?;
                let checked = walk.check_metadata(&footer);
                walk.note(checked)?;
            }
            _ => walk.search_blocks(),
        }
        Ok(walk)
    }

    pub(super) fn size(&self) -> usize {
        self.file.len()
    }

    /// The first damage found so far.
    pub(super) fn damage(&self) -> Option<&Error> {
        self.damage.as_ref()
    }

    pub(super) fn take_codecs(&mut self) -> Codecs {
        std::mem::take(&mut self.codecs)
    }

    pub(super) fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.current.as_ref()?.entry()
    }

    pub(super) fn step(&mut self) -> Result<Step> {
        if let Some(block) = &mut self.current {
            if block.step_forward() {
                return Ok(Step::Entry);
            }
            let failure = block.failure();
            self.current = None;
            self.note(failure)?;
        }
        let named = self.blocks.len();
        let request = match self.next_block() {
            Link::Found(request) => request,
            Link::Searching => return Ok(Step::Working),
            Link::Missing => return Ok(Step::End),
        };
        if let Some((end, id)) = self.unconfirmed.take()
            && end == start_of(request)
            && let Some(failure) = self.codecs.failed.get_mut(&id)
        {
            failure.certain = true;
        }
        let block = if self.blocks.len() == named {
            self.read_found(request)
        } else {
            self.read(request)
        };
        let block = self.note(block)?;
        if let Some(block) = block {
            if self.chain.is_none()
                || (holds_entries(&block) && !self.may_be_index(request, &block))
            {
                self.current = Some(block.iter());
            } else if self.blocks.is_empty() {
                self.chain = None;
            }
        }
        Ok(Step::Working)
    }

    fn next_block(&mut self) -> Link {
        let named = self.blocks.front().copied();
        if let Some(chain) = &mut self.chain {
            let limit = named.map_or(chain.limit, start_of);
            if chain.start < limit {
                let link = chain.search(&self.file, limit);
                match link {
                    Link::Found(request) => chain.restart(end_of(request)),
                    Link::Searching => {}
                    Link::Missing => chain.restart(limit),
                }
                return match link {
                    Link::Missing => Link::Searching,
                    link => link,
                };
            }
            if let Some(request) = named {
                chain.restart(end_of(request));
            }
        }
        self.blocks.pop_front();
        named.map_or(Link::Missing, Link::Found)
    }

    fn index_end(&self) -> usize {
        self.file.len().saturating_sub(FULL_FOOTER_LENGTH)
    }

    /// Whether a block at the end of the file is the index, whose entries look like data but hold
    /// the handles of all blocks in order.
    fn may_be_index(&self, request: ReadRequest, block: &Block) -> bool {
        if end_of(request) < self.index_end() {
            return false;
        }
        let mut entries = block.iter();
        let mut next = 0;
        while entries.step_forward() {
            let Some(value) = entries.value() else {
                return false;
            };
            match BlockHandle::decode(value) {
                Some((handle, used)) if used == value.len() && handle.offset() == next => {
                    let len = handle.size().saturating_add(BLOCK_TRAILER_LEN as u64);
                    next = handle.offset().saturating_add(len);
                }
                _ => return false,
            }
        }
        next <= request.offset
    }

    /// Collects the blocks named by a damaged index whose checksums match, and lets the chain find
    /// the ones between them. The index is taken from the footer even if its magic number is
    /// damaged, as long as the index is intact and ends right before the footer.
    fn search_blocks(&mut self) {
        let size = self.file.len();
        let index_end = self.index_end();
        let footer = self.file.get(index_end..).unwrap_or_default();
        let marked = Footer::decode(footer).is_some();
        let index = Footer::decode_handles(footer)
            .and_then(|footer| plan_block_read(&footer.index, size).ok())
            .filter(|&index| end_of(index) == index_end)
            .filter(|&index| marked || stored_checksum_matches(&fetch(&self.file, index)));
        let limit = index.map_or(size, start_of);
        self.chain = Some(Chain::new(limit));
        let Some(index) = index else {
            return;
        };
        let stored = fetch(&self.file, index);
        let Ok(index) = self.opt.decode(index, stored, false, &mut self.scratch) else {
            return;
        };
        let mut named: Vec<ReadRequest> = index
            .restart_values()
            .filter_map(|handle| self.plan_named(Some(handle)).ok())
            .collect();
        named.sort_unstable_by_key(|request| request.offset);
        let mut budget = size.saturating_mul(4);
        let mut end = 0;
        named.retain(|&request| {
            if start_of(request) < end || request.len > budget {
                return false;
            }
            budget = budget.saturating_sub(request.len);
            let intact = stored_checksum_matches(&fetch(&self.file, request));
            if intact {
                end = end_of(request);
            }
            intact
        });
        self.blocks = named.into();
    }

    fn note<T>(&mut self, result: Result<T>) -> Result<Option<T>> {
        match result {
            Ok(value) => Ok(Some(value)),
            Err(e) if e.kind() == ErrorKind::Corruption => {
                self.damage.get_or_insert(e);
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    fn read_footer(&self) -> Result<Footer> {
        parse_footer(&fetch(&self.file, plan_footer_read(self.file.len())?))
    }

    fn read_named(&mut self, handle: &BlockHandle) -> Result<Block> {
        self.read(plan_block_read(handle, self.file.len())?)
    }

    fn follow_index(&mut self, index: &Block) -> Result<()> {
        let mut entries = index.iter();
        while entries.step_forward() {
            let request = self.plan_named(entries.value());
            let request = self.note(request)?;
            self.blocks.extend(request);
        }
        entries.failure()
    }

    fn plan_named(&self, handle: Option<&[u8]>) -> Result<ReadRequest> {
        match handle.and_then(BlockHandle::decode) {
            Some((handle, _)) => plan_block_read(&handle, self.file.len()),
            None => err(ErrorKind::Corruption, "bad block handle"),
        }
    }

    fn check_metadata(&mut self, footer: &Footer) -> Result<()> {
        let metaindex = self.read_named(&footer.meta_index)?;
        let mut entries = metaindex.iter();
        while entries.step_forward() {
            let request = self.plan_named(entries.value())?;
            if !stored_checksum_matches(&fetch(&self.file, request)) {
                return err(ErrorKind::Corruption, "the filter block is damaged");
            }
        }
        entries.failure()
    }

    fn read(&mut self, request: ReadRequest) -> Result<Block> {
        self.read_as(request, true)
    }

    /// Reads a block that only its checksum gives away, so an unknown compressor is noted instead
    /// of failing at once.
    fn read_found(&mut self, request: ReadRequest) -> Result<Block> {
        self.read_as(request, false).map_err(|e| {
            if e.kind() == ErrorKind::NotSupported {
                Error::new(ErrorKind::Corruption, e.message())
            } else {
                e
            }
        })
    }

    fn read_as(&mut self, request: ReadRequest, certain: bool) -> Result<Block> {
        let stored = fetch(&self.file, request);
        let id = stored
            .len()
            .checked_sub(BLOCK_TRAILER_LEN)
            .and_then(|at| stored.get(at).copied())
            .filter(|&id| id != NO_COMPRESSION);
        let block = self
            .opt
            .decode(request, stored.clone(), true, &mut self.scratch);
        if let Some(id) = id {
            match &block {
                Ok(_) => {
                    self.codecs.decoded.insert(id);
                }
                Err(e)
                    if matches!(e.kind(), ErrorKind::Corruption | ErrorKind::NotSupported)
                        && stored_checksum_matches(&stored) =>
                {
                    let error = e.clone();
                    self.codecs.failed(id, Failure { error, certain });
                    self.unconfirmed = Some((end_of(request), id));
                }
                Err(_) => {}
            }
        }
        block
    }
}

#[cfg(test)]
mod tests;
