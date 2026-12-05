use crate::table::block::{Block, BlockContents};
use crate::table::table_reader::Table;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::iterator::LdbIterator;
use crate::util::types::FileNum;

use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadRequest {
    pub offset: u64,
    pub len: usize,
}

/// Data an iterator cannot continue without.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Need {
    Block {
        file: FileNum,
        request: ReadRequest,
        verify: bool,
    },
    Table {
        file: FileNum,
        size: usize,
    },
}

/// What answers a [`Need`].
pub enum Supplied {
    Block(Block),
    Table(Arc<Table>),
}

/// `Ok` when the step finished, `Err` with the data it is waiting for.
pub type Poll = std::result::Result<(), Need>;

/// The data block an iterator just entered: it stands on the block's first entry.
pub struct BlockStart {
    pub file: FileNum,
    pub request: ReadRequest,
    pub contents: BlockContents,
    pub last_key: Vec<u8>,
    pub entries: usize,
}

pub fn mismatch() -> Error {
    Error::new(
        ErrorKind::InvalidArgument,
        "the supplied value does not answer the outstanding request",
    )
}

/// An iterator that reports what it needs instead of reading it. [`PollIterator::drive`] feeds
/// it from [`PollIterator::resolve`] for callers that can answer a need on the spot.
pub trait PollIterator {
    fn poll_advance(&mut self) -> Poll;
    fn poll_seek(&mut self, key: &[u8]) -> Poll;
    fn poll_prev(&mut self) -> Poll;
    fn poll_seek_to_last(&mut self) -> Poll;
    fn supply(&mut self, supplied: Result<Supplied>) -> Poll;
    fn resolve(&self, _need: &Need) -> Result<Supplied> {
        Err(mismatch())
    }
    fn entry(&self) -> Option<(&[u8], &[u8])>;
    fn block_start(&self) -> Option<BlockStart> {
        None
    }
    fn is_valid(&self) -> bool;
    fn rewind(&mut self);

    fn failure(&self) -> Result<()> {
        Ok(())
    }

    fn drive(&mut self, mut poll: Poll) {
        while let Err(need) = poll {
            let supplied = self.resolve(&need);
            poll = self.supply(supplied);
        }
    }
}

impl<T: PollIterator + ?Sized> LdbIterator for T {
    fn advance(&mut self) -> bool {
        let poll = self.poll_advance();
        self.drive(poll);
        self.is_valid()
    }

    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        self.entry()
    }

    fn seek(&mut self, key: &[u8]) {
        let poll = self.poll_seek(key);
        self.drive(poll);
    }

    fn reset(&mut self) {
        self.rewind();
    }

    fn valid(&self) -> bool {
        self.is_valid()
    }

    fn prev(&mut self) -> bool {
        let poll = self.poll_prev();
        self.drive(poll);
        self.is_valid()
    }

    fn seek_to_last(&mut self) {
        let poll = self.poll_seek_to_last();
        self.drive(poll);
    }

    fn status(&self) -> Result<()> {
        self.failure()
    }
}
