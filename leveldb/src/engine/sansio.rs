use crate::table::block::{Block, BlockContents};
use crate::table::table_reader::Table;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::{Error, ErrorKind, Result};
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

/// A cursor that reports what it needs instead of reading it. [`PollCursor::drive`] feeds it
/// from [`PollCursor::resolve`] for callers that can answer a need on the spot.
pub trait PollCursor: EntryCursor {
    fn poll_step_forward(&mut self) -> Poll;
    fn poll_step_back(&mut self) -> Poll;
    fn poll_seek_ge(&mut self, key: &[u8]) -> Poll;
    fn poll_seek_last(&mut self) -> Poll;
    fn supply(&mut self, supplied: Result<Supplied>) -> Poll;
    fn resolve(&self, _need: &Need) -> Result<Supplied> {
        Err(mismatch())
    }
    fn block_start(&self) -> Option<BlockStart> {
        None
    }

    fn drive(&mut self, mut poll: Poll) {
        while let Err(need) = poll {
            let supplied = self.resolve(&need);
            poll = self.supply(supplied);
        }
    }
}

impl<T: PollCursor + ?Sized> BlockingCursor for T {
    fn step_forward(&mut self) -> bool {
        let poll = self.poll_step_forward();
        self.drive(poll);
        self.is_valid()
    }

    fn step_back(&mut self) -> bool {
        let poll = self.poll_step_back();
        self.drive(poll);
        self.is_valid()
    }

    fn seek_ge(&mut self, key: &[u8]) {
        let poll = self.poll_seek_ge(key);
        self.drive(poll);
    }

    fn seek_last(&mut self) {
        let poll = self.poll_seek_last();
        self.drive(poll);
    }
}
