use crate::table::table_reader::{Table, TableIterator};
use crate::util::cmp::{InternalKeyComparator, KeyOrder};
use crate::util::entry_cursor::EntryCursor;
use crate::util::error::mismatch;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::key_types::InternalKey;
use crate::util::poll_cursor::{BlockStart, Need, PollCursor, Polled, Supplied};
use crate::versions::files::{FileMetaHandle, find_file};
use crate::versions::level::Level;
use crate::versions::version::Version;

use std::ops::Range;
use std::sync::Arc;

/// Returns an iterator over the entries of the ordered list of table `files`.
pub fn new_level_iter(files: Vec<FileMetaHandle>, ucmp: KeyOrder) -> LevelIter {
    LevelIter::with_files(LevelFiles::Owned(files), ucmp)
}

/// Returns an iterator over the files `range` of `level` of `version`, sharing the version's list.
pub fn new_version_level_iter(
    version: Arc<Version>,
    level: Level,
    range: Range<usize>,
    ucmp: KeyOrder,
) -> LevelIter {
    LevelIter::with_files(
        LevelFiles::Shared {
            version,
            level,
            range,
        },
        ucmp,
    )
}

enum LevelFiles {
    Owned(Vec<FileMetaHandle>),
    Shared {
        version: Arc<Version>,
        level: Level,
        range: Range<usize>,
    },
}

impl LevelFiles {
    fn as_slice(&self) -> &[FileMetaHandle] {
        match self {
            LevelFiles::Owned(files) => files,
            LevelFiles::Shared {
                version,
                level,
                range,
            } => version.files[*level].get(range.clone()).unwrap_or_default(),
        }
    }
}

enum LevelIterPos {
    BeforeFirst,
    At(usize, Box<TableIterator>),
    Exhausted,
    Failed(Error),
    Busy(Box<Busy>),
}

enum Busy {
    AwaitingTable {
        ix: usize,
        how: How,
        toward: Toward,
    },
    Positioning {
        ix: usize,
        iter: Box<TableIterator>,
        toward: Toward,
    },
}

enum How {
    Advance,
    Seek(Vec<u8>),
    Last,
}

/// Iterates over the entries of an ordered, non-overlapping list of table files, such as the
/// tables of a level. Deletion entries are returned like any other.
pub struct LevelIter {
    files: LevelFiles,
    cmp: InternalKeyComparator,

    pos: LevelIterPos,
    verify_checksums: bool,
}

#[derive(Clone, Copy)]
enum Toward {
    Next,
    Prev,
}

impl LevelIter {
    fn with_files(files: LevelFiles, ucmp: KeyOrder) -> LevelIter {
        LevelIter {
            files,
            cmp: InternalKeyComparator(ucmp),
            pos: LevelIterPos::BeforeFirst,
            verify_checksums: false,
        }
    }

    /// Makes the iterator verify block checksums whatever the tables' options say.
    pub fn verifying_checksums(mut self) -> LevelIter {
        self.verify_checksums = true;
        self
    }

    fn failed(&self) -> bool {
        matches!(self.pos, LevelIterPos::Failed(_))
    }

    fn table_iter(&self, table: &Arc<Table>) -> TableIterator {
        if self.verify_checksums {
            table.verifying_iter()
        } else {
            table.iter()
        }
    }

    fn how_after_switch(toward: Toward) -> How {
        match toward {
            Toward::Next => How::Advance,
            Toward::Prev => How::Last,
        }
    }

    fn position(
        &mut self,
        ix: usize,
        mut iter: Box<TableIterator>,
        how: &How,
        toward: Toward,
    ) -> Polled {
        let poll = match how {
            How::Advance => iter.poll_step_forward(),
            How::Seek(key) => iter.poll_seek_ge(key),
            How::Last => iter.poll_seek_last(),
        };
        self.after_iter(ix, iter, toward, poll)
    }

    fn after_iter(
        &mut self,
        ix: usize,
        iter: Box<TableIterator>,
        toward: Toward,
        poll: Polled,
    ) -> Polled {
        match poll {
            Ok(()) => self.settle(ix, iter, toward),
            Err(need) => {
                self.pos = LevelIterPos::Busy(Box::new(Busy::Positioning { ix, iter, toward }));
                Err(need)
            }
        }
    }

    fn poll_to(&mut self, ix: usize, how: How, toward: Toward) -> Polled {
        let Some(file) = self.files.as_slice().get(ix) else {
            self.pos = LevelIterPos::Failed(Error::new(
                ErrorKind::Internal,
                "a level iterator moved to a file that does not exist",
            ));
            return Ok(());
        };
        let need = Need::Table {
            file: file.num,
            size: file.size,
        };
        self.pos = LevelIterPos::Busy(Box::new(Busy::AwaitingTable { ix, how, toward }));
        Err(need)
    }

    fn settle(&mut self, ix: usize, iter: Box<TableIterator>, toward: Toward) -> Polled {
        if iter.is_valid() {
            self.pos = LevelIterPos::At(ix, iter);
            return Ok(());
        }
        if let Err(e) = iter.failure() {
            self.pos = LevelIterPos::Failed(e);
            return Ok(());
        }
        let next = match toward {
            Toward::Next => Some(ix + 1).filter(|&next| next < self.files.as_slice().len()),
            Toward::Prev => ix.checked_sub(1),
        };
        let Some(next) = next else {
            self.pos = LevelIterPos::Exhausted;
            return Ok(());
        };
        self.poll_to(next, Self::how_after_switch(toward), toward)
    }
}

impl EntryCursor for LevelIter {
    fn is_valid(&self) -> bool {
        matches!(self.pos, LevelIterPos::At(..))
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match &self.pos {
            LevelIterPos::At(_, iter) => iter.entry(),
            _ => None,
        }
    }

    fn rewind(&mut self) {
        if !self.failed() {
            self.pos = LevelIterPos::BeforeFirst;
        }
    }

    fn failure(&self) -> Result<()> {
        match &self.pos {
            LevelIterPos::Failed(e) => Err(e.clone()),
            LevelIterPos::At(_, iter) => iter.failure(),
            _ => Ok(()),
        }
    }
}

impl PollCursor for LevelIter {
    fn poll_step_forward(&mut self) -> Polled {
        match std::mem::replace(&mut self.pos, LevelIterPos::Exhausted) {
            LevelIterPos::BeforeFirst if self.files.as_slice().is_empty() => Ok(()),
            LevelIterPos::BeforeFirst => self.poll_to(0, How::Advance, Toward::Next),
            LevelIterPos::At(ix, mut iter) => {
                let poll = iter.poll_step_forward();
                self.after_iter(ix, iter, Toward::Next, poll)
            }
            pos => {
                self.pos = match pos {
                    LevelIterPos::Busy(_) => LevelIterPos::Exhausted,
                    other => other,
                };
                Ok(())
            }
        }
    }

    fn poll_seek_ge(&mut self, key: &[u8]) -> Polled {
        if self.failed() {
            return Ok(());
        }
        if let Some(ix) = find_file(
            &self.cmp,
            self.files.as_slice(),
            InternalKey::from_bytes(key),
        ) {
            self.poll_to(ix, How::Seek(key.to_vec()), Toward::Next)
        } else {
            self.pos = LevelIterPos::Exhausted;
            Ok(())
        }
    }

    fn poll_step_back(&mut self) -> Polled {
        match std::mem::replace(&mut self.pos, LevelIterPos::Exhausted) {
            LevelIterPos::At(ix, mut iter) => {
                let poll = iter.poll_step_back();
                self.after_iter(ix, iter, Toward::Prev, poll)
            }
            pos => {
                self.pos = match pos {
                    LevelIterPos::Busy(_) => LevelIterPos::Exhausted,
                    other => other,
                };
                Ok(())
            }
        }
    }

    fn poll_seek_last(&mut self) -> Polled {
        if self.failed() {
            return Ok(());
        }
        if let Some(last) = self.files.as_slice().len().checked_sub(1) {
            self.poll_to(last, How::Last, Toward::Prev)
        } else {
            self.pos = LevelIterPos::Exhausted;
            Ok(())
        }
    }

    fn supply(&mut self, supplied: Result<Supplied>) -> Polled {
        let LevelIterPos::Busy(busy) = std::mem::replace(&mut self.pos, LevelIterPos::Exhausted)
        else {
            return Ok(());
        };
        match *busy {
            Busy::Positioning {
                ix,
                mut iter,
                toward,
            } => {
                let poll = iter.supply(supplied);
                self.after_iter(ix, iter, toward, poll)
            }
            Busy::AwaitingTable { ix, how, toward } => match supplied {
                Ok(Supplied::Table(table)) => {
                    let iter = Box::new(self.table_iter(&table));
                    self.position(ix, iter, &how, toward)
                }
                Ok(Supplied::Block(_)) => {
                    self.pos = LevelIterPos::Failed(mismatch());
                    Ok(())
                }
                Err(e) => {
                    self.pos = LevelIterPos::Failed(e);
                    Ok(())
                }
            },
        }
    }

    #[cfg(test)]
    fn resolve(&self, need: &Need) -> Result<Supplied> {
        match (need, &self.pos) {
            (Need::Block { .. }, LevelIterPos::Busy(busy)) => match &**busy {
                Busy::Positioning { iter, .. } => iter.resolve(need),
                Busy::AwaitingTable { .. } => Err(mismatch()),
            },
            _ => Err(mismatch()),
        }
    }

    fn block_start(&self) -> Option<BlockStart> {
        match &self.pos {
            LevelIterPos::At(_, iter) => iter.block_start(),
            _ => None,
        }
    }
}
