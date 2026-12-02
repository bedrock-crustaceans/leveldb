use crate::engine::sansio::{Need, Poll, PollIterator, Supplied, mismatch};
use crate::table::table_reader::{Table, TableIterator};
use crate::util::cmp::{Comparator, InternalKeyCmp};
use crate::util::error::{Error, Result};
use crate::util::iterator::LdbIterator;
use crate::util::key_types::InternalKey;
use crate::versions::files::FileMetaHandle;
use crate::versions::files::find_file;

use std::sync::Arc;

/// Returns an iterator over the entries in the specified ordered list of table
/// files.
pub fn new_level_iter(files: Vec<FileMetaHandle>, ucmp: Comparator) -> LevelIter {
    LevelIter {
        files,
        cmp: InternalKeyCmp(ucmp),
        pos: LevelIterPos::BeforeFirst,
        verify_checksums: false,
    }
}

/// Where a `LevelIter` is.
enum LevelIterPos {
    BeforeFirst,
    /// On an entry of the table of file `.0`, which `.1` iterates over (and is valid).
    At(usize, Box<TableIterator>),
    Exhausted,
    /// Stopped by a table that could not be opened or read.
    Failed(Error),
    /// Waiting for the owner to supply a table or a block.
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

/// How a freshly reached table iterator is positioned.
enum How {
    Advance,
    Seek(Vec<u8>),
    Last,
}

/// Iterates over the entries in an ordered list of table files (specifically, for
/// example, the tables in a level).
///
/// Note that `LevelIter` returns entries of type Deletion.
pub struct LevelIter {
    // NOTE: could change this to Rc to support modification of the file set after creation of the
    // iterator, but Versions should be immutable.
    files: Vec<FileMetaHandle>,
    cmp: InternalKeyCmp,

    pos: LevelIterPos,
    /// Whether to verify block checksums whatever the tables' options say.
    verify_checksums: bool,
}

/// How `LevelIter::settle` positions a table iterator it moves on to.
#[derive(Clone, Copy)]
enum Toward {
    /// At the first entry of following tables.
    Next,
    /// At the last entry of preceding tables.
    Prev,
}

impl LevelIter {
    /// Makes the iterator verify block checksums whatever the tables' options say (see
    /// `Table::verifying_iter`).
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

    /// Positions `iter`, the table iterator of file `ix`, as `how` says, then settles on it.
    fn position(
        &mut self,
        ix: usize,
        mut iter: Box<TableIterator>,
        how: &How,
        toward: Toward,
    ) -> Poll {
        let poll = match how {
            How::Advance => iter.poll_advance(),
            How::Seek(key) => iter.poll_seek(key),
            How::Last => iter.poll_seek_to_last(),
        };
        self.after_iter(ix, iter, toward, poll)
    }

    fn after_iter(
        &mut self,
        ix: usize,
        iter: Box<TableIterator>,
        toward: Toward,
        poll: Poll,
    ) -> Poll {
        match poll {
            Ok(()) => self.settle(ix, iter, toward),
            Err(need) => {
                self.pos = LevelIterPos::Busy(Box::new(Busy::Positioning { ix, iter, toward }));
                Err(need)
            }
        }
    }

    /// Asks for the table of file `ix`, to position it as `how` says and settle on it.
    fn poll_to(&mut self, ix: usize, how: How, toward: Toward) -> Poll {
        let need = Need::Table {
            file: self.files[ix].num,
            size: self.files[ix].size,
        };
        self.pos = LevelIterPos::Busy(Box::new(Busy::AwaitingTable { ix, how, toward }));
        Err(need)
    }

    /// Positions the iterator on `iter`, the table of file `ix`, if it is valid. Otherwise moves
    /// on through the tables in direction `toward` (LevelDB's `SkipEmptyDataBlocks*`), stopping at
    /// a table that cannot be opened or read, or exhausting the iterator past the last table.
    fn settle(&mut self, ix: usize, iter: Box<TableIterator>, toward: Toward) -> Poll {
        if iter.valid() {
            self.pos = LevelIterPos::At(ix, iter);
            return Ok(());
        }
        if let Err(e) = iter.status() {
            self.pos = LevelIterPos::Failed(e);
            return Ok(());
        }
        let next = match toward {
            Toward::Next => Some(ix + 1).filter(|&next| next < self.files.len()),
            Toward::Prev => ix.checked_sub(1),
        };
        let Some(next) = next else {
            self.pos = LevelIterPos::Exhausted;
            return Ok(());
        };
        self.poll_to(next, Self::how_after_switch(toward), toward)
    }
}

impl PollIterator for LevelIter {
    fn poll_advance(&mut self) -> Poll {
        match std::mem::replace(&mut self.pos, LevelIterPos::Exhausted) {
            LevelIterPos::BeforeFirst if self.files.is_empty() => Ok(()),
            LevelIterPos::BeforeFirst => self.poll_to(0, How::Advance, Toward::Next),
            LevelIterPos::At(ix, mut iter) => {
                let poll = iter.poll_advance();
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

    fn poll_seek(&mut self, key: &[u8]) -> Poll {
        if self.failed() {
            return Ok(());
        }
        if let Some(ix) = find_file(&self.cmp, &self.files, InternalKey::from_bytes(key)) {
            self.poll_to(ix, How::Seek(key.to_vec()), Toward::Next)
        } else {
            self.pos = LevelIterPos::Exhausted;
            Ok(())
        }
    }

    fn poll_prev(&mut self) -> Poll {
        match std::mem::replace(&mut self.pos, LevelIterPos::Exhausted) {
            LevelIterPos::At(ix, mut iter) => {
                let poll = iter.poll_prev();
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

    fn poll_seek_to_last(&mut self) -> Poll {
        if self.failed() {
            return Ok(());
        }
        if let Some(last) = self.files.len().checked_sub(1) {
            self.poll_to(last, How::Last, Toward::Prev)
        } else {
            self.pos = LevelIterPos::Exhausted;
            Ok(())
        }
    }

    fn supply(&mut self, supplied: Result<Supplied>) -> Poll {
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

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match &self.pos {
            LevelIterPos::At(_, iter) => iter.current_entry(),
            _ => None,
        }
    }
    fn rewind(&mut self) {
        if !self.failed() {
            self.pos = LevelIterPos::BeforeFirst;
        }
    }
    fn is_valid(&self) -> bool {
        matches!(self.pos, LevelIterPos::At(..))
    }
    fn failure(&self) -> Result<()> {
        match &self.pos {
            LevelIterPos::Failed(e) => Err(e.clone()),
            LevelIterPos::At(_, iter) => iter.status(),
            _ => Ok(()),
        }
    }
}
