use crate::table::table_reader::{Table, TableCursor};
use crate::util::cmp::{InternalKeyComparator, KeyOrder};
use crate::util::direction::{Direction, Landing};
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

enum LevelCursorPos {
    BeforeFirst,
    At(usize, Box<TableCursor>),
    Exhausted,
    Failed(Error),
    Busy(Box<Busy>),
}

enum Busy {
    AwaitingTable {
        ix: usize,
        landing: Landing,
        direction: Direction,
    },
    Positioning {
        ix: usize,
        iter: Box<TableCursor>,
        direction: Direction,
    },
}

/// Iterates over the entries of an ordered, non-overlapping list of table files, such as the
/// tables of a level. Deletion entries are returned like any other.
pub struct LevelCursor {
    files: LevelFiles,
    cmp: InternalKeyComparator,

    pos: LevelCursorPos,
    seek_key: Vec<u8>,
    verify_checksums: bool,
}

impl LevelCursor {
    /// Returns a cursor over the entries of the ordered list of table `files`.
    pub fn over_files(files: Vec<FileMetaHandle>, ucmp: KeyOrder) -> LevelCursor {
        LevelCursor::with_files(LevelFiles::Owned(files), ucmp)
    }

    /// Returns a cursor over the files `range` of `level` of `version`, sharing the version's
    /// list.
    pub fn over_version(
        version: Arc<Version>,
        level: Level,
        range: Range<usize>,
        ucmp: KeyOrder,
    ) -> LevelCursor {
        LevelCursor::with_files(
            LevelFiles::Shared {
                version,
                level,
                range,
            },
            ucmp,
        )
    }

    fn with_files(files: LevelFiles, ucmp: KeyOrder) -> LevelCursor {
        LevelCursor {
            files,
            cmp: InternalKeyComparator(ucmp),
            pos: LevelCursorPos::BeforeFirst,
            seek_key: Vec::new(),
            verify_checksums: false,
        }
    }

    /// Makes the iterator verify block checksums whatever the tables' options say.
    pub fn verifying_checksums(mut self) -> LevelCursor {
        self.verify_checksums = true;
        self
    }

    fn failed(&self) -> bool {
        matches!(self.pos, LevelCursorPos::Failed(_))
    }

    fn table_iter(&self, table: &Arc<Table>) -> TableCursor {
        if self.verify_checksums {
            table.verifying_iter()
        } else {
            table.iter()
        }
    }

    fn position(
        &mut self,
        ix: usize,
        mut iter: Box<TableCursor>,
        landing: Landing,
        direction: Direction,
    ) -> Polled {
        let poll = match landing {
            Landing::First => iter.poll_step_forward(),
            Landing::Seek => iter.poll_seek_ge(&self.seek_key),
            Landing::Last => iter.poll_seek_last(),
        };
        self.after_iter(ix, iter, direction, poll)
    }

    fn after_iter(
        &mut self,
        ix: usize,
        iter: Box<TableCursor>,
        direction: Direction,
        poll: Polled,
    ) -> Polled {
        match poll {
            Ok(()) => self.settle(ix, iter, direction),
            Err(need) => {
                self.pos = LevelCursorPos::Busy(Box::new(Busy::Positioning {
                    ix,
                    iter,
                    direction,
                }));
                Err(need)
            }
        }
    }

    fn poll_to(&mut self, ix: usize, landing: Landing, direction: Direction) -> Polled {
        let Some(file) = self.files.as_slice().get(ix) else {
            self.pos = LevelCursorPos::Failed(Error::new(
                ErrorKind::Internal,
                "a level iterator moved to a file that does not exist",
            ));
            return Ok(());
        };
        let need = Need::Table {
            file: file.num,
            size: file.size,
        };
        self.pos = LevelCursorPos::Busy(Box::new(Busy::AwaitingTable {
            ix,
            landing,
            direction,
        }));
        Err(need)
    }

    fn settle(&mut self, ix: usize, iter: Box<TableCursor>, direction: Direction) -> Polled {
        if iter.is_valid() {
            self.pos = LevelCursorPos::At(ix, iter);
            return Ok(());
        }
        if let Err(e) = iter.failure() {
            self.pos = LevelCursorPos::Failed(e);
            return Ok(());
        }
        let next = match direction {
            Direction::Forward => Some(ix + 1).filter(|&next| next < self.files.as_slice().len()),
            Direction::Backward => ix.checked_sub(1),
        };
        let Some(next) = next else {
            self.pos = LevelCursorPos::Exhausted;
            return Ok(());
        };
        self.poll_to(next, direction.landing(), direction)
    }
}

impl EntryCursor for LevelCursor {
    fn is_valid(&self) -> bool {
        matches!(self.pos, LevelCursorPos::At(..))
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match &self.pos {
            LevelCursorPos::At(_, iter) => iter.entry(),
            _ => None,
        }
    }

    fn rewind(&mut self) {
        if !self.failed() {
            self.pos = LevelCursorPos::BeforeFirst;
        }
    }

    fn failure(&self) -> Result<()> {
        match &self.pos {
            LevelCursorPos::Failed(e) => Err(e.clone()),
            LevelCursorPos::At(_, iter) => iter.failure(),
            _ => Ok(()),
        }
    }
}

impl PollCursor for LevelCursor {
    fn poll_step_forward(&mut self) -> Polled {
        match std::mem::replace(&mut self.pos, LevelCursorPos::Exhausted) {
            LevelCursorPos::BeforeFirst if self.files.as_slice().is_empty() => Ok(()),
            LevelCursorPos::BeforeFirst => self.poll_to(0, Landing::First, Direction::Forward),
            LevelCursorPos::At(ix, mut iter) => {
                let poll = iter.poll_step_forward();
                self.after_iter(ix, iter, Direction::Forward, poll)
            }
            pos => {
                self.pos = match pos {
                    LevelCursorPos::Busy(_) => LevelCursorPos::Exhausted,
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
            self.seek_key.clear();
            self.seek_key.extend_from_slice(key);
            self.poll_to(ix, Landing::Seek, Direction::Forward)
        } else {
            self.pos = LevelCursorPos::Exhausted;
            Ok(())
        }
    }

    fn poll_step_back(&mut self) -> Polled {
        match std::mem::replace(&mut self.pos, LevelCursorPos::Exhausted) {
            LevelCursorPos::At(ix, mut iter) => {
                let poll = iter.poll_step_back();
                self.after_iter(ix, iter, Direction::Backward, poll)
            }
            pos => {
                self.pos = match pos {
                    LevelCursorPos::Busy(_) => LevelCursorPos::Exhausted,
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
            self.poll_to(last, Landing::Last, Direction::Backward)
        } else {
            self.pos = LevelCursorPos::Exhausted;
            Ok(())
        }
    }

    fn supply(&mut self, supplied: Result<Supplied>) -> Polled {
        let LevelCursorPos::Busy(busy) =
            std::mem::replace(&mut self.pos, LevelCursorPos::Exhausted)
        else {
            return Ok(());
        };
        match *busy {
            Busy::Positioning {
                ix,
                mut iter,
                direction,
            } => {
                let poll = iter.supply(supplied);
                self.after_iter(ix, iter, direction, poll)
            }
            Busy::AwaitingTable {
                ix,
                landing,
                direction,
            } => match supplied {
                Ok(Supplied::Table(table)) => {
                    let iter = Box::new(self.table_iter(&table));
                    self.position(ix, iter, landing, direction)
                }
                Ok(Supplied::Block(_)) => {
                    self.pos = LevelCursorPos::Failed(mismatch());
                    Ok(())
                }
                Err(e) => {
                    self.pos = LevelCursorPos::Failed(e);
                    Ok(())
                }
            },
        }
    }

    #[cfg(test)]
    fn resolve(&self, need: &Need) -> Result<Supplied> {
        match (need, &self.pos) {
            (Need::Block { .. }, LevelCursorPos::Busy(busy)) => match &**busy {
                Busy::Positioning { iter, .. } => iter.resolve(need),
                Busy::AwaitingTable { .. } => Err(mismatch()),
            },
            _ => Err(mismatch()),
        }
    }

    fn block_start(&self) -> Option<BlockStart> {
        match &self.pos {
            LevelCursorPos::At(_, iter) => iter.block_start(),
            _ => None,
        }
    }
}
