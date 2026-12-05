use crate::engine::memtable::MemCursor;
use crate::engine::memtables::Memtables;
use crate::engine::sansio::{BlockStart, Poll, PollIterator, Supplied};
use crate::util::cmp::Comparator;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::iterator::LdbIterator;

use std::cmp::Ordering;

enum Position {
    BeforeFirst,
    Fwd(usize),
    Rev(usize),
    Exhausted,
    Failed(Error),
}

enum Child {
    Mem(MemCursor),
    Polled(Box<dyn PollIterator + Send + Sync>),
}

impl Child {
    fn valid(&self) -> bool {
        match self {
            Child::Mem(it) => it.is_valid(),
            Child::Polled(it) => it.valid(),
        }
    }

    fn key(&self) -> Option<&[u8]> {
        self.current_entry().map(|(key, _)| key)
    }

    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        match self {
            Child::Mem(it) => it.entry(),
            Child::Polled(it) => it.current_entry(),
        }
    }

    fn status(&self) -> Result<()> {
        match self {
            Child::Mem(it) => it.failure(),
            Child::Polled(it) => it.status(),
        }
    }

    fn reset(&mut self) {
        match self {
            Child::Mem(it) => it.rewind(),
            Child::Polled(it) => it.reset(),
        }
    }

    fn poll_advance(&mut self, mem: &Memtables) -> Poll {
        match self {
            Child::Mem(it) => {
                it.advance(mem);
                Ok(())
            }
            Child::Polled(it) => it.poll_advance(),
        }
    }

    fn poll_seek(&mut self, mem: &Memtables, key: &[u8]) -> Poll {
        match self {
            Child::Mem(it) => {
                it.seek(mem, key);
                Ok(())
            }
            Child::Polled(it) => it.poll_seek(key),
        }
    }

    fn poll_prev(&mut self, mem: &Memtables) -> Poll {
        match self {
            Child::Mem(it) => {
                it.prev(mem);
                Ok(())
            }
            Child::Polled(it) => it.poll_prev(),
        }
    }

    fn poll_seek_to_last(&mut self, mem: &Memtables) -> Poll {
        match self {
            Child::Mem(it) => {
                it.seek_to_last(mem);
                Ok(())
            }
            Child::Polled(it) => it.poll_seek_to_last(),
        }
    }
}

/// Merges its children in order. Children over memtables read them directly from the
/// [`Memtables`] passed to each move and never wait; the others may ask for blocks and tables.
pub struct MergingIter {
    iters: Vec<Child>,
    pos: Position,
    cmp: Comparator,
    motion: Option<Motion>,
    waiting: Option<usize>,
}

enum Kind {
    Reset,
    Seek,
    SeekLast,
    Turn { current: usize, forward: bool },
    Step { ix: usize, forward: bool },
}

enum Call {
    ResetAdvance,
    Seek,
    SeekLast,
    Advance,
    Prev,
}

struct Motion {
    kind: Kind,
    key: Vec<u8>,
    child: usize,
    phase: u8,
    settle_forward: bool,
}

impl Motion {
    fn new(kind: Kind, key: Vec<u8>, settle_forward: bool) -> Motion {
        Motion {
            kind,
            key,
            child: 0,
            phase: 0,
            settle_forward,
        }
    }
}

impl MergingIter {
    /// Construct a new merging iterator.
    pub fn new(cmp: Comparator, iters: Vec<Box<dyn PollIterator + Send + Sync>>) -> MergingIter {
        MergingIter::with_memtables(cmp, &[], iters)
    }

    pub(super) fn with_memtables(
        cmp: Comparator,
        memtables: &[u64],
        iters: Vec<Box<dyn PollIterator + Send + Sync>>,
    ) -> MergingIter {
        let mut children: Vec<Child> = memtables
            .iter()
            .map(|&id| Child::Mem(MemCursor::new(id)))
            .collect();
        children.extend(iters.into_iter().map(Child::Polled));
        MergingIter {
            iters: children,
            pos: Position::BeforeFirst,
            cmp,
            motion: None,
            waiting: None,
        }
    }

    fn settle(&mut self, forward: bool) -> bool {
        let failed = self
            .iters
            .iter()
            .filter(|it| !it.valid())
            .find_map(|it| it.status().err());
        self.pos = match failed {
            Some(e) => Position::Failed(e),
            None => match self.find(forward) {
                Some(ix) if forward => Position::Fwd(ix),
                Some(ix) => Position::Rev(ix),
                None => Position::Exhausted,
            },
        };
        self.valid()
    }

    fn find(&self, smallest: bool) -> Option<usize> {
        let ord = if smallest {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        let mut found: Option<(usize, &[u8])> = None;
        for (i, it) in self.iters.iter().enumerate() {
            if let Some(key) = it.key()
                && found.is_none_or(|(_, best)| self.cmp.cmp(key, best) == ord)
            {
                found = Some((i, key));
            }
        }
        found.map(|(i, _)| i)
    }

    fn next_call(&mut self) -> Option<(usize, Call)> {
        let n = self.iters.len();
        let motion = self.motion.as_mut()?;
        match motion.kind {
            Kind::Reset | Kind::Seek | Kind::SeekLast => {
                let i = motion.child;
                if i >= n {
                    return None;
                }
                motion.child += 1;
                let call = match motion.kind {
                    Kind::Reset => Call::ResetAdvance,
                    Kind::Seek => Call::Seek,
                    _ => Call::SeekLast,
                };
                Some((i, call))
            }
            Kind::Step { ix, forward } => {
                if motion.phase > 0 {
                    return None;
                }
                motion.phase = 1;
                Some((ix, if forward { Call::Advance } else { Call::Prev }))
            }
            Kind::Turn { current, forward } => loop {
                if motion.child >= n {
                    if motion.phase == 2 {
                        return None;
                    }
                    motion.phase = 2;
                    return Some((current, if forward { Call::Advance } else { Call::Prev }));
                }
                let i = motion.child;
                if i == current {
                    motion.child += 1;
                    continue;
                }
                if motion.phase == 0 {
                    motion.phase = 1;
                    return Some((i, Call::Seek));
                }
                motion.phase = 0;
                motion.child += 1;
                let Some(it) = self.iters.get(i) else {
                    continue;
                };
                if forward {
                    if let Some(child_key) = it.key()
                        && self.cmp.cmp(child_key, &motion.key) == Ordering::Equal
                    {
                        return Some((i, Call::Advance));
                    }
                } else if it.valid() {
                    return Some((i, Call::Prev));
                } else {
                    return Some((i, Call::SeekLast));
                }
            },
        }
    }

    fn run(&mut self, mem: &Memtables) -> Poll {
        while let Some((i, call)) = self.next_call() {
            let Some(it) = self.iters.get_mut(i) else {
                continue;
            };
            let poll = match call {
                Call::ResetAdvance => {
                    it.reset();
                    it.poll_advance(mem)
                }
                Call::Seek => {
                    let Some(motion) = &self.motion else {
                        self.pos = Position::Failed(internal("a merge seek has no key"));
                        return Ok(());
                    };
                    it.poll_seek(mem, &motion.key)
                }
                Call::SeekLast => it.poll_seek_to_last(mem),
                Call::Advance => it.poll_advance(mem),
                Call::Prev => it.poll_prev(mem),
            };
            if let Err(need) = poll {
                self.waiting = Some(i);
                return Err(need);
            }
        }
        match self.motion.take() {
            Some(motion) => {
                self.settle(motion.settle_forward);
            }
            None => self.pos = Position::Failed(internal("a merge finished without a job")),
        }
        Ok(())
    }

    fn start(&mut self, motion: Motion, mem: &Memtables) -> Poll {
        self.motion = Some(motion);
        self.waiting = None;
        self.run(mem)
    }

    /// The data block the merge just entered, if every entry in it comes out before any other
    /// child's next entry, so that the block's entries are the merge's next ones.
    pub(super) fn clear_block_start(&self) -> Option<BlockStart> {
        let Position::Fwd(ix) = self.pos else {
            return None;
        };
        let Some(Child::Polled(child)) = self.iters.get(ix) else {
            return None;
        };
        let start = child.block_start()?;
        let clear = self.iters.iter().enumerate().all(|(i, it)| {
            i == ix
                || it
                    .key()
                    .is_none_or(|key| self.cmp.cmp(key, &start.last_key) == Ordering::Greater)
        });
        clear.then_some(start)
    }

    fn current_key(&self, ix: usize) -> Option<Vec<u8>> {
        self.iters
            .get(ix)
            .and_then(|it| it.key())
            .map(<[u8]>::to_vec)
    }

    fn turn(&mut self, ix: usize, forward: bool) -> Option<Motion> {
        let Some(key) = self.current_key(ix) else {
            self.pos = Position::Failed(internal("the merge is on a child without a key"));
            return None;
        };
        Some(Motion::new(
            Kind::Turn {
                current: ix,
                forward,
            },
            key,
            forward,
        ))
    }
}

impl MergingIter {
    pub(super) fn advance_in(&mut self, mem: &Memtables) -> Poll {
        self.motion = None;
        self.waiting = None;
        let motion = match self.pos {
            Position::BeforeFirst => Motion::new(Kind::Reset, Vec::new(), true),
            Position::Fwd(ix) => Motion::new(Kind::Step { ix, forward: true }, Vec::new(), true),
            Position::Rev(ix) => match self.turn(ix, true) {
                Some(motion) => motion,
                None => return Ok(()),
            },
            Position::Exhausted | Position::Failed(_) => return Ok(()),
        };
        self.start(motion, mem)
    }

    pub(super) fn seek_in(&mut self, mem: &Memtables, key: &[u8]) -> Poll {
        self.motion = None;
        self.waiting = None;
        if let Position::Failed(_) = self.pos {
            return Ok(());
        }
        self.start(Motion::new(Kind::Seek, key.to_vec(), true), mem)
    }

    pub(super) fn prev_in(&mut self, mem: &Memtables) -> Poll {
        self.motion = None;
        self.waiting = None;
        let motion = match self.pos {
            Position::Fwd(ix) => match self.turn(ix, false) {
                Some(motion) => motion,
                None => return Ok(()),
            },
            Position::Rev(ix) => Motion::new(Kind::Step { ix, forward: false }, Vec::new(), false),
            _ => return Ok(()),
        };
        self.start(motion, mem)
    }

    pub(super) fn seek_to_last_in(&mut self, mem: &Memtables) -> Poll {
        self.motion = None;
        self.waiting = None;
        if let Position::Failed(_) = self.pos {
            return Ok(());
        }
        self.start(Motion::new(Kind::SeekLast, Vec::new(), false), mem)
    }

    pub(super) fn supply_in(&mut self, mem: &Memtables, supplied: Result<Supplied>) -> Poll {
        let Some(i) = self.waiting.take() else {
            return Ok(());
        };
        let Some(Child::Polled(child)) = self.iters.get_mut(i) else {
            return Ok(());
        };
        if let Err(need) = child.supply(supplied) {
            self.waiting = Some(i);
            return Err(need);
        }
        self.run(mem)
    }
}

impl PollIterator for MergingIter {
    fn poll_advance(&mut self) -> Poll {
        self.advance_in(&Memtables::detached())
    }
    fn poll_seek(&mut self, key: &[u8]) -> Poll {
        self.seek_in(&Memtables::detached(), key)
    }
    fn poll_prev(&mut self) -> Poll {
        self.prev_in(&Memtables::detached())
    }
    fn poll_seek_to_last(&mut self) -> Poll {
        self.seek_to_last_in(&Memtables::detached())
    }
    fn supply(&mut self, supplied: Result<Supplied>) -> Poll {
        self.supply_in(&Memtables::detached(), supplied)
    }
    fn is_valid(&self) -> bool {
        matches!(self.pos, Position::Fwd(_) | Position::Rev(_))
    }
    fn rewind(&mut self) {
        self.motion = None;
        self.waiting = None;
        if let Position::Failed(_) = self.pos {
            return;
        }
        for it in &mut self.iters {
            it.reset();
        }
        self.pos = Position::BeforeFirst;
    }
    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match self.pos {
            Position::Fwd(ix) | Position::Rev(ix) => self.iters.get(ix)?.current_entry(),
            _ => None,
        }
    }
    fn failure(&self) -> Result<()> {
        match &self.pos {
            Position::Failed(e) => Err(e.clone()),
            _ => self.iters.iter().try_for_each(Child::status),
        }
    }
}

fn internal(what: &str) -> Error {
    Error::new(ErrorKind::Internal, what)
}

#[cfg(test)]
mod tests;
