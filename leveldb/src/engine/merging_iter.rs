use crate::engine::memtable::MemCursor;
use crate::engine::memtables::Memtables;
use crate::util::cmp::KeyOrder;
use crate::util::direction::Direction;
use crate::util::entry_cursor::EntryCursor;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::poll_cursor::{BlockStart, PollCursor, Polled, Supplied};

use std::cmp::Ordering;

enum Position {
    BeforeFirst,
    At(usize, Direction),
    Exhausted,
    Failed(Error),
}

enum Child {
    Mem(MemCursor),
    Polled(Box<dyn PollCursor + Send + Sync>),
}

impl Child {
    fn is_valid(&self) -> bool {
        match self {
            Child::Mem(it) => it.is_valid(),
            Child::Polled(it) => it.is_valid(),
        }
    }

    fn key(&self) -> Option<&[u8]> {
        self.entry().map(|(key, _)| key)
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match self {
            Child::Mem(it) => it.entry(),
            Child::Polled(it) => it.entry(),
        }
    }

    fn failure(&self) -> Result<()> {
        match self {
            Child::Mem(it) => it.failure(),
            Child::Polled(it) => it.failure(),
        }
    }

    fn rewind(&mut self) {
        match self {
            Child::Mem(it) => it.rewind(),
            Child::Polled(it) => it.rewind(),
        }
    }

    fn poll_step_forward(&mut self, mem: Option<&Memtables>) -> Polled {
        match self {
            Child::Mem(it) => {
                it.step_forward(mem);
                Ok(())
            }
            Child::Polled(it) => it.poll_step_forward(),
        }
    }

    fn poll_seek_ge(&mut self, mem: Option<&Memtables>, key: &[u8]) -> Polled {
        match self {
            Child::Mem(it) => {
                it.seek_ge(mem, key);
                Ok(())
            }
            Child::Polled(it) => it.poll_seek_ge(key),
        }
    }

    fn poll_step_back(&mut self, mem: Option<&Memtables>) -> Polled {
        match self {
            Child::Mem(it) => {
                it.step_back(mem);
                Ok(())
            }
            Child::Polled(it) => it.poll_step_back(),
        }
    }

    fn poll_seek_last(&mut self, mem: Option<&Memtables>) -> Polled {
        match self {
            Child::Mem(it) => {
                it.seek_last(mem);
                Ok(())
            }
            Child::Polled(it) => it.poll_seek_last(),
        }
    }
}

/// Merges its children in order. Children over memtables read them directly from the
/// [`Memtables`] passed to each move and never wait; the others may ask for blocks and tables.
pub struct MergingIter {
    iters: Vec<Child>,
    pos: Position,
    cmp: KeyOrder,
    motion: Option<Motion>,
    waiting: Option<usize>,
    heap: Vec<usize>,
    heap_dir: Direction,
}

enum Kind {
    Reset,
    Seek,
    SeekLast,
    Turn { current: usize, dir: Direction },
    Step { ix: usize, dir: Direction },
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
    settle_dir: Direction,
}

impl Call {
    fn moving(dir: Direction) -> Call {
        match dir {
            Direction::Forward => Call::Advance,
            Direction::Backward => Call::Prev,
        }
    }
}

impl Motion {
    fn new(kind: Kind, key: Vec<u8>, settle_dir: Direction) -> Motion {
        Motion {
            kind,
            key,
            child: 0,
            phase: 0,
            settle_dir,
        }
    }
}

impl MergingIter {
    /// Construct a new merging iterator.
    pub fn new(cmp: KeyOrder, iters: Vec<Box<dyn PollCursor + Send + Sync>>) -> MergingIter {
        MergingIter::with_memtables(cmp, &[], iters)
    }

    pub(super) fn with_memtables(
        cmp: KeyOrder,
        memtables: &[u64],
        iters: Vec<Box<dyn PollCursor + Send + Sync>>,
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
            heap: Vec::new(),
            heap_dir: Direction::Forward,
        }
    }

    fn settle(&mut self, dir: Direction, stepped: Option<usize>) -> bool {
        let reuse =
            stepped.is_some_and(|ix| self.heap_dir == dir && self.heap.first() == Some(&ix));
        let failed = match stepped {
            Some(ix) if reuse => self.iters.get(ix).and_then(|it| it.failure().err()),
            _ => self
                .iters
                .iter()
                .filter(|it| !it.is_valid())
                .find_map(|it| it.failure().err()),
        };
        if failed.is_none() {
            if reuse {
                self.replace_top(dir);
            } else {
                self.rebuild_heap(dir);
            }
        }
        self.pos = match (failed, self.heap.first()) {
            (Some(e), _) => Position::Failed(e),
            (None, Some(&ix)) => Position::At(ix, dir),
            (None, None) => Position::Exhausted,
        };
        self.is_valid()
    }

    fn comes_first(&self, a: usize, b: usize, dir: Direction) -> bool {
        let keys = self
            .iters
            .get(a)
            .and_then(Child::key)
            .zip(self.iters.get(b).and_then(Child::key));
        match keys.map(|(ka, kb)| self.cmp.compare(ka, kb)) {
            Some(Ordering::Less) => dir == Direction::Forward,
            Some(Ordering::Greater) => dir == Direction::Backward,
            _ => a < b,
        }
    }

    fn rebuild_heap(&mut self, dir: Direction) {
        self.heap.clear();
        let with_keys = self
            .iters
            .iter()
            .enumerate()
            .filter(|(_, it)| it.key().is_some())
            .map(|(i, _)| i);
        self.heap.extend(with_keys);
        self.heap_dir = dir;
        for at in (0..self.heap.len() / 2).rev() {
            self.sift_down(at, dir);
        }
    }

    fn replace_top(&mut self, dir: Direction) {
        let top_has_key = self
            .heap
            .first()
            .and_then(|&ix| self.iters.get(ix))
            .is_some_and(|it| it.key().is_some());
        if !top_has_key {
            self.heap.swap_remove(0);
        }
        self.sift_down(0, dir);
    }

    fn sift_down(&mut self, mut at: usize, dir: Direction) {
        loop {
            let mut best = at;
            for child in [at * 2 + 1, at * 2 + 2] {
                if let (Some(&c), Some(&b)) = (self.heap.get(child), self.heap.get(best))
                    && self.comes_first(c, b, dir)
                {
                    best = child;
                }
            }
            if best == at {
                return;
            }
            self.heap.swap(at, best);
            at = best;
        }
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
            Kind::Step { ix, dir } => {
                if motion.phase > 0 {
                    return None;
                }
                motion.phase = 1;
                Some((ix, Call::moving(dir)))
            }
            Kind::Turn { current, dir } => loop {
                if motion.child >= n {
                    if motion.phase == 2 {
                        return None;
                    }
                    motion.phase = 2;
                    return Some((current, Call::moving(dir)));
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
                if dir == Direction::Forward {
                    if let Some(child_key) = it.key()
                        && self.cmp.compare(child_key, &motion.key) == Ordering::Equal
                    {
                        return Some((i, Call::Advance));
                    }
                } else if it.is_valid() {
                    return Some((i, Call::Prev));
                } else {
                    return Some((i, Call::SeekLast));
                }
            },
        }
    }

    fn run(&mut self, mem: Option<&Memtables>) -> Polled {
        while let Some((i, call)) = self.next_call() {
            let Some(it) = self.iters.get_mut(i) else {
                continue;
            };
            let poll = match call {
                Call::ResetAdvance => {
                    it.rewind();
                    it.poll_step_forward(mem)
                }
                Call::Seek => {
                    let Some(motion) = &self.motion else {
                        self.pos = Position::Failed(internal("a merge seek has no key"));
                        return Ok(());
                    };
                    it.poll_seek_ge(mem, &motion.key)
                }
                Call::SeekLast => it.poll_seek_last(mem),
                Call::Advance => it.poll_step_forward(mem),
                Call::Prev => it.poll_step_back(mem),
            };
            if let Err(need) = poll {
                self.waiting = Some(i);
                return Err(need);
            }
        }
        match self.motion.take() {
            Some(motion) => {
                let stepped = match motion.kind {
                    Kind::Step { ix, .. } => Some(ix),
                    _ => None,
                };
                self.settle(motion.settle_dir, stepped);
            }
            None => self.pos = Position::Failed(internal("a merge finished without a job")),
        }
        Ok(())
    }

    fn start(&mut self, motion: Motion, mem: Option<&Memtables>) -> Polled {
        self.motion = Some(motion);
        self.waiting = None;
        self.run(mem)
    }

    /// The data block the merge just entered, if all its entries come before any other child's next
    /// entry.
    pub(super) fn clear_block_start(&self) -> Option<BlockStart> {
        let Position::At(ix, Direction::Forward) = self.pos else {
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
                    .is_none_or(|key| self.cmp.compare(key, &start.last_key) == Ordering::Greater)
        });
        clear.then_some(start)
    }

    fn current_key(&self, ix: usize) -> Option<Vec<u8>> {
        self.iters
            .get(ix)
            .and_then(|it| it.key())
            .map(<[u8]>::to_vec)
    }

    fn turn(&mut self, ix: usize, dir: Direction) -> Option<Motion> {
        let Some(key) = self.current_key(ix) else {
            self.pos = Position::Failed(internal("the merge is on a child without a key"));
            return None;
        };
        Some(Motion::new(Kind::Turn { current: ix, dir }, key, dir))
    }
}

impl MergingIter {
    pub(super) fn advance_in(&mut self, mem: Option<&Memtables>) -> Polled {
        self.motion = None;
        self.waiting = None;
        let motion = match self.pos {
            Position::BeforeFirst => Motion::new(Kind::Reset, Vec::new(), Direction::Forward),
            Position::At(ix, Direction::Forward) => Motion::new(
                Kind::Step {
                    ix,
                    dir: Direction::Forward,
                },
                Vec::new(),
                Direction::Forward,
            ),
            Position::At(ix, Direction::Backward) => match self.turn(ix, Direction::Forward) {
                Some(motion) => motion,
                None => return Ok(()),
            },
            Position::Exhausted | Position::Failed(_) => return Ok(()),
        };
        self.start(motion, mem)
    }

    pub(super) fn seek_in(&mut self, mem: Option<&Memtables>, key: &[u8]) -> Polled {
        self.motion = None;
        self.waiting = None;
        if let Position::Failed(_) = self.pos {
            return Ok(());
        }
        self.start(
            Motion::new(Kind::Seek, key.to_vec(), Direction::Forward),
            mem,
        )
    }

    pub(super) fn prev_in(&mut self, mem: Option<&Memtables>) -> Polled {
        self.motion = None;
        self.waiting = None;
        let motion = match self.pos {
            Position::At(ix, Direction::Forward) => match self.turn(ix, Direction::Backward) {
                Some(motion) => motion,
                None => return Ok(()),
            },
            Position::At(ix, Direction::Backward) => Motion::new(
                Kind::Step {
                    ix,
                    dir: Direction::Backward,
                },
                Vec::new(),
                Direction::Backward,
            ),
            _ => return Ok(()),
        };
        self.start(motion, mem)
    }

    pub(super) fn seek_to_last_in(&mut self, mem: Option<&Memtables>) -> Polled {
        self.motion = None;
        self.waiting = None;
        if let Position::Failed(_) = self.pos {
            return Ok(());
        }
        self.start(
            Motion::new(Kind::SeekLast, Vec::new(), Direction::Backward),
            mem,
        )
    }

    pub(super) fn supply_in(
        &mut self,
        mem: Option<&Memtables>,
        supplied: Result<Supplied>,
    ) -> Polled {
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

impl EntryCursor for MergingIter {
    fn is_valid(&self) -> bool {
        matches!(self.pos, Position::At(..))
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match self.pos {
            Position::At(ix, _) => self.iters.get(ix)?.entry(),
            _ => None,
        }
    }

    fn rewind(&mut self) {
        self.motion = None;
        self.waiting = None;
        if let Position::Failed(_) = self.pos {
            return;
        }
        for it in &mut self.iters {
            it.rewind();
        }
        self.pos = Position::BeforeFirst;
    }

    fn failure(&self) -> Result<()> {
        match &self.pos {
            Position::Failed(e) => Err(e.clone()),
            _ => self.iters.iter().try_for_each(Child::failure),
        }
    }
}

impl PollCursor for MergingIter {
    fn poll_step_forward(&mut self) -> Polled {
        self.advance_in(None)
    }

    fn poll_seek_ge(&mut self, key: &[u8]) -> Polled {
        self.seek_in(None, key)
    }

    fn poll_step_back(&mut self) -> Polled {
        self.prev_in(None)
    }

    fn poll_seek_last(&mut self) -> Polled {
        self.seek_to_last_in(None)
    }

    fn supply(&mut self, supplied: Result<Supplied>) -> Polled {
        self.supply_in(None, supplied)
    }
}

fn internal(what: &str) -> Error {
    Error::new(ErrorKind::Internal, what)
}

#[cfg(test)]
mod tests;
