use crate::cursor::Page;
use crate::engine::core::{IterStep, MAX_STEP_ENTRIES, OpId, Response};
use crate::engine::memtables::Memtables;
use crate::engine::merging_iter::MergingIter;
use crate::engine::sampler::ReadSampler;
use crate::engine::sansio::{Poll, PollIterator, Supplied};
use crate::options::{Options, ReadOptions};
use crate::util::cmp::Comparator;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::iterator::LdbIterator;
use crate::util::key_types::{
    InternalKey, InternalKeyBuf, LookupKey, UserKey, UserKeyBuf, ValueType,
};
use crate::util::types::SequenceNumber;
use crate::versions::files::{FileMetaData, FileMetaHandle};
use crate::versions::level::Level;
use crate::versions::level_iter::{new_level_iter, new_version_level_iter};
use crate::versions::version::Version;

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::mem;
use std::ops::{Bound, Range};
use std::sync::Arc;

enum State {
    BeforeFirst,
    Forward,
    Reverse { key: UserKeyBuf, val: Vec<u8> },
    Exhausted,
    Stopped(Error),
}

enum Mode {
    Idle,
    Forward {
        skipping: bool,
    },
    Backward {
        key: UserKeyBuf,
        val: Vec<u8>,
        value_type: ValueType,
    },
    BeforeKey {
        key: UserKeyBuf,
    },
    BelowUpper {
        key: UserKeyBuf,
    },
    PastUpper {
        key: UserKeyBuf,
    },
}

enum Move {
    Advance,
    Prev,
    Seek(Vec<u8>),
    First,
    Last,
}

struct Batch {
    page: Page,
    max_entries: usize,
    max_bytes: usize,
    forward: bool,
}

pub(super) enum Stepped {
    Done(Result<Response>),
    More(Poll),
}

pub(super) struct EngineIter {
    cmp: Comparator,
    iter: MergingIter,
    seq: SequenceNumber,
    pinned: Vec<u64>,
    _version: Arc<Version>,
    sampler: ReadSampler,
    samples: Vec<InternalKeyBuf>,
    state: State,
    skip: UserKeyBuf,
    mode: Mode,
    pub(super) in_flight: Option<OpId>,
    pub(super) queued: VecDeque<(OpId, IterStep)>,
    pub(super) read: ReadOptions,
    batch: Option<Batch>,
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    budget: usize,
    yielded: bool,
}

pub(super) const EXAMINE_BUDGET: usize = 1024;

fn within_lower(cmp: &Comparator, lower: &Bound<Vec<u8>>, key: &[u8]) -> bool {
    match lower {
        Bound::Included(lower) => cmp.cmp(key, lower) != Ordering::Less,
        Bound::Excluded(lower) => cmp.cmp(key, lower) == Ordering::Greater,
        Bound::Unbounded => true,
    }
}

fn within_upper(cmp: &Comparator, upper: &Bound<Vec<u8>>, key: &[u8]) -> bool {
    match upper {
        Bound::Included(upper) => cmp.cmp(key, upper) != Ordering::Greater,
        Bound::Excluded(upper) => cmp.cmp(key, upper) == Ordering::Less,
        Bound::Unbounded => true,
    }
}

pub(super) fn overlapping_range(
    cmp: &Comparator,
    files: &[FileMetaHandle],
    lower: &Bound<Vec<u8>>,
    upper: &Bound<Vec<u8>>,
) -> Range<usize> {
    let start = files.partition_point(|file| {
        !within_lower(cmp, lower, file.largest.as_key().user_key().as_bytes())
    });
    let end = files.partition_point(|file| {
        within_upper(cmp, upper, file.smallest.as_key().user_key().as_bytes())
    });
    start..end.max(start)
}

impl EngineIter {
    pub(super) fn new(
        opt: &Options,
        memtables: [Option<u64>; 2],
        version: Arc<Version>,
        seq: SequenceNumber,
        seed: u64,
        (lower, upper): (Bound<Vec<u8>>, Bound<Vec<u8>>),
        read: ReadOptions,
    ) -> EngineIter {
        let overlaps = |file: &FileMetaData| {
            let largest = file.largest.as_key().user_key();
            let smallest = file.smallest.as_key().user_key();
            within_lower(&opt.cmp, &lower, largest.as_bytes())
                && within_upper(&opt.cmp, &upper, smallest.as_bytes())
        };
        let mut children: Vec<Box<dyn PollIterator + Send + Sync>> = Vec::new();
        let pinned: Vec<u64> = memtables.into_iter().flatten().collect();
        for (level, files) in version.files.iter_levels() {
            if level == Level::ZERO {
                for file in files.iter().filter(|file| overlaps(file)) {
                    children.push(Box::new(new_level_iter(
                        vec![file.clone()],
                        opt.cmp.clone(),
                    )));
                }
                continue;
            }
            let range = overlapping_range(&opt.cmp, files, &lower, &upper);
            if !range.is_empty() {
                children.push(Box::new(new_version_level_iter(
                    version.clone(),
                    level,
                    range,
                    opt.cmp.clone(),
                )));
            }
        }
        let internal = Comparator::internal(opt.cmp.clone());
        EngineIter {
            cmp: opt.cmp.clone(),
            iter: MergingIter::with_memtables(internal, &pinned, children),
            seq,
            pinned,
            _version: version,
            sampler: ReadSampler::new(seed),
            samples: Vec::new(),
            state: State::BeforeFirst,
            skip: UserKeyBuf::default(),
            mode: Mode::Idle,
            in_flight: None,
            queued: VecDeque::new(),
            read,
            batch: None,
            lower,
            upper,
            budget: EXAMINE_BUDGET,
            yielded: false,
        }
    }

    pub(super) fn refill(&mut self) {
        self.budget = EXAMINE_BUDGET;
    }

    pub(super) fn take_yield(&mut self) -> bool {
        mem::take(&mut self.yielded)
    }

    pub(super) fn resume(&mut self, mem: &Memtables) -> Poll {
        self.refill();
        self.pump(mem)
    }

    pub(super) fn pinned(&self) -> &[u64] {
        &self.pinned
    }

    pub(super) fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        match &self.state {
            State::Forward => {
                let (key, val) = self.iter.current_entry()?;
                Some((InternalKey::from_bytes(key).user_key().as_bytes(), val))
            }
            State::Reverse { key, val } => Some((key.as_key().as_bytes(), val)),
            _ => None,
        }
    }

    pub(super) fn begin_batch(
        &mut self,
        max_entries: usize,
        max_bytes: usize,
        forward: bool,
        mem: &Memtables,
    ) -> Poll {
        self.batch = Some(Batch {
            page: Page::new(),
            max_entries: max_entries.clamp(1, MAX_STEP_ENTRIES),
            max_bytes,
            forward,
        });
        if forward {
            self.poll_next(mem)
        } else {
            self.poll_prev(mem)
        }
    }

    pub(super) fn begin_single(&mut self, forward: bool, mem: &Memtables) -> Poll {
        self.batch = None;
        if forward {
            self.poll_next(mem)
        } else {
            self.poll_prev(mem)
        }
    }

    pub(super) fn stop_with(&mut self, e: Error) {
        self.batch = None;
        self.state = State::Stopped(e);
    }

    pub(super) fn stepped(&mut self, mem: &Memtables) -> Stepped {
        if let Err(e) = self.status() {
            self.batch = None;
            return Stepped::Done(Err(e));
        }
        let Some(mut batch) = self.batch.take() else {
            let entry = self.current_entry().map(|(k, v)| (k.to_vec(), v.to_vec()));
            return Stepped::Done(Ok(Response::Entry(entry)));
        };
        let Some((key, value)) = self.current_entry() else {
            batch.page.exhausted = true;
            return Stepped::Done(Ok(Response::Entries(batch.page)));
        };
        batch.page.push(key, value);
        if batch.page.len() >= batch.max_entries || batch.page.byte_len() >= batch.max_bytes {
            return Stepped::Done(Ok(Response::Entries(batch.page)));
        }
        let forward = batch.forward;
        self.batch = Some(batch);
        Stepped::More(if forward {
            self.poll_next(mem)
        } else {
            self.poll_prev(mem)
        })
    }

    pub(super) fn status(&self) -> Result<()> {
        match &self.state {
            State::Stopped(e) => Err(e.clone()),
            _ => Ok(()),
        }
    }

    pub(super) fn take_samples(&mut self) -> Vec<InternalKeyBuf> {
        mem::take(&mut self.samples)
    }

    fn below_upper(&self, user_key: &[u8]) -> bool {
        within_upper(&self.cmp, &self.upper, user_key)
    }

    fn at_or_above_lower(&self, user_key: &[u8]) -> bool {
        within_lower(&self.cmp, &self.lower, user_key)
    }

    fn first_move(&self) -> Move {
        match &self.lower {
            Bound::Included(lower) | Bound::Excluded(lower) => Move::Seek(
                LookupKey::new(lower.as_slice(), self.seq)
                    .internal_key()
                    .as_bytes()
                    .to_vec(),
            ),
            Bound::Unbounded => Move::First,
        }
    }

    fn stopped(&self) -> bool {
        matches!(self.state, State::Stopped(_))
    }

    fn ran_out(&self) -> State {
        match self.iter.status() {
            Ok(()) => State::Exhausted,
            Err(e) => State::Stopped(e),
        }
    }

    fn do_move(&mut self, mv: Move, mem: &Memtables) -> Poll {
        match mv {
            Move::Advance => self.iter.advance_in(mem),
            Move::Prev => self.iter.prev_in(mem),
            Move::Seek(key) => self.iter.seek_in(mem, &key),
            Move::First => {
                self.iter.reset();
                self.iter.advance_in(mem)
            }
            Move::Last => self.iter.seek_to_last_in(mem),
        }
    }

    fn start(&mut self, mode: Mode, first: Option<Move>, mem: &Memtables) -> Poll {
        self.mode = mode;
        if let Some(mv) = first {
            self.do_move(mv, mem)?;
        }
        self.pump(mem)
    }

    pub(super) fn poll_seek(&mut self, to: &[u8], mem: &Memtables) -> Poll {
        if self.stopped() {
            return Ok(());
        }
        let to = match &self.lower {
            Bound::Included(lower) | Bound::Excluded(lower) if !self.at_or_above_lower(to) => {
                lower.as_slice()
            }
            _ => to,
        };
        let target = LookupKey::new(to, self.seq)
            .internal_key()
            .as_bytes()
            .to_vec();
        self.start(
            Mode::Forward { skipping: false },
            Some(Move::Seek(target)),
            mem,
        )
    }

    pub(super) fn poll_seek_first(&mut self, mem: &Memtables) -> Poll {
        if self.stopped() {
            return Ok(());
        }
        let first = self.first_move();
        self.start(Mode::Forward { skipping: false }, Some(first), mem)
    }

    pub(super) fn poll_seek_last(&mut self, mem: &Memtables) -> Poll {
        if self.stopped() {
            return Ok(());
        }
        if let Bound::Included(upper) | Bound::Excluded(upper) = &self.upper {
            let target = LookupKey::new(upper.as_slice(), SequenceNumber::MAX)
                .internal_key()
                .as_bytes()
                .to_vec();
            let mut key = UserKeyBuf::default();
            key.assign(UserKey::from(upper.as_slice()));
            let mode = if matches!(self.upper, Bound::Included(_)) {
                Mode::PastUpper { key }
            } else {
                Mode::BelowUpper { key }
            };
            return self.start(mode, Some(Move::Seek(target)), mem);
        }
        let key = mem::take(&mut self.skip);
        self.start(
            Mode::Backward {
                key,
                val: Vec::new(),
                value_type: ValueType::TypeDeletion,
            },
            Some(Move::Last),
            mem,
        )
    }

    pub(super) fn poll_next(&mut self, mem: &Memtables) -> Poll {
        match mem::replace(&mut self.state, State::Exhausted) {
            State::BeforeFirst => {
                let first = self.first_move();
                self.start(Mode::Forward { skipping: false }, Some(first), mem)
            }
            State::Forward => {
                let Some(key) = self.iter.key() else {
                    self.state = State::Stopped(lost_position());
                    return Ok(());
                };
                self.skip.assign(InternalKey::from_bytes(key).user_key());
                self.start(Mode::Forward { skipping: true }, Some(Move::Advance), mem)
            }
            State::Reverse { key, .. } => {
                self.skip = key;
                let first = if self.iter.valid() {
                    Move::Advance
                } else {
                    self.first_move()
                };
                self.start(Mode::Forward { skipping: true }, Some(first), mem)
            }
            state @ (State::Exhausted | State::Stopped(_)) => {
                self.state = state;
                Ok(())
            }
        }
    }

    pub(super) fn poll_prev(&mut self, mem: &Memtables) -> Poll {
        match mem::replace(&mut self.state, State::Exhausted) {
            State::Forward => {
                let Some(current) = self.iter.key() else {
                    self.state = State::Stopped(lost_position());
                    return Ok(());
                };
                let mut key = mem::take(&mut self.skip);
                key.assign(InternalKey::from_bytes(current).user_key());
                self.start(Mode::BeforeKey { key }, Some(Move::Prev), mem)
            }
            State::Reverse { key, val } => self.start(
                Mode::Backward {
                    key,
                    val,
                    value_type: ValueType::TypeDeletion,
                },
                None,
                mem,
            ),
            state => {
                self.state = state;
                Ok(())
            }
        }
    }

    pub(super) fn supply(&mut self, supplied: Result<Supplied>, mem: &Memtables) -> Poll {
        self.iter.supply_in(mem, supplied)?;
        self.pump(mem)
    }

    fn pump(&mut self, mem: &Memtables) -> Poll {
        loop {
            if !matches!(self.mode, Mode::Idle) {
                if self.budget == 0 {
                    self.yielded = true;
                    return Ok(());
                }
                self.budget -= 1;
            }
            match mem::replace(&mut self.mode, Mode::Idle) {
                Mode::Idle => return Ok(()),
                Mode::Forward { skipping } => {
                    if !self.scan_forward_step(skipping) {
                        return Ok(());
                    }
                    self.do_move(Move::Advance, mem)?;
                }
                Mode::Backward {
                    key,
                    val,
                    value_type,
                } => {
                    if !self.scan_backward_step(key, val, value_type) {
                        return Ok(());
                    }
                    self.do_move(Move::Prev, mem)?;
                }
                Mode::BelowUpper { key } => {
                    if self.iter.valid() {
                        self.mode = Mode::BeforeKey { key };
                        self.do_move(Move::Prev, mem)?;
                    } else {
                        self.mode = Mode::Backward {
                            key: mem::take(&mut self.skip),
                            val: Vec::new(),
                            value_type: ValueType::TypeDeletion,
                        };
                        self.do_move(Move::Last, mem)?;
                    }
                }
                Mode::PastUpper { mut key } => {
                    let Some(current) = self.iter.key() else {
                        self.mode = Mode::Backward {
                            key: mem::take(&mut self.skip),
                            val: Vec::new(),
                            value_type: ValueType::TypeDeletion,
                        };
                        self.do_move(Move::Last, mem)?;
                        continue;
                    };
                    let current = InternalKey::from_bytes(current).user_key();
                    if self.cmp.cmp(current.as_bytes(), key.as_key().as_bytes()) == Ordering::Equal
                    {
                        self.mode = Mode::PastUpper { key };
                        self.do_move(Move::Advance, mem)?;
                    } else {
                        key.assign(current);
                        self.mode = Mode::BeforeKey { key };
                        self.do_move(Move::Prev, mem)?;
                    }
                }
                Mode::BeforeKey { key } => {
                    let Some(prev) = self.iter.key() else {
                        self.state = self.ran_out();
                        return Ok(());
                    };
                    let prev = InternalKey::from_bytes(prev).user_key();
                    if self.cmp.cmp(prev.as_bytes(), key.as_key().as_bytes()) == Ordering::Less {
                        self.mode = Mode::Backward {
                            key,
                            val: Vec::new(),
                            value_type: ValueType::TypeDeletion,
                        };
                    } else {
                        self.mode = Mode::BeforeKey { key };
                        self.do_move(Move::Prev, mem)?;
                    }
                }
            }
        }
    }

    fn scan_forward_step(&mut self, mut skipping: bool) -> bool {
        let Some((key, val)) = self.iter.current_entry() else {
            self.state = self.ran_out();
            return false;
        };
        let key = InternalKey::from_bytes(key);
        let len = key.len() + val.len();
        if self.sampler.charge(len) {
            self.samples.push(key.to_owned());
        }
        let entry = match key.parse() {
            Ok(entry) => entry,
            Err(e) => {
                self.state = State::Stopped(e);
                return false;
            }
        };
        if !self.at_or_above_lower(entry.user_key.as_bytes()) {
            self.mode = Mode::Forward { skipping };
            return true;
        }
        if !self.below_upper(entry.user_key.as_bytes()) {
            self.state = State::Exhausted;
            return false;
        }
        if entry.seq <= self.seq {
            match entry.value_type {
                ValueType::TypeDeletion => {
                    self.skip.assign(entry.user_key);
                    skipping = true;
                }
                ValueType::TypeValue => {
                    let hidden = skipping
                        && self
                            .cmp
                            .cmp(entry.user_key.as_bytes(), self.skip.as_key().as_bytes())
                            <= Ordering::Equal;
                    if !hidden {
                        self.state = State::Forward;
                        return false;
                    }
                }
            }
        }
        self.mode = Mode::Forward { skipping };
        true
    }

    fn scan_backward_step(
        &mut self,
        mut key: UserKeyBuf,
        mut val: Vec<u8>,
        mut value_type: ValueType,
    ) -> bool {
        let Some((ikey, ival)) = self.iter.current_entry() else {
            self.finish_backward(key, val, value_type);
            return false;
        };
        let ikey = InternalKey::from_bytes(ikey);
        let len = ikey.len() + ival.len();
        if self.sampler.charge(len) {
            self.samples.push(ikey.to_owned());
        }
        let entry = match ikey.parse() {
            Ok(entry) => entry,
            Err(e) => {
                self.state = State::Stopped(e);
                return false;
            }
        };
        if !self.at_or_above_lower(entry.user_key.as_bytes()) {
            self.finish_backward(key, val, value_type);
            return false;
        }
        if entry.seq <= self.seq {
            if value_type != ValueType::TypeDeletion
                && self
                    .cmp
                    .cmp(entry.user_key.as_bytes(), key.as_key().as_bytes())
                    == Ordering::Less
            {
                self.finish_backward(key, val, value_type);
                return false;
            }
            value_type = entry.value_type;
            if value_type == ValueType::TypeDeletion {
                key.clear();
                val.clear();
            } else {
                key.assign(entry.user_key);
                val.clear();
                val.extend_from_slice(ival);
            }
        }
        self.mode = Mode::Backward {
            key,
            val,
            value_type,
        };
        true
    }

    fn finish_backward(&mut self, key: UserKeyBuf, val: Vec<u8>, value_type: ValueType) {
        self.state = if !self.iter.valid() && self.iter.status().is_err() {
            self.ran_out()
        } else if value_type == ValueType::TypeDeletion {
            State::Exhausted
        } else {
            State::Reverse { key, val }
        };
    }
}

fn lost_position() -> Error {
    Error::new(
        ErrorKind::Internal,
        "the iterator lost its position after an interrupted step",
    )
}

#[cfg(test)]
mod tests;
