use crate::cursor::Page;
use crate::engine::core::{MAX_STEP_ENTRIES, OpId, Response};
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
use crate::versions::files::FileMetaData;
use crate::versions::level::Level;
use crate::versions::level_iter::new_level_iter;
use crate::versions::version::Version;

use std::cmp::Ordering;
use std::mem;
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
    pub(super) read: ReadOptions,
    batch: Option<Batch>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

impl EngineIter {
    pub(super) fn new(
        opt: &Options,
        memtables: [Option<u64>; 2],
        version: Arc<Version>,
        seq: SequenceNumber,
        seed: u64,
        (lower, upper): (Option<Vec<u8>>, Option<Vec<u8>>),
        read: ReadOptions,
    ) -> EngineIter {
        let overlaps = |file: &FileMetaData| {
            let below = lower.as_ref().is_some_and(|lower| {
                opt.cmp
                    .cmp(file.largest.as_key().user_key().as_bytes(), lower)
                    == Ordering::Less
            });
            let above = upper.as_ref().is_some_and(|upper| {
                opt.cmp
                    .cmp(file.smallest.as_key().user_key().as_bytes(), upper)
                    != Ordering::Less
            });
            !below && !above
        };
        let mut children: Vec<Box<dyn PollIterator + Send + Sync>> = Vec::new();
        let pinned: Vec<u64> = memtables.into_iter().flatten().collect();
        for (level, files) in version.files.iter_levels() {
            let files: Vec<_> = files.iter().filter(|file| overlaps(file)).collect();
            if files.is_empty() {
                continue;
            }
            if level == Level::ZERO {
                for file in files {
                    children.push(Box::new(new_level_iter(
                        vec![file.clone()],
                        opt.cmp.clone(),
                    )));
                }
            } else {
                let files = files.into_iter().cloned().collect();
                children.push(Box::new(new_level_iter(files, opt.cmp.clone())));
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
            read,
            batch: None,
            lower,
            upper,
        }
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
        self.upper
            .as_ref()
            .is_none_or(|upper| self.cmp.cmp(user_key, upper) == Ordering::Less)
    }

    fn at_or_above_lower(&self, user_key: &[u8]) -> bool {
        self.lower
            .as_ref()
            .is_none_or(|lower| self.cmp.cmp(user_key, lower) != Ordering::Less)
    }

    fn first_move(&self) -> Move {
        match &self.lower {
            Some(lower) => Move::Seek(
                LookupKey::new(lower.as_slice(), self.seq)
                    .internal_key()
                    .as_bytes()
                    .to_vec(),
            ),
            None => Move::First,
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
            Some(lower) if !self.at_or_above_lower(to) => lower.as_slice(),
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
        if let Some(upper) = &self.upper {
            let target = LookupKey::new(upper.as_slice(), SequenceNumber::MAX)
                .internal_key()
                .as_bytes()
                .to_vec();
            let mut key = UserKeyBuf::default();
            key.assign(UserKey::from(upper.as_slice()));
            return self.start(Mode::BelowUpper { key }, Some(Move::Seek(target)), mem);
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
mod tests {
    use crate::engine::core::{Engine, IterId, IterStep, Request, Response};
    use crate::engine::driver::{MemHost, call, get, open, opts};
    use crate::engine::write_batch::WriteBatch;
    use crate::options::Options;
    use crate::util::error::Result;
    use std::collections::BTreeMap;

    type Entry = (Vec<u8>, Vec<u8>);

    fn small_buffer() -> Options {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        opt
    }

    fn key(i: usize) -> Vec<u8> {
        format!("key{i:05}").into_bytes()
    }

    fn step(
        driver: &mut MemHost,
        engine: &mut Engine,
        id: IterId,
        step: IterStep,
    ) -> Result<Option<Entry>> {
        match call(driver, engine, 90_000, Request::Iter { id, step })? {
            Response::Entry(entry) => Ok(entry),
            Response::Entries(page) => Ok(page.into_entries().next()),
            other => panic!("unexpected {other:?}"),
        }
    }

    fn new_iter(driver: &mut MemHost, engine: &mut Engine) -> IterId {
        new_bounded_iter(driver, engine, None, None)
    }

    fn new_bounded_iter(
        driver: &mut MemHost,
        engine: &mut Engine,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
    ) -> IterId {
        match call(
            driver,
            engine,
            91_000,
            Request::NewIterator {
                lower,
                upper,
                snapshot: None,
                options: crate::ReadOptions::default(),
            },
        )
        .unwrap()
        {
            Response::Iterator(id) => id,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn write(driver: &mut MemHost, engine: &mut Engine, id: u64, ops: &[(usize, Option<u8>)]) {
        let mut batch = WriteBatch::new();
        for (i, value) in ops {
            match value {
                Some(byte) => batch.put(&key(*i), &[*byte; 40]),
                None => batch.delete(&key(*i)),
            }
        }
        call(driver, engine, id, Request::Write { batch, sync: false }).unwrap();
    }

    fn populate(driver: &mut MemHost, engine: &mut Engine) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut model = BTreeMap::new();
        let mut state = 11_u32;
        for round in 0..400_u64 {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let i = usize::try_from((state >> 8) % 120).unwrap();
            let delete = (state >> 4).is_multiple_of(5);
            let byte = b'a' + u8::try_from(round % 26).unwrap();
            if delete {
                write(driver, engine, round, &[(i, None)]);
                model.remove(&key(i));
            } else {
                write(driver, engine, round, &[(i, Some(byte))]);
                model.insert(key(i), vec![byte; 40]);
            }
        }
        model
    }

    fn scan_forward(driver: &mut MemHost, engine: &mut Engine, id: IterId) -> Vec<Entry> {
        let mut out = Vec::new();
        let mut next = step(driver, engine, id, IterStep::SeekFirst).unwrap();
        while let Some(entry) = next {
            out.push(entry);
            next = step(
                driver,
                engine,
                id,
                IterStep::Next {
                    max_entries: 1,
                    max_bytes: 1,
                },
            )
            .unwrap();
        }
        out
    }

    fn scan_backward(driver: &mut MemHost, engine: &mut Engine, id: IterId) -> Vec<Entry> {
        let mut out = Vec::new();
        let mut next = step(driver, engine, id, IterStep::SeekLast).unwrap();
        while let Some(entry) = next {
            out.push(entry);
            next = step(
                driver,
                engine,
                id,
                IterStep::Prev {
                    max_entries: 1,
                    max_bytes: 1,
                },
            )
            .unwrap();
        }
        out.reverse();
        out
    }

    #[test]
    fn test_iterator_matches_a_model_across_memtables_and_tables() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = populate(&mut driver, &mut engine);
        assert!(engine.level_file_count() >= 1);
        let expected: Vec<_> = model.into_iter().collect();

        let id = new_iter(&mut driver, &mut engine);
        assert_eq!(scan_forward(&mut driver, &mut engine, id), expected);
        assert_eq!(scan_backward(&mut driver, &mut engine, id), expected);
    }

    #[test]
    fn test_iterator_over_cold_caches_after_a_reopen_matches_the_model() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = populate(&mut driver, &mut engine);
        drop(engine);
        driver.locked = false;
        let mut engine = open(&mut driver, small_buffer());
        let expected: Vec<_> = model.into_iter().collect();
        let id = new_iter(&mut driver, &mut engine);
        assert_eq!(scan_forward(&mut driver, &mut engine, id), expected);
        assert_eq!(scan_backward(&mut driver, &mut engine, id), expected);
    }

    #[test]
    fn test_iterator_seek_and_direction_changes() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = populate(&mut driver, &mut engine);
        let keys: Vec<Vec<u8>> = model.keys().cloned().collect();
        let id = new_iter(&mut driver, &mut engine);

        let target = key(57);
        let at = keys.iter().position(|k| *k >= target).unwrap();
        let found = step(&mut driver, &mut engine, id, IterStep::Seek(target)).unwrap();
        assert_eq!(found.map(|(k, _)| k), Some(keys[at].clone()));
        let next = step(
            &mut driver,
            &mut engine,
            id,
            IterStep::Next {
                max_entries: 1,
                max_bytes: 1,
            },
        )
        .unwrap();
        assert_eq!(next.map(|(k, _)| k), Some(keys[at + 1].clone()));
        let back = step(
            &mut driver,
            &mut engine,
            id,
            IterStep::Prev {
                max_entries: 1,
                max_bytes: 1,
            },
        )
        .unwrap();
        assert_eq!(back.map(|(k, _)| k), Some(keys[at].clone()));
        let before = step(
            &mut driver,
            &mut engine,
            id,
            IterStep::Prev {
                max_entries: 1,
                max_bytes: 1,
            },
        )
        .unwrap();
        assert_eq!(before.map(|(k, _)| k), Some(keys[at - 1].clone()));
        let past = step(
            &mut driver,
            &mut engine,
            id,
            IterStep::Seek(b"zzz".to_vec()),
        )
        .unwrap();
        assert_eq!(past, None);
    }

    fn page(
        driver: &mut MemHost,
        engine: &mut Engine,
        id: IterId,
        forward: bool,
        max_entries: usize,
        max_bytes: usize,
    ) -> (Vec<Entry>, bool) {
        let step = if forward {
            IterStep::Next {
                max_entries,
                max_bytes,
            }
        } else {
            IterStep::Prev {
                max_entries,
                max_bytes,
            }
        };
        match call(driver, engine, 92_000, Request::Iter { id, step }).unwrap() {
            Response::Entries(page) => {
                let exhausted = page.exhausted;
                (page.into_entries().collect(), exhausted)
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    fn paged_scan(
        driver: &mut MemHost,
        engine: &mut Engine,
        id: IterId,
        forward: bool,
        max_entries: usize,
        max_bytes: usize,
    ) -> Vec<Entry> {
        let first = if forward {
            IterStep::SeekFirst
        } else {
            IterStep::SeekLast
        };
        let mut out: Vec<Entry> = step(driver, engine, id, first)
            .unwrap()
            .into_iter()
            .collect();
        loop {
            let (entries, exhausted) = page(driver, engine, id, forward, max_entries, max_bytes);
            assert!(entries.len() <= max_entries.max(1));
            assert!(!entries.is_empty() || exhausted);
            out.extend(entries);
            if exhausted {
                break;
            }
        }
        if !forward {
            out.reverse();
        }
        out
    }

    #[test]
    fn test_batched_steps_match_single_steps_in_both_directions() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = populate(&mut driver, &mut engine);
        assert!(engine.level_file_count() >= 1);
        let expected: Vec<_> = model.into_iter().collect();

        for (max_entries, max_bytes) in [(1, 0), (2, usize::MAX), (7, usize::MAX), (1000, 300)] {
            for forward in [true, false] {
                let id = new_iter(&mut driver, &mut engine);
                let scanned = paged_scan(
                    &mut driver,
                    &mut engine,
                    id,
                    forward,
                    max_entries,
                    max_bytes,
                );
                assert_eq!(scanned, expected, "{max_entries} {max_bytes} {forward}");
            }
        }
    }

    #[test]
    fn test_a_batch_stops_at_max_bytes_and_leaves_the_iterator_on_its_last_entry() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = populate(&mut driver, &mut engine);
        let keys: Vec<Vec<u8>> = model.keys().cloned().collect();
        let id = new_iter(&mut driver, &mut engine);
        step(&mut driver, &mut engine, id, IterStep::SeekFirst).unwrap();
        let (entries, exhausted) = page(&mut driver, &mut engine, id, true, 1000, 100);
        assert!(!exhausted);
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].0, keys[1]);
        let back = step(
            &mut driver,
            &mut engine,
            id,
            IterStep::Prev {
                max_entries: 1,
                max_bytes: 1,
            },
        )
        .unwrap();
        assert_eq!(back.map(|(k, _)| k), Some(keys[2].clone()));
        let (more, _) = page(&mut driver, &mut engine, id, true, 3, usize::MAX);
        assert_eq!(more[0].0, keys[3]);
    }

    #[test]
    fn test_a_batch_that_runs_out_reports_it_and_stays_exhausted() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        write(
            &mut driver,
            &mut engine,
            1,
            &[(1, Some(b'a')), (2, Some(b'b'))],
        );
        let id = new_iter(&mut driver, &mut engine);
        let (entries, exhausted) = page(&mut driver, &mut engine, id, true, 10, usize::MAX);
        assert_eq!(entries.len(), 2);
        assert!(exhausted);
        let (entries, exhausted) = page(&mut driver, &mut engine, id, true, 10, usize::MAX);
        assert_eq!(entries, Vec::<Entry>::new());
        assert!(exhausted);
        let (entries, exhausted) = page(&mut driver, &mut engine, id, false, 10, usize::MAX);
        assert_eq!(entries, Vec::<Entry>::new());
        assert!(exhausted);
    }

    #[test]
    fn test_bounded_iterators_yield_exactly_the_keys_inside_the_bounds() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = populate(&mut driver, &mut engine);
        assert!(engine.level_file_count() >= 1);
        let bounds = [
            (None, Some(key(40))),
            (Some(key(70)), None),
            (Some(key(30)), Some(key(90))),
            (Some(key(31)), Some(key(32))),
            (Some(b"key00031x".to_vec()), Some(b"key00031y".to_vec())),
            (Some(key(90)), Some(key(30))),
            (Some(key(500)), None),
            (None, Some(b"a".to_vec())),
        ];
        for (lower, upper) in bounds {
            let expected: Vec<_> = model
                .iter()
                .filter(|(k, _)| {
                    lower.as_ref().is_none_or(|l| *k >= l) && upper.as_ref().is_none_or(|u| *k < u)
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            for (max_entries, max_bytes) in [(1, 0), (5, usize::MAX)] {
                for forward in [true, false] {
                    let id =
                        new_bounded_iter(&mut driver, &mut engine, lower.clone(), upper.clone());
                    let scanned = paged_scan(
                        &mut driver,
                        &mut engine,
                        id,
                        forward,
                        max_entries,
                        max_bytes,
                    );
                    assert_eq!(scanned, expected, "{lower:?} {upper:?} {forward}");
                }
            }
            let id = new_bounded_iter(&mut driver, &mut engine, lower.clone(), upper.clone());
            let first = step(&mut driver, &mut engine, id, IterStep::Seek(b"".to_vec())).unwrap();
            assert_eq!(first, expected.first().cloned());
            let id = new_bounded_iter(&mut driver, &mut engine, lower, upper);
            let last = step(
                &mut driver,
                &mut engine,
                id,
                IterStep::Seek(b"zzz".to_vec()),
            )
            .unwrap();
            assert_eq!(last, None);
        }
    }

    #[test]
    fn test_a_bounded_iterator_reads_only_the_tables_that_overlap_its_bounds() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        for i in 0..600 {
            write(&mut driver, &mut engine, i as u64, &[(i, Some(b'v'))]);
        }
        call(&mut driver, &mut engine, 80_000, Request::Flush).unwrap();
        drop(engine);
        driver.locked = false;
        let mut engine = open(&mut driver, small_buffer());
        let tables = driver
            .files
            .keys()
            .filter(|f| matches!(f, crate::engine::io::FileId::Table(_)))
            .count();
        assert!(tables >= 6, "{tables} tables");
        driver.reads.clear();

        let id = new_bounded_iter(&mut driver, &mut engine, Some(key(100)), Some(key(110)));
        let scanned = paged_scan(&mut driver, &mut engine, id, true, 4, usize::MAX);
        assert_eq!(scanned.len(), 10);
        let touched: std::collections::HashSet<_> = driver.reads.iter().map(|(f, _)| *f).collect();
        assert!(touched.len() <= 2, "{touched:?} of {tables} tables");

        driver.reads.clear();
        let id = new_bounded_iter(&mut driver, &mut engine, Some(key(100)), Some(key(110)));
        let scanned = paged_scan(&mut driver, &mut engine, id, false, 4, usize::MAX);
        assert_eq!(scanned.len(), 10);
        let touched: std::collections::HashSet<_> = driver.reads.iter().map(|(f, _)| *f).collect();
        assert!(touched.len() <= 2, "{touched:?} of {tables} tables");
    }

    #[test]
    fn test_snapshot_iterators_and_gets_ignore_later_writes() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        write(
            &mut driver,
            &mut engine,
            1,
            &[(1, Some(b'a')), (2, Some(b'a'))],
        );
        let snapshot = match call(
            &mut driver,
            &mut engine,
            2,
            Request::GetSnapshot {
                options: crate::ReadOptions::default(),
            },
        )
        .unwrap()
        {
            Response::Snapshot(snapshot) => snapshot,
            other => panic!("unexpected {other:?}"),
        };
        write(
            &mut driver,
            &mut engine,
            3,
            &[(1, Some(b'b')), (3, Some(b'b'))],
        );
        for round in 0..200_u64 {
            let at = 50 + usize::try_from(round).unwrap();
            write(&mut driver, &mut engine, 10 + round, &[(at, Some(b'c'))]);
        }

        let request = Request::Get {
            key: key(1),
            snapshot: Some(snapshot),
            options: crate::ReadOptions::default(),
        };
        assert_eq!(
            call(&mut driver, &mut engine, 5, request).unwrap(),
            Response::Value(Some(vec![b'a'; 40]))
        );
        assert_eq!(
            call(&mut driver, &mut engine, 6, get(&key(1))).unwrap(),
            Response::Value(Some(vec![b'b'; 40]))
        );

        let request = Request::NewIterator {
            lower: None,
            upper: None,
            snapshot: Some(snapshot),
            options: crate::ReadOptions::default(),
        };
        let id = match call(&mut driver, &mut engine, 7, request).unwrap() {
            Response::Iterator(id) => id,
            other => panic!("unexpected {other:?}"),
        };
        let seen = scan_forward(&mut driver, &mut engine, id);
        assert_eq!(
            seen,
            vec![(key(1), vec![b'a'; 40]), (key(2), vec![b'a'; 40])]
        );
    }

    #[test]
    fn test_a_foreign_snapshot_is_rejected() {
        let mut first = MemHost::new();
        let mut other = MemHost::new();
        let mut engine = open(&mut first, small_buffer());
        let mut elsewhere = open(&mut other, small_buffer());
        let snapshot = match call(
            &mut other,
            &mut elsewhere,
            1,
            Request::GetSnapshot {
                options: crate::ReadOptions::default(),
            },
        )
        .unwrap()
        {
            Response::Snapshot(snapshot) => snapshot,
            unexpected => panic!("unexpected {unexpected:?}"),
        };
        let request = Request::NewIterator {
            lower: None,
            upper: None,
            snapshot: Some(snapshot),
            options: crate::ReadOptions::default(),
        };
        assert!(call(&mut first, &mut engine, 2, request).is_err());
    }

    #[test]
    fn test_closing_an_iterator_answers_its_step_in_flight() {
        use crate::engine::core::{Input, OpId, Output};
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        populate(&mut driver, &mut engine);
        drop(engine);
        driver.locked = false;
        let mut engine = open(&mut driver, small_buffer());
        let id = new_iter(&mut driver, &mut engine);

        engine.handle(
            std::time::Instant::now(),
            Input::Request(
                OpId(1),
                Request::Iter {
                    id,
                    step: IterStep::SeekFirst,
                },
            ),
        );
        let mut pending = Vec::new();
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(io, request) => pending.push((io, request)),
                Output::Done(OpId(1), _) => panic!("the step finished before the close"),
                _ => {}
            }
        }
        assert!(!pending.is_empty());

        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), Request::CloseIterator(id)),
        );
        let mut answered = Vec::new();
        while let Some(output) = engine.poll() {
            if let Output::Done(op, result) = output {
                answered.push((op, result.is_ok()));
            }
        }
        assert!(answered.contains(&(OpId(1), false)));
        assert!(answered.contains(&(OpId(2), true)));

        for (io, request) in pending {
            let result = driver.execute_for_test(request);
            engine.handle(std::time::Instant::now(), Input::Completed(io, result));
        }
        let late = driver.run(&mut engine);
        assert!(
            late.iter()
                .all(|output| !matches!(output, Output::Done(OpId(1), _)))
        );
    }

    fn close_iter(driver: &mut MemHost, engine: &mut Engine, id: IterId) {
        call(driver, engine, 92_000 + id.0, Request::CloseIterator(id)).unwrap();
    }

    fn new_iter_at(
        driver: &mut MemHost,
        engine: &mut Engine,
        snapshot: Option<crate::Snapshot>,
    ) -> IterId {
        match call(
            driver,
            engine,
            93_000,
            Request::NewIterator {
                lower: None,
                upper: None,
                snapshot,
                options: crate::ReadOptions::default(),
            },
        )
        .unwrap()
        {
            Response::Iterator(id) => id,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn snapshot(driver: &mut MemHost, engine: &mut Engine) -> crate::Snapshot {
        match call(
            driver,
            engine,
            94_000,
            Request::GetSnapshot {
                options: crate::ReadOptions::default(),
            },
        )
        .unwrap()
        {
            Response::Snapshot(snapshot) => snapshot,
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn test_an_iterator_pins_the_memtable_it_reads_until_it_is_closed() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        write(&mut driver, &mut engine, 1, &[(1, Some(1)), (2, Some(2))]);
        assert_eq!(engine.memtable_pins(), (0, 0));
        let id = new_iter(&mut driver, &mut engine);
        assert_eq!(engine.memtable_pins(), (1, 0));
        close_iter(&mut driver, &mut engine, id);
        assert_eq!(engine.memtable_pins(), (0, 0));
    }

    #[test]
    fn test_an_iterator_keeps_a_flushed_memtable_readable_and_releases_it_on_close() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        write(&mut driver, &mut engine, 1, &[(1, Some(1)), (2, Some(2))]);
        let id = new_iter(&mut driver, &mut engine);
        write(&mut driver, &mut engine, 2, &[(3, Some(3))]);
        call(&mut driver, &mut engine, 3, Request::Flush).unwrap();
        assert_eq!(engine.memtable_pins(), (1, 1));
        let seen = scan_forward(&mut driver, &mut engine, id);
        assert_eq!(
            seen.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
            [key(1), key(2)]
        );
        close_iter(&mut driver, &mut engine, id);
        assert_eq!(engine.memtable_pins(), (0, 0));
    }

    #[test]
    fn test_each_of_several_iterators_holds_its_own_pin() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        write(&mut driver, &mut engine, 1, &[(1, Some(1))]);
        let first = new_iter(&mut driver, &mut engine);
        let second = new_iter_at(&mut driver, &mut engine, None);
        assert_eq!(engine.memtable_pins(), (2, 0));
        call(&mut driver, &mut engine, 2, Request::Flush).unwrap();
        assert_eq!(engine.memtable_pins(), (2, 1));
        close_iter(&mut driver, &mut engine, first);
        assert_eq!(engine.memtable_pins(), (1, 1));
        close_iter(&mut driver, &mut engine, second);
        assert_eq!(engine.memtable_pins(), (0, 0));
    }

    #[test]
    fn test_closing_an_iterator_twice_does_not_release_a_pin_it_does_not_hold() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        write(&mut driver, &mut engine, 1, &[(1, Some(1))]);
        let first = new_iter(&mut driver, &mut engine);
        let second = new_iter(&mut driver, &mut engine);
        close_iter(&mut driver, &mut engine, first);
        close_iter(&mut driver, &mut engine, first);
        assert_eq!(engine.memtable_pins(), (1, 0));
        close_iter(&mut driver, &mut engine, second);
        assert_eq!(engine.memtable_pins(), (0, 0));
    }

    #[test]
    fn test_a_released_snapshot_stops_pinning_even_with_an_iterator_open_on_it() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        write(&mut driver, &mut engine, 1, &[(1, Some(1))]);
        assert!(!engine.has_snapshots());
        let held = snapshot(&mut driver, &mut engine);
        assert!(engine.has_snapshots());
        let id = new_iter_at(&mut driver, &mut engine, Some(held));
        call(
            &mut driver,
            &mut engine,
            95_000,
            Request::ReleaseSnapshot(held),
        )
        .unwrap();
        assert!(!engine.has_snapshots());
        close_iter(&mut driver, &mut engine, id);
    }

    #[test]
    fn test_a_snapshot_pins_no_memtable_and_reads_through_a_flush() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        write(&mut driver, &mut engine, 1, &[(1, Some(1))]);
        let held = snapshot(&mut driver, &mut engine);
        write(&mut driver, &mut engine, 2, &[(1, Some(9))]);
        call(&mut driver, &mut engine, 3, Request::Flush).unwrap();
        assert_eq!(engine.memtable_pins(), (0, 0));
        let request = Request::Get {
            key: key(1),
            snapshot: Some(held),
            options: crate::ReadOptions::default(),
        };
        match call(&mut driver, &mut engine, 4, request).unwrap() {
            Response::Value(value) => assert_eq!(value, Some(vec![1; 40])),
            other => panic!("unexpected {other:?}"),
        }
        call(&mut driver, &mut engine, 5, Request::ReleaseSnapshot(held)).unwrap();
        assert!(!engine.has_snapshots());
    }

    fn cold_engine(driver: &mut MemHost) -> Engine {
        let mut engine = open(driver, small_buffer());
        populate(driver, &mut engine);
        drop(engine);
        driver.locked = false;
        open(driver, small_buffer())
    }

    fn fail_step(driver: &mut MemHost, engine: &mut Engine, id: IterId, step: IterStep) -> bool {
        use crate::engine::core::{Input, OpId, Output};
        use crate::versions::filename::ParsedName;
        driver.defer = true;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(7), Request::Iter { id, step }),
        );
        let mut outputs = driver.run(engine);
        let tables = driver.files.clone();
        driver
            .files
            .retain(|name, _| !matches!(name, ParsedName::Table(_)));
        outputs.extend(driver.complete_all_deferred(engine));
        driver.files = tables;
        driver.defer = false;
        outputs
            .iter()
            .any(|output| matches!(output, Output::Done(OpId(7), Err(_))))
    }

    fn next(driver: &mut MemHost, engine: &mut Engine, id: IterId) -> Result<Option<Entry>> {
        step(
            driver,
            engine,
            id,
            IterStep::Next {
                max_entries: 3,
                max_bytes: 1 << 20,
            },
        )
    }

    #[test]
    fn test_a_failed_seek_stops_the_iterator_for_good() {
        let mut driver = MemHost::new();
        let mut engine = cold_engine(&mut driver);
        let id = new_iter(&mut driver, &mut engine);
        assert!(fail_step(&mut driver, &mut engine, id, IterStep::SeekFirst));
        assert!(next(&mut driver, &mut engine, id).is_err());
        assert!(step(&mut driver, &mut engine, id, IterStep::SeekFirst).is_err());
        assert!(next(&mut driver, &mut engine, id).is_err());
    }

    #[test]
    fn test_a_failed_seek_from_a_valid_position_does_not_resume_the_old_one() {
        let mut driver = MemHost::new();
        let mut options = small_buffer();
        options.block_size = 128;
        let mut engine = open(&mut driver, options.clone());
        for i in 0..400 {
            write(&mut driver, &mut engine, i as u64, &[(i, Some(b'v'))]);
        }
        drop(engine);
        driver.locked = false;
        let mut engine = open(&mut driver, options);
        let id = new_iter(&mut driver, &mut engine);
        step(&mut driver, &mut engine, id, IterStep::SeekFirst).unwrap();
        assert!(fail_step(
            &mut driver,
            &mut engine,
            id,
            IterStep::Seek(key(390))
        ));
        assert!(next(&mut driver, &mut engine, id).is_err());
        let backwards = IterStep::Prev {
            max_entries: 3,
            max_bytes: 1 << 20,
        };
        assert!(step(&mut driver, &mut engine, id, backwards).is_err());
    }

    #[test]
    fn test_a_failed_next_is_not_reported_as_the_end() {
        let mut driver = MemHost::new();
        let mut engine = cold_engine(&mut driver);
        let id = new_iter(&mut driver, &mut engine);
        step(&mut driver, &mut engine, id, IterStep::SeekFirst).unwrap();
        let far = IterStep::Next {
            max_entries: 1000,
            max_bytes: 1 << 20,
        };
        assert!(fail_step(&mut driver, &mut engine, id, far));
        for _ in 0..3 {
            assert!(next(&mut driver, &mut engine, id).is_err());
        }
        call(&mut driver, &mut engine, 8, Request::CloseIterator(id)).unwrap();
        assert!(call(&mut driver, &mut engine, 9, get(&key(0))).is_ok());
    }
}
