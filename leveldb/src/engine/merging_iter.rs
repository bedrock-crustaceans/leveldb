use crate::engine::memtable::MemCursor;
use crate::engine::memtables::Memtables;
use crate::engine::sansio::{Poll, PollIterator, Supplied};
use crate::util::cmp::Comparator;
use crate::util::error::{Error, Result};
use crate::util::iterator::LdbIterator;

use std::cmp::Ordering;

/// Where a `MergingIter` is.
enum Position {
    BeforeFirst,
    /// Moving forward: on child `.0`'s entry, the smallest of the children's; the other children
    /// are at their first entry after it.
    Fwd(usize),
    /// Moving backward: on child `.0`'s entry, the largest of the children's; the other children
    /// are at their last entry before it.
    Rev(usize),
    Exhausted,
    /// A child stopped at this error. The merge stops with it: LevelDB's `MergingIterator` reports
    /// it as well but merges on, which presents the other children's entries as if nothing were
    /// missing (including older versions of the keys the failed child would have shadowed).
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
    job: Option<Job>,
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

struct Job {
    kind: Kind,
    key: Vec<u8>,
    child: usize,
    phase: u8,
    settle_forward: bool,
}

impl Job {
    fn new(kind: Kind, key: Vec<u8>, settle_forward: bool) -> Job {
        Job {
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

    /// Constructs a merging iterator over the memtables `memtables` and the children `iters`.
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
            job: None,
            waiting: None,
        }
    }

    /// Positions the merge on the smallest entry of the children (`Fwd`), or on the largest
    /// (`Rev`) unless `forward`, or exhausts it, or stops it if a child has stopped at an error.
    /// Returns whether the merge is on an entry.
    fn settle(&mut self, forward: bool) -> bool {
        // A child stopped at an error is invalid, so only those need asking.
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

    /// Returns the child holding the smallest entry (or the largest, unless `smallest`).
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
        let job = self.job.as_mut()?;
        match job.kind {
            Kind::Reset | Kind::Seek | Kind::SeekLast => {
                let i = job.child;
                if i >= n {
                    return None;
                }
                job.child += 1;
                let call = match job.kind {
                    Kind::Reset => Call::ResetAdvance,
                    Kind::Seek => Call::Seek,
                    _ => Call::SeekLast,
                };
                Some((i, call))
            }
            Kind::Step { ix, forward } => {
                if job.phase > 0 {
                    return None;
                }
                job.phase = 1;
                Some((ix, if forward { Call::Advance } else { Call::Prev }))
            }
            Kind::Turn { current, forward } => loop {
                if job.child >= n {
                    if job.phase == 2 {
                        return None;
                    }
                    job.phase = 2;
                    return Some((current, if forward { Call::Advance } else { Call::Prev }));
                }
                let i = job.child;
                if i == current {
                    job.child += 1;
                    continue;
                }
                if job.phase == 0 {
                    job.phase = 1;
                    return Some((i, Call::Seek));
                }
                job.phase = 0;
                job.child += 1;
                let it = &self.iters[i];
                if forward {
                    if let Some(child_key) = it.key()
                        && self.cmp.cmp(child_key, &job.key) == Ordering::Equal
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
            let it = &mut self.iters[i];
            let poll = match call {
                Call::ResetAdvance => {
                    it.reset();
                    it.poll_advance(mem)
                }
                Call::Seek => it.poll_seek(mem, &self.job.as_ref().expect("a job is running").key),
                Call::SeekLast => it.poll_seek_to_last(mem),
                Call::Advance => it.poll_advance(mem),
                Call::Prev => it.poll_prev(mem),
            };
            if let Err(need) = poll {
                self.waiting = Some(i);
                return Err(need);
            }
        }
        let job = self.job.take().expect("a job is running");
        self.settle(job.settle_forward);
        Ok(())
    }

    fn start(&mut self, job: Job, mem: &Memtables) -> Poll {
        self.job = Some(job);
        self.waiting = None;
        self.run(mem)
    }

    /// A copy of child `ix`'s key, to reposition the other children around it.
    fn current_key(&self, ix: usize) -> Vec<u8> {
        self.iters[ix]
            .key()
            .expect("the current child is on an entry")
            .to_vec()
    }
}

impl MergingIter {
    pub(super) fn advance_in(&mut self, mem: &Memtables) -> Poll {
        self.job = None;
        self.waiting = None;
        let job = match self.pos {
            Position::BeforeFirst => Job::new(Kind::Reset, Vec::new(), true),
            Position::Fwd(ix) => Job::new(Kind::Step { ix, forward: true }, Vec::new(), true),
            Position::Rev(ix) => {
                let key = self.current_key(ix);
                Job::new(
                    Kind::Turn {
                        current: ix,
                        forward: true,
                    },
                    key,
                    true,
                )
            }
            Position::Exhausted | Position::Failed(_) => return Ok(()),
        };
        self.start(job, mem)
    }

    pub(super) fn seek_in(&mut self, mem: &Memtables, key: &[u8]) -> Poll {
        self.job = None;
        self.waiting = None;
        if let Position::Failed(_) = self.pos {
            return Ok(());
        }
        self.start(Job::new(Kind::Seek, key.to_vec(), true), mem)
    }

    pub(super) fn prev_in(&mut self, mem: &Memtables) -> Poll {
        self.job = None;
        self.waiting = None;
        let job = match self.pos {
            Position::Fwd(ix) => {
                let key = self.current_key(ix);
                Job::new(
                    Kind::Turn {
                        current: ix,
                        forward: false,
                    },
                    key,
                    false,
                )
            }
            Position::Rev(ix) => Job::new(Kind::Step { ix, forward: false }, Vec::new(), false),
            _ => return Ok(()),
        };
        self.start(job, mem)
    }

    pub(super) fn seek_to_last_in(&mut self, mem: &Memtables) -> Poll {
        self.job = None;
        self.waiting = None;
        if let Position::Failed(_) = self.pos {
            return Ok(());
        }
        self.start(Job::new(Kind::SeekLast, Vec::new(), false), mem)
    }

    pub(super) fn supply_in(&mut self, mem: &Memtables, supplied: Result<Supplied>) -> Poll {
        let Some(i) = self.waiting.take() else {
            return Ok(());
        };
        let Child::Polled(child) = &mut self.iters[i] else {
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
    /// Moves the merge before its first entry, unless it is stopped.
    fn rewind(&mut self) {
        self.job = None;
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
            Position::Fwd(ix) | Position::Rev(ix) => self.iters[ix].current_entry(),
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

#[cfg(test)]
mod tests {
    use super::*;

    use crate::engine::sansio::{Need, ReadRequest};
    use crate::util::error::ErrorKind;
    use crate::util::iterator::LdbIterator;
    use crate::util::test_util::{LdbIteratorIter, TestLdbIter, test_iterator_properties};
    use crate::util::types::FileNum;

    fn abc_entries() -> TestLdbIter<'static> {
        let keys = [
            "aba", "abb", "abc", "abd", "abe", "abf", "abg", "abh", "abi", "abj", "abk", "abl",
            "abm", "abn", "abo", "abp", "abq", "abr", "abs", "abt", "abu", "abv", "abw", "abx",
            "aby", "abz",
        ];
        TestLdbIter::new(keys.iter().map(|k| (k.as_bytes(), &b"def"[..])).collect())
    }

    #[test]
    fn test_merging_one() {
        let iter = abc_entries();
        let mut iter2 = abc_entries();

        let mut miter = MergingIter::new(Comparator::Bytewise, vec![Box::new(iter)]);

        while let Some((k, v)) = miter.next() {
            if let Some((k2, v2)) = iter2.next() {
                assert_eq!(k, k2);
                assert_eq!(v, v2);
            } else {
                panic!("Expected element from iter2");
            }
        }
    }

    #[test]
    fn test_merging_two() {
        let iter = abc_entries();
        let iter2 = abc_entries();

        let mut miter =
            MergingIter::new(Comparator::Bytewise, vec![Box::new(iter), Box::new(iter2)]);

        while let Some((k, v)) = miter.next() {
            if let Some((k2, v2)) = miter.next() {
                assert_eq!(k, k2);
                assert_eq!(v, v2);
            } else {
                panic!("Odd number of elements");
            }
        }
    }

    #[test]
    fn test_merging_zero() {
        let mut miter = MergingIter::new(Comparator::Bytewise, vec![]);
        assert_eq!(0, LdbIteratorIter::wrap(&mut miter).count());
    }

    #[test]
    fn test_merging_behavior() {
        let val = b"def";
        let iter = TestLdbIter::new(vec![(b("aba"), val), (b("abc"), val)]);
        let iter2 = TestLdbIter::new(vec![(b("abb"), val), (b("abd"), val)]);
        let miter = MergingIter::new(Comparator::Bytewise, vec![Box::new(iter), Box::new(iter2)]);
        test_iterator_properties(miter);
    }

    #[test]
    fn test_merging_forward_backward() {
        let val = b"def";
        let iter = TestLdbIter::new(vec![(b("aba"), val), (b("abc"), val), (b("abe"), val)]);
        let iter2 = TestLdbIter::new(vec![(b("abb"), val), (b("abd"), val)]);

        let mut miter =
            MergingIter::new(Comparator::Bytewise, vec![Box::new(iter), Box::new(iter2)]);

        // miter should return the following sequence: [aba, abb, abc, abd, abe]

        // -> aba
        let first = miter.next();
        // -> abb
        let second = miter.next();
        // -> abc
        let third = miter.next();
        eprintln!("{first:?} {second:?} {third:?}");

        assert_ne!(first, third);
        // abb <-
        assert!(miter.prev());
        assert_eq!(second, miter.current());
        // aba <-
        assert!(miter.prev());
        assert_eq!(first, miter.current());
        // -> abb
        assert!(miter.advance());
        assert_eq!(second, miter.current());
        // -> abc
        assert!(miter.advance());
        assert_eq!(third, miter.current());
        // -> abd
        assert!(miter.advance());
        assert_eq!(Some((b("abd").to_vec(), val.to_vec())), miter.current());
    }

    fn b(s: &'static str) -> &'static [u8] {
        s.as_bytes()
    }

    #[test]
    fn test_merging_real() {
        let val = b"def";

        let it1 = TestLdbIter::new(vec![(b("aba"), val), (b("abc"), val), (b("abe"), val)]);
        let it2 = TestLdbIter::new(vec![(b("abb"), val), (b("abd"), val)]);
        let expected = [b("aba"), b("abb"), b("abc"), b("abd"), b("abe")];

        let mut iter = MergingIter::new(Comparator::Bytewise, vec![Box::new(it1), Box::new(it2)]);

        for (i, (k, _)) in LdbIteratorIter::wrap(&mut iter).enumerate() {
            assert_eq!(k, expected[i]);
        }
    }

    #[test]
    fn test_merging_seek_reset() {
        let val = b"def";

        let it1 = TestLdbIter::new(vec![(b("aba"), val), (b("abc"), val), (b("abe"), val)]);
        let it2 = TestLdbIter::new(vec![(b("abb"), val), (b("abd"), val)]);

        let mut iter = MergingIter::new(Comparator::Bytewise, vec![Box::new(it1), Box::new(it2)]);

        assert!(!iter.valid());
        iter.advance();
        assert!(iter.valid());
        assert!(iter.current().is_some());

        iter.seek(b"abc");
        assert_eq!(iter.current(), Some((b("abc").to_vec(), val.to_vec())));
        iter.seek(b"ab0");
        assert_eq!(iter.current(), Some((b("aba").to_vec(), val.to_vec())));
        iter.seek(b"abx");
        assert_eq!(iter.current(), None);

        iter.reset();
        assert!(!iter.valid());
        iter.next();
        assert_eq!(iter.current(), Some((b("aba").to_vec(), val.to_vec())));
    }

    fn a_c_and_b() -> MergingIter {
        let val = b"def";
        let it1 = TestLdbIter::new(vec![(b("a"), val), (b("c"), val)]);
        let it2 = TestLdbIter::new(vec![(b("b"), val)]);
        MergingIter::new(Comparator::Bytewise, vec![Box::new(it1), Box::new(it2)])
    }

    fn current_key(iter: &MergingIter) -> Option<Vec<u8>> {
        iter.current().map(|(k, _)| k)
    }

    #[test]
    fn test_merging_seek_to_last_then_seek_then_prev() {
        let mut iter = a_c_and_b();
        iter.seek_to_last();
        assert_eq!(current_key(&iter), Some(b"c".to_vec()));
        iter.seek(b"c");
        assert_eq!(current_key(&iter), Some(b"c".to_vec()));
        assert!(iter.prev());
        assert_eq!(current_key(&iter), Some(b"b".to_vec()));
    }

    #[test]
    fn test_merging_prev_then_seek_then_prev() {
        let mut iter = a_c_and_b();
        iter.seek(b"c");
        assert!(iter.prev());
        assert_eq!(current_key(&iter), Some(b"b".to_vec()));
        iter.seek(b"c");
        assert!(iter.prev());
        assert_eq!(current_key(&iter), Some(b"b".to_vec()));
    }

    #[test]
    fn test_merging_seek_to_last_then_seek_to_first_then_prev() {
        let val = b"def";
        let it1 = TestLdbIter::new(vec![(b("a"), val), (b("c"), val)]);
        let it2 = TestLdbIter::new(vec![(b("b"), val), (b("d"), val)]);
        let mut iter = MergingIter::new(Comparator::Bytewise, vec![Box::new(it1), Box::new(it2)]);
        iter.seek_to_last();
        iter.seek_to_first();
        assert_eq!(current_key(&iter), Some(b"a".to_vec()));
        assert!(!iter.prev());
        assert!(!iter.valid());
    }

    fn b_d_and_a_c() -> MergingIter {
        let val = b"def";
        let it1 = TestLdbIter::new(vec![(b("b"), val), (b("d"), val)]);
        let it2 = TestLdbIter::new(vec![(b("a"), val), (b("c"), val)]);
        MergingIter::new(Comparator::Bytewise, vec![Box::new(it1), Box::new(it2)])
    }

    fn all_keys() -> Vec<Vec<u8>> {
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
    }

    #[test]
    fn test_merging_prev_off_the_front_is_fused() {
        let mut iter = b_d_and_a_c();
        iter.seek_to_first();
        assert!(!iter.prev());
        assert!(!iter.valid());
        assert!(!iter.advance());
        assert!(!iter.prev());
        // A seek or a reset repositions it.
        iter.seek_to_first();
        assert_eq!(current_key(&iter), Some(b"a".to_vec()));
        iter.seek_to_first();
        assert!(!iter.prev());
        iter.reset();
        let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
        assert_eq!(keys, all_keys());
    }

    #[test]
    fn test_merging_running_off_the_end_is_fused() {
        let mut iter = b_d_and_a_c();
        assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 4);
        assert!(!iter.valid());
        assert!(!iter.advance());
        assert!(!iter.prev());
        assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 0);
        iter.reset();
        let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
        assert_eq!(keys, all_keys());
    }

    /// Iterates over `entries`, but stops with an error instead of positioning on a key at or past
    /// `fail_at`, like a table iterator reaching an unreadable block.
    struct FailingIter {
        entries: Vec<Vec<u8>>,
        ix: Option<usize>,
        exhausted: bool,
        fail_at: Vec<u8>,
        failed: bool,
    }

    impl FailingIter {
        fn new(entries: &[&[u8]], fail_at: &[u8]) -> FailingIter {
            FailingIter {
                entries: entries.iter().map(|e| e.to_vec()).collect(),
                ix: None,
                exhausted: false,
                fail_at: fail_at.to_vec(),
                failed: false,
            }
        }

        fn go_to(&mut self, ix: Option<usize>) -> bool {
            self.failed |= ix.is_some_and(|i| self.entries[i] >= self.fail_at);
            self.ix = ix.filter(|_| !self.failed);
            self.exhausted = self.ix.is_none();
            self.ix.is_some()
        }
    }

    impl PollIterator for FailingIter {
        fn poll_advance(&mut self) -> Poll {
            if !self.exhausted {
                let next = self.ix.map_or(0, |i| i + 1);
                self.go_to(Some(next).filter(|&i| i < self.entries.len()));
            }
            Ok(())
        }
        fn poll_seek(&mut self, key: &[u8]) -> Poll {
            let ix = self.entries.iter().position(|e| e.as_slice() >= key);
            self.go_to(ix);
            Ok(())
        }
        fn poll_prev(&mut self) -> Poll {
            if let Some(i) = self.ix {
                self.go_to(i.checked_sub(1));
            }
            Ok(())
        }
        fn poll_seek_to_last(&mut self) -> Poll {
            self.go_to(self.entries.len().checked_sub(1));
            Ok(())
        }
        fn supply(&mut self, _supplied: Result<Supplied>) -> Poll {
            Ok(())
        }
        fn entry(&self) -> Option<(&[u8], &[u8])> {
            self.ix.map(|i| (self.entries[i].as_slice(), &[][..]))
        }
        fn rewind(&mut self) {
            self.ix = None;
            self.exhausted = false;
        }
        fn is_valid(&self) -> bool {
            self.ix.is_some()
        }
        fn failure(&self) -> crate::util::error::Result<()> {
            if self.failed {
                crate::util::error::err(ErrorKind::Corruption, "injected")
            } else {
                Ok(())
            }
        }
    }

    // Once a child stops at an error the merge stops too: merging on without it would present
    // the other children's entries as if nothing were missing.
    fn a_c_e_and_failing_b_d_f() -> MergingIter {
        let val = b"v";
        let healthy = TestLdbIter::new(vec![(b("a"), val), (b("c"), val), (b("e"), val)]);
        let failing = FailingIter::new(&[b"b", b"d", b"f"], b"d");
        MergingIter::new(
            Comparator::Bytewise,
            vec![Box::new(healthy), Box::new(failing)],
        )
    }

    fn assert_stopped(iter: &MergingIter) {
        assert!(!iter.valid());
        assert_eq!(iter.status().unwrap_err().kind(), ErrorKind::Corruption);
    }

    #[test]
    fn test_merging_stops_at_child_error() {
        let mut iter = a_c_e_and_failing_b_d_f();
        let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);
        assert_stopped(&iter);

        // The error is sticky, across reset() too.
        iter.reset();
        assert_stopped(&iter);
        iter.seek_to_first();
        assert_stopped(&iter);
        iter.seek(b"a");
        assert_stopped(&iter);
        assert!(!iter.advance());
        assert_stopped(&iter);
    }

    #[test]
    fn test_merging_seek_stops_at_child_error() {
        let mut iter = a_c_e_and_failing_b_d_f();
        iter.seek(b"c");
        assert_stopped(&iter);

        let mut iter = a_c_e_and_failing_b_d_f();
        iter.seek_to_last();
        assert_stopped(&iter);
    }

    #[test]
    fn test_merging_reverse_stops_at_child_error() {
        let val = b"v";
        let healthy = TestLdbIter::new(vec![(b("a"), val), (b("c"), val), (b("e"), val)]);
        let failing = FailingIter::new(&[b"b", b"d"], b"b");
        let mut iter = MergingIter::new(
            Comparator::Bytewise,
            vec![Box::new(healthy), Box::new(failing)],
        );
        iter.seek(b"e");
        assert_eq!(current_key(&iter), Some(b"e".to_vec()));
        assert!(iter.status().is_ok());
        // Switching direction steps the failing child back from "d" to "b".
        assert!(!iter.prev());
        assert_stopped(&iter);
    }

    enum Op {
        Advance,
        Seek(Vec<u8>),
        Prev,
        Last,
    }

    struct Deferred {
        inner: TestLdbIter<'static>,
        pending: Option<Op>,
    }

    impl Deferred {
        fn new(keys: &[&'static [u8]]) -> Deferred {
            let entries = keys.iter().map(|k| (*k, &b"v"[..])).collect();
            Deferred {
                inner: TestLdbIter::new(entries),
                pending: None,
            }
        }

        fn defer(&mut self, op: Op) -> Poll {
            self.pending = Some(op);
            Err(Need::Block {
                file: FileNum::of(1),
                request: ReadRequest { offset: 0, len: 0 },
                verify: false,
            })
        }
    }

    impl PollIterator for Deferred {
        fn poll_advance(&mut self) -> Poll {
            self.defer(Op::Advance)
        }
        fn poll_seek(&mut self, key: &[u8]) -> Poll {
            self.defer(Op::Seek(key.to_vec()))
        }
        fn poll_prev(&mut self) -> Poll {
            self.defer(Op::Prev)
        }
        fn poll_seek_to_last(&mut self) -> Poll {
            self.defer(Op::Last)
        }
        fn supply(&mut self, _supplied: Result<Supplied>) -> Poll {
            match self.pending.take().expect("a read was requested") {
                Op::Advance => {
                    self.inner.advance();
                }
                Op::Seek(key) => self.inner.seek(&key),
                Op::Prev => {
                    self.inner.prev();
                }
                Op::Last => self.inner.seek_to_last(),
            }
            Ok(())
        }
        fn entry(&self) -> Option<(&[u8], &[u8])> {
            self.inner.current_entry()
        }
        fn rewind(&mut self) {
            self.inner.reset();
        }
        fn is_valid(&self) -> bool {
            self.inner.valid()
        }
    }

    const CHILD_KEYS: [&[&[u8]]; 3] = [
        &[b"a", b"d", b"g", b"j"],
        &[b"b", b"e", b"h"],
        &[b"c", b"f", b"i", b"k", b"l"],
    ];

    fn plain_merge() -> MergingIter {
        let children = CHILD_KEYS
            .iter()
            .map(|keys| {
                let entries = keys.iter().map(|k| (*k, &b"v"[..])).collect();
                Box::new(TestLdbIter::new(entries)) as Box<dyn PollIterator + Send + Sync>
            })
            .collect();
        MergingIter::new(Comparator::Bytewise, children)
    }

    fn deferred_merge() -> MergingIter {
        let children = CHILD_KEYS
            .iter()
            .map(|keys| Box::new(Deferred::new(keys)) as Box<dyn PollIterator + Send + Sync>)
            .collect();
        MergingIter::new(Comparator::Bytewise, children)
    }

    #[test]
    fn test_merging_poll_with_reads_matches_blocking() {
        let mut plain = plain_merge();
        let mut deferred = deferred_merge();
        let mut state = 7_u32;
        let mut needs = 0;
        for step in 0..400 {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let pick = (state >> 16) % 8;
            let key = [b'a' + u8::try_from((state >> 8) % 13).unwrap()];
            let poll = match pick {
                0..=2 => {
                    plain.advance();
                    deferred.poll_advance()
                }
                3 | 4 => {
                    plain.prev();
                    deferred.poll_prev()
                }
                5 => {
                    plain.seek(&key);
                    deferred.poll_seek(&key)
                }
                6 => {
                    plain.seek_to_last();
                    deferred.poll_seek_to_last()
                }
                _ => {
                    plain.reset();
                    deferred.reset();
                    Ok(())
                }
            };
            let mut poll = poll;
            while poll.is_err() {
                needs += 1;
                poll = deferred.supply(Err(crate::engine::sansio::mismatch()));
            }
            assert_eq!(plain.valid(), deferred.valid(), "step {step}");
            assert_eq!(plain.current(), deferred.current(), "step {step}");
        }
        assert!(needs > 0);
    }
}
