use crate::util::cmp::Cmp;
use crate::util::error::{Result, Status};
use crate::util::types::LdbIterator;

use std::cmp::Ordering;
use std::sync::Arc;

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
    /// A child stopped at this error. The merge stops with it: LevelDB's MergingIterator reports
    /// it as well but merges on, which presents the other children's entries as if nothing were
    /// missing (including older versions of the keys the failed child would have shadowed).
    Failed(Status),
}

pub struct MergingIter {
    iters: Vec<Box<dyn LdbIterator + Send>>,
    pos: Position,
    cmp: Arc<dyn Cmp + Send + Sync>,
}

impl MergingIter {
    /// Construct a new merging iterator.
    pub fn new(
        cmp: Arc<dyn Cmp + Send + Sync>,
        iters: Vec<Box<dyn LdbIterator + Send>>,
    ) -> MergingIter {
        MergingIter {
            iters,
            pos: Position::BeforeFirst,
            cmp,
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
        let mut found: Option<(usize, Vec<u8>)> = None;
        for (i, it) in self.iters.iter().enumerate() {
            if let Some((key, _)) = it.current() {
                if found
                    .as_ref()
                    .is_none_or(|(_, best)| self.cmp.cmp(&key, best) == ord)
                {
                    found = Some((i, key));
                }
            }
        }
        found.map(|(i, _)| i)
    }

    /// Moves every child but `current` to its first entry after `key`, the current entry.
    fn turn_forward(&mut self, current: usize, key: &[u8]) {
        for (i, it) in self.iters.iter_mut().enumerate() {
            if i != current {
                it.seek(key);
                // This doesn't work if two iterators are returning the exact same keys. However,
                // in reality, two entries will always have differing sequence numbers.
                if let Some((child_key, _)) = it.current() {
                    if self.cmp.cmp(&child_key, key) == Ordering::Equal {
                        it.advance();
                    }
                }
            }
        }
    }

    /// Moves every child but `current` to its last entry before `key`, the current entry.
    fn turn_backward(&mut self, current: usize, key: &[u8]) {
        for (i, it) in self.iters.iter_mut().enumerate() {
            if i != current {
                // Seek to the pivot key; if the child landed on an entry, step it back one (prev),
                // otherwise the key is past the child's end, so position it at its last entry via
                // seek_to_last(). This keeps a child whose keys are all below the pivot in the
                // reverse merge instead of dropping it.
                it.seek(key);
                if it.valid() {
                    it.prev();
                } else {
                    it.seek_to_last();
                }
            }
        }
    }

    fn current_key(&self, ix: usize) -> Vec<u8> {
        self.iters[ix]
            .current()
            .expect("the current child is on an entry")
            .0
    }
}

impl LdbIterator for MergingIter {
    fn advance(&mut self) -> bool {
        match self.pos {
            Position::BeforeFirst => {
                for it in self.iters.iter_mut() {
                    it.reset();
                    it.advance();
                }
            }
            Position::Fwd(ix) => {
                self.iters[ix].advance();
            }
            Position::Rev(ix) => {
                let key = self.current_key(ix);
                self.turn_forward(ix, &key);
                self.iters[ix].advance();
            }
            Position::Exhausted | Position::Failed(_) => return false,
        }
        self.settle(true)
    }
    fn valid(&self) -> bool {
        matches!(self.pos, Position::Fwd(_) | Position::Rev(_))
    }
    fn seek(&mut self, key: &[u8]) {
        if let Position::Failed(_) = self.pos {
            return;
        }
        for it in self.iters.iter_mut() {
            it.seek(key);
        }
        self.settle(true);
    }
    /// Moves the merge before its first entry, unless it is stopped.
    fn reset(&mut self) {
        if let Position::Failed(_) = self.pos {
            return;
        }
        for it in self.iters.iter_mut() {
            it.reset();
        }
        self.pos = Position::BeforeFirst;
    }
    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        match self.pos {
            Position::Fwd(ix) | Position::Rev(ix) => self.iters[ix].current(),
            _ => None,
        }
    }
    fn prev(&mut self) -> bool {
        match self.pos {
            Position::Fwd(ix) => {
                let key = self.current_key(ix);
                self.turn_backward(ix, &key);
                self.iters[ix].prev();
            }
            Position::Rev(ix) => {
                self.iters[ix].prev();
            }
            _ => return false,
        }
        self.settle(false)
    }
    fn seek_to_last(&mut self) {
        if let Position::Failed(_) = self.pos {
            return;
        }
        // Position every child at its last entry and pick the largest as the current one.
        for it in self.iters.iter_mut() {
            it.seek_to_last();
        }
        self.settle(false);
    }

    fn status(&self) -> Result<()> {
        match &self.pos {
            Position::Failed(e) => Err(e.clone()),
            _ => self.iters.iter().try_for_each(|it| it.status()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::util::cmp::DefaultCmp;
    use crate::util::error::StatusCode;
    use crate::util::skipmap::tests;
    use crate::util::test_util::{test_iterator_properties, LdbIteratorIter, TestLdbIter};
    use crate::util::types::{current_key_val, LdbIterator};

    #[test]
    fn test_merging_one() {
        let skm = tests::make_skipmap();
        let iter = skm.iter();
        let mut iter2 = skm.iter();

        let mut miter = MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(iter)]);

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
        let skm = tests::make_skipmap();
        let iter = skm.iter();
        let iter2 = skm.iter();

        let mut miter =
            MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(iter), Box::new(iter2)]);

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
        let mut miter = MergingIter::new(Arc::new(DefaultCmp), vec![]);
        assert_eq!(0, LdbIteratorIter::wrap(&mut miter).count());
    }

    #[test]
    fn test_merging_behavior() {
        let val = b"def";
        let iter = TestLdbIter::new(vec![(b("aba"), val), (b("abc"), val)]);
        let iter2 = TestLdbIter::new(vec![(b("abb"), val), (b("abd"), val)]);
        let miter = MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(iter), Box::new(iter2)]);
        test_iterator_properties(miter);
    }

    #[test]
    fn test_merging_forward_backward() {
        let val = b"def";
        let iter = TestLdbIter::new(vec![(b("aba"), val), (b("abc"), val), (b("abe"), val)]);
        let iter2 = TestLdbIter::new(vec![(b("abb"), val), (b("abd"), val)]);

        let mut miter =
            MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(iter), Box::new(iter2)]);

        // miter should return the following sequence: [aba, abb, abc, abd, abe]

        // -> aba
        let first = miter.next();
        // -> abb
        let second = miter.next();
        // -> abc
        let third = miter.next();
        eprintln!("{:?} {:?} {:?}", first, second, third);

        assert!(first != third);
        // abb <-
        assert!(miter.prev());
        assert_eq!(second, current_key_val(&miter));
        // aba <-
        assert!(miter.prev());
        assert_eq!(first, current_key_val(&miter));
        // -> abb
        assert!(miter.advance());
        assert_eq!(second, current_key_val(&miter));
        // -> abc
        assert!(miter.advance());
        assert_eq!(third, current_key_val(&miter));
        // -> abd
        assert!(miter.advance());
        assert_eq!(
            Some((b("abd").to_vec(), val.to_vec())),
            current_key_val(&miter)
        );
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

        let mut iter = MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(it1), Box::new(it2)]);

        for (i, (k, _)) in LdbIteratorIter::wrap(&mut iter).enumerate() {
            assert_eq!(k, expected[i]);
        }
    }

    #[test]
    fn test_merging_seek_reset() {
        let val = b"def";

        let it1 = TestLdbIter::new(vec![(b("aba"), val), (b("abc"), val), (b("abe"), val)]);
        let it2 = TestLdbIter::new(vec![(b("abb"), val), (b("abd"), val)]);

        let mut iter = MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(it1), Box::new(it2)]);

        assert!(!iter.valid());
        iter.advance();
        assert!(iter.valid());
        assert!(current_key_val(&iter).is_some());

        iter.seek(b"abc");
        assert_eq!(
            current_key_val(&iter),
            Some((b("abc").to_vec(), val.to_vec()))
        );
        iter.seek(b"ab0");
        assert_eq!(
            current_key_val(&iter),
            Some((b("aba").to_vec(), val.to_vec()))
        );
        iter.seek(b"abx");
        assert_eq!(current_key_val(&iter), None);

        iter.reset();
        assert!(!iter.valid());
        iter.next();
        assert_eq!(
            current_key_val(&iter),
            Some((b("aba").to_vec(), val.to_vec()))
        );
    }

    fn a_c_and_b() -> MergingIter {
        let val = b"def";
        let it1 = TestLdbIter::new(vec![(b("a"), val), (b("c"), val)]);
        let it2 = TestLdbIter::new(vec![(b("b"), val)]);
        MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(it1), Box::new(it2)])
    }

    fn current_key(iter: &MergingIter) -> Option<Vec<u8>> {
        current_key_val(iter).map(|(k, _)| k)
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
        let mut iter = MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(it1), Box::new(it2)]);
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
        MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(it1), Box::new(it2)])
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
        fn new(entries: &[&[u8]], fail_at: &[u8]) -> Box<FailingIter> {
            Box::new(FailingIter {
                entries: entries.iter().map(|e| e.to_vec()).collect(),
                ix: None,
                exhausted: false,
                fail_at: fail_at.to_vec(),
                failed: false,
            })
        }

        fn go_to(&mut self, ix: Option<usize>) -> bool {
            self.failed |= ix.is_some_and(|i| self.entries[i] >= self.fail_at);
            self.ix = ix.filter(|_| !self.failed);
            self.exhausted = self.ix.is_none();
            self.ix.is_some()
        }
    }

    impl LdbIterator for FailingIter {
        fn advance(&mut self) -> bool {
            if self.exhausted {
                return false;
            }
            let next = self.ix.map_or(0, |i| i + 1);
            self.go_to(Some(next).filter(|&i| i < self.entries.len()))
        }
        fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
            self.ix.map(|i| (self.entries[i].clone(), vec![]))
        }
        fn seek(&mut self, key: &[u8]) {
            let ix = self.entries.iter().position(|e| e.as_slice() >= key);
            self.go_to(ix);
        }
        fn reset(&mut self) {
            self.ix = None;
            self.exhausted = false;
        }
        fn valid(&self) -> bool {
            self.ix.is_some()
        }
        fn prev(&mut self) -> bool {
            match self.ix {
                Some(i) => self.go_to(i.checked_sub(1)),
                None => false,
            }
        }
        fn seek_to_last(&mut self) {
            self.go_to(self.entries.len().checked_sub(1));
        }
        fn status(&self) -> crate::util::error::Result<()> {
            if self.failed {
                crate::util::error::err(StatusCode::Corruption, "injected")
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
        MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(healthy), failing])
    }

    fn assert_stopped(iter: &MergingIter) {
        assert!(!iter.valid());
        assert_eq!(iter.status().unwrap_err().code, StatusCode::Corruption);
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
        let mut iter = MergingIter::new(Arc::new(DefaultCmp), vec![Box::new(healthy), failing]);
        iter.seek(b"e");
        assert_eq!(current_key(&iter), Some(b"e".to_vec()));
        assert!(iter.status().is_ok());
        // Switching direction steps the failing child back from "d" to "b".
        assert!(!iter.prev());
        assert_stopped(&iter);
    }
}
