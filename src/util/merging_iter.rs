use crate::util::cmp::Cmp;
use crate::util::error::{Result, Status};
use crate::util::types::{current_key_val, Direction, LdbIterator};

use std::cmp::Ordering;
use std::sync::Arc;

// Note: update_direction uses the real seek_to_last() primitive to reposition a child iterator
// whose keys are all below the pivot when switching from forward to reverse, rather than driving
// it to INVALID via repeated advance(). prev() at the very beginning of a merging iterator may
// still not be meaningful (there is nothing before the first element), but a valid reverse scan
// started via seek/seek_to_last works correctly.

#[derive(PartialEq)]
enum SL {
    Smallest,
    Largest,
}

pub struct MergingIter {
    iters: Vec<Box<dyn LdbIterator + Send>>,
    current: Option<usize>,
    direction: Direction,
    cmp: Arc<dyn Cmp + Send + Sync>,
    /// The first error a child stopped at. The merge stops with it: LevelDB's MergingIterator
    /// reports it as well but merges on, which presents the other children's entries as if
    /// nothing were missing (including older versions of the keys the failed child would have
    /// shadowed).
    err: Option<Status>,
}

impl MergingIter {
    /// Construct a new merging iterator.
    pub fn new(
        cmp: Arc<dyn Cmp + Send + Sync>,
        iters: Vec<Box<dyn LdbIterator + Send>>,
    ) -> MergingIter {
        MergingIter {
            iters,
            current: None,
            direction: Direction::Forward,
            cmp,
            err: None,
        }
    }

    /// Stops the merge if a child has stopped at an error. Returns whether the merge is stopped.
    fn check_children(&mut self) -> bool {
        if self.err.is_none() {
            // A child stopped at an error is invalid, so only those need asking.
            self.err = self
                .iters
                .iter()
                .filter(|it| !it.valid())
                .find_map(|it| it.status().err());
        }
        if self.err.is_some() {
            self.current = None;
        }
        self.err.is_some()
    }

    fn init(&mut self) {
        for i in 0..self.iters.len() {
            self.iters[i].reset();
            self.iters[i].advance();
            if !self.iters[i].valid() {
                self.iters[i].reset()
            }
        }
        self.find_smallest();
        self.direction = Direction::Forward;
    }

    /// Adjusts the direction of the iterator depending on whether the last
    /// call was next() or prev(). This basically sets all iterators to one
    /// entry after (Forward) or one entry before (Reverse) the current() entry.
    fn update_direction(&mut self, d: Direction) {
        if self.direction == d {
            return;
        }

        if let Some((key, _)) = current_key_val(self) {
            if let Some(current) = self.current {
                match d {
                    Direction::Forward if self.direction == Direction::Reverse => {
                        self.direction = Direction::Forward;
                        for i in 0..self.iters.len() {
                            if i != current {
                                self.iters[i].seek(&key);
                                // This doesn't work if two iterators are returning the exact same
                                // keys. However, in reality, two entries will always have differing
                                // sequence numbers.
                                if let Some((current_key, _)) = self.iters[i].current() {
                                    if self.cmp.cmp(&current_key, &key) == Ordering::Equal {
                                        self.iters[i].advance();
                                    }
                                }
                            }
                        }
                    }
                    Direction::Reverse if self.direction == Direction::Forward => {
                        self.direction = Direction::Reverse;
                        for i in 0..self.iters.len() {
                            if i != current {
                                // Seek to the pivot key; if the child landed on an entry, step it
                                // back one (prev), otherwise the key is past the child's end, so
                                // position it at its last entry via seek_to_last(). This keeps a
                                // child whose keys are all below the pivot in the reverse merge
                                // instead of dropping it.
                                self.iters[i].seek(&key);
                                if self.iters[i].valid() {
                                    self.iters[i].prev();
                                } else {
                                    self.iters[i].seek_to_last();
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    fn find_smallest(&mut self) {
        self.find(SL::Smallest)
    }
    fn find_largest(&mut self) {
        self.find(SL::Largest)
    }

    fn find(&mut self, direction: SL) {
        if self.iters.is_empty() {
            // Iterator stays invalid.
            return;
        }

        let ord = if direction == SL::Smallest {
            Ordering::Less
        } else {
            Ordering::Greater
        };

        let mut next_ix = 0;

        for i in 1..self.iters.len() {
            if let Some((current_key, _)) = self.iters[i].current() {
                if let Some((smallest_key, _)) = self.iters[next_ix].current() {
                    if self.cmp.cmp(&current_key, &smallest_key) == ord {
                        next_ix = i;
                    }
                } else {
                    next_ix = i;
                }
            }
        }

        // With every child exhausted the merge is invalid, as if reset(): the next advance()
        // restarts from the first entry instead of moving one stale child.
        self.current = Some(next_ix).filter(|&ix| self.iters[ix].valid());
    }
}

impl LdbIterator for MergingIter {
    fn advance(&mut self) -> bool {
        if self.err.is_some() {
            return false;
        }
        if let Some(current) = self.current {
            self.update_direction(Direction::Forward);
            if !self.iters[current].advance() {
                // Take this iterator out of rotation; this will return false
                // for every call to current() and thus it will be ignored
                // from here on.
                self.iters[current].reset();
            }
            self.find_smallest();
        } else {
            self.init();
        }
        !self.check_children() && self.valid()
    }
    fn valid(&self) -> bool {
        if let Some(ix) = self.current {
            self.iters[ix].valid()
        } else {
            false
        }
    }
    fn seek(&mut self, key: &[u8]) {
        if self.err.is_some() {
            return;
        }
        for i in 0..self.iters.len() {
            self.iters[i].seek(key);
        }
        self.find_smallest();
        self.direction = Direction::Forward;
        self.check_children();
    }
    fn reset(&mut self) {
        for i in 0..self.iters.len() {
            self.iters[i].reset();
        }
        self.current = None;
    }
    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        if let Some(ix) = self.current {
            self.iters[ix].current()
        } else {
            None
        }
    }
    fn prev(&mut self) -> bool {
        if let Some(current) = self.current {
            if self.iters[current].valid() {
                self.update_direction(Direction::Reverse);
                self.iters[current].prev();
                self.find_largest();
                !self.check_children() && self.valid()
            } else {
                false
            }
        } else {
            false
        }
    }
    fn seek_to_last(&mut self) {
        if self.err.is_some() {
            return;
        }
        // Position every child at its last entry, pick the largest as the current one, and
        // switch to reverse direction.
        for i in 0..self.iters.len() {
            self.iters[i].seek_to_last();
        }
        self.find_largest();
        self.direction = Direction::Reverse;
        self.check_children();
    }

    fn status(&self) -> Result<()> {
        match &self.err {
            Some(e) => Err(e.clone()),
            None => self.iters.iter().try_for_each(|it| it.status()),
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
    fn test_merging_advance_after_prev_off_the_front_restarts() {
        let mut iter = b_d_and_a_c();
        iter.seek_to_first();
        assert!(!iter.prev());
        assert!(!iter.valid());
        let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
        assert_eq!(keys, all_keys());
    }

    #[test]
    fn test_merging_advance_after_running_off_the_end_restarts() {
        let mut iter = b_d_and_a_c();
        assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 4);
        assert!(!iter.valid());
        let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
        assert_eq!(keys, all_keys());
    }

    /// Iterates over `entries`, but stops with an error instead of positioning on a key at or past
    /// `fail_at`, like a table iterator reaching an unreadable block.
    struct FailingIter {
        entries: Vec<Vec<u8>>,
        ix: Option<usize>,
        fail_at: Vec<u8>,
        failed: bool,
    }

    impl FailingIter {
        fn new(entries: &[&[u8]], fail_at: &[u8]) -> Box<FailingIter> {
            Box::new(FailingIter {
                entries: entries.iter().map(|e| e.to_vec()).collect(),
                ix: None,
                fail_at: fail_at.to_vec(),
                failed: false,
            })
        }

        fn go_to(&mut self, ix: Option<usize>) -> bool {
            self.failed |= ix.is_some_and(|i| self.entries[i] >= self.fail_at);
            self.ix = ix.filter(|_| !self.failed);
            self.ix.is_some()
        }
    }

    impl LdbIterator for FailingIter {
        fn advance(&mut self) -> bool {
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
        }
        fn valid(&self) -> bool {
            self.ix.is_some()
        }
        fn prev(&mut self) -> bool {
            self.go_to(self.ix.and_then(|i| i.checked_sub(1)))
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

        // The error is sticky.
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
