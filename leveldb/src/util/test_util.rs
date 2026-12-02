use crate::engine::sansio::{Poll, PollIterator, Supplied};
use crate::util::cmp::{Cmp, DefaultCmp};
use crate::util::error::Result;
use crate::util::iterator::LdbIterator;

use std::cmp::Ordering;

/// `TestLdbIter` is an `LdbIterator` over a vector, to be used for testing purposes.
pub struct TestLdbIter<'a> {
    v: Vec<(&'a [u8], &'a [u8])>,
    pos: TestPos,
}

enum TestPos {
    BeforeFirst,
    At(usize),
    Exhausted,
}

impl<'a> TestLdbIter<'a> {
    pub fn new(c: Vec<(&'a [u8], &'a [u8])>) -> TestLdbIter<'a> {
        TestLdbIter {
            v: c,
            pos: TestPos::BeforeFirst,
        }
    }

    fn go_to(&mut self, ix: Option<usize>) -> bool {
        self.pos = match ix.filter(|&ix| ix < self.v.len()) {
            Some(ix) => TestPos::At(ix),
            None => TestPos::Exhausted,
        };
        matches!(self.pos, TestPos::At(_))
    }
}

impl PollIterator for TestLdbIter<'_> {
    fn poll_advance(&mut self) -> Poll {
        match self.pos {
            TestPos::BeforeFirst => self.go_to(Some(0)),
            TestPos::At(ix) => self.go_to(Some(ix + 1)),
            TestPos::Exhausted => false,
        };
        Ok(())
    }
    fn poll_seek(&mut self, k: &[u8]) -> Poll {
        let ix = self
            .v
            .iter()
            .position(|(key, _)| DefaultCmp.cmp(key, k) != Ordering::Less);
        self.go_to(ix);
        Ok(())
    }
    fn poll_prev(&mut self) -> Poll {
        if let TestPos::At(ix) = self.pos {
            self.go_to(ix.checked_sub(1));
        }
        Ok(())
    }
    fn poll_seek_to_last(&mut self) -> Poll {
        self.go_to(self.v.len().checked_sub(1));
        Ok(())
    }
    fn supply(&mut self, _supplied: Result<Supplied>) -> Poll {
        Ok(())
    }
    fn rewind(&mut self) {
        self.pos = TestPos::BeforeFirst;
    }
    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match self.pos {
            TestPos::At(ix) => Some(self.v[ix]),
            _ => None,
        }
    }
    fn is_valid(&self) -> bool {
        matches!(self.pos, TestPos::At(_))
    }
}

/// `LdbIteratorIter` implements `std::iter::Iterator` for an `LdbIterator`.
pub struct LdbIteratorIter<'a, It: 'a> {
    inner: &'a mut It,
}

impl<'a, It: LdbIterator> LdbIteratorIter<'a, It> {
    pub fn wrap(it: &'a mut It) -> LdbIteratorIter<'a, It> {
        LdbIteratorIter { inner: it }
    }
}

impl<It: LdbIterator> Iterator for LdbIteratorIter<'_, It> {
    type Item = (Vec<u8>, Vec<u8>);
    fn next(&mut self) -> Option<Self::Item> {
        LdbIterator::next(self.inner)
    }
}

/// This shared test takes an iterator with exactly four elements and tests that it fulfills the
/// generic iterator properties. Every iterator defined in this code base should pass this test.
pub fn test_iterator_properties<It: LdbIterator>(mut it: It) {
    assert!(!it.valid());
    assert!(it.advance());
    assert!(it.valid());
    let first = it.current();
    assert!(it.advance());
    let second = it.current();
    assert!(it.advance());
    let third = it.current();
    // fourth (last) element
    assert!(it.advance());
    assert!(it.valid());
    let fourth = it.current();
    // past end is invalid, and stays so
    assert!(!it.advance());
    assert!(!it.valid());
    assert!(!it.advance());
    assert!(!it.prev());
    assert!(!it.valid());

    it.reset();
    it.seek(&fourth.as_ref().unwrap().0);
    assert!(it.valid());
    it.seek(&second.as_ref().unwrap().0);
    assert!(it.valid());
    it.prev();
    assert_eq!(first, it.current());

    it.reset();
    assert!(!it.valid());
    assert!(it.advance());
    assert_eq!(first, it.current());
    assert!(it.advance());
    assert_eq!(second, it.current());
    assert!(it.advance());
    assert_eq!(third, it.current());
    assert!(it.prev());
    assert_eq!(second, it.current());
    assert!(it.prev());
    assert_eq!(first, it.current());
    // before the first is invalid, and stays so
    assert!(!it.prev());
    assert!(!it.valid());
    assert!(!it.advance());
    assert!(!it.valid());

    // a seek past the last element leaves the iterator invalid, and reset() restarts it
    let mut past_last = fourth.as_ref().unwrap().0.clone();
    past_last.push(0xff);
    it.seek(&past_last);
    assert!(!it.valid());
    assert!(!it.advance());
    it.reset();
    assert!(!it.prev());
    assert!(it.advance());
    assert_eq!(first, it.current());

    // seek_to_last lands on the greatest element, and a full reverse scan from there visits
    // fourth, third, second, first (this exercises the seek_to_last primitive on every impl).
    it.reset();
    it.seek_to_last();
    assert!(it.valid());
    assert_eq!(fourth, it.current());
    assert!(it.prev());
    assert_eq!(third, it.current());
    assert!(it.prev());
    assert_eq!(second, it.current());
    assert!(it.prev());
    assert_eq!(first, it.current());
    assert!(!it.prev());
    assert!(!it.valid());
}

/// Checks an `LdbIterator` implementation against a sorted `BTreeMap` model via a forward scan, a
/// backward scan, and 200 randomized Next/SeekToFirst/Seek/Prev/SeekToLast-equivalent operations,
/// asserting the iterator's position always matches the model's. `make_iter` must return a fresh
/// iterator over the same underlying data on each call. This is the shared model-checking core
/// used for both `Block` and `Table` iterator tests.
///
/// Only existing keys are seeked (not the gaps between them), which still exercises the
/// Seek/lower_bound-equivalence at every present key.
pub fn test_iterator_matches_model<It: LdbIterator>(
    model: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    mut make_iter: impl FnMut() -> It,
    rnd: &mut crate::rand::rngs::StdRng,
) {
    use crate::rand::Rng;

    fn check_pos<It: LdbIterator>(
        it: &It,
        keys: &[Vec<u8>],
        model: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
        model_pos: usize,
    ) {
        if model_pos >= keys.len() {
            assert!(!it.valid(), "expected invalid at model_pos {model_pos}");
        } else {
            assert!(it.valid(), "expected valid at model_pos {model_pos}");
            let (ik, iv) = it.current().unwrap();
            assert_eq!(ik, keys[model_pos]);
            assert_eq!(&iv, model.get(&keys[model_pos]).unwrap());
        }
    }

    // Forward scan.
    {
        let mut it = make_iter();
        assert!(!it.valid());
        it.seek_to_first();
        for (k, v) in model {
            assert!(it.valid());
            let (ik, iv) = it.current().unwrap();
            assert_eq!(&ik, k);
            assert_eq!(&iv, v);
            it.advance();
        }
        assert!(!it.valid());
    }

    // Backward scan: land on the last key (if any) then walk Prev to the front.
    {
        let mut it = make_iter();
        assert!(!it.valid());
        if let Some((last_key, _)) = model.iter().next_back() {
            it.seek(last_key);
            for (k, v) in model.iter().rev() {
                assert!(it.valid());
                let (ik, iv) = it.current().unwrap();
                assert_eq!(&ik, k);
                assert_eq!(&iv, v);
                it.prev();
            }
        }
        assert!(!it.valid());
    }

    // Randomized access.
    let keys: Vec<Vec<u8>> = model.keys().cloned().collect();
    let mut it = make_iter();
    // Index into `keys`; `keys.len()` represents "off the end" / invalid (matching `data.end()`).
    let mut model_pos: usize = keys.len();
    assert!(!it.valid());

    for _ in 0..200 {
        match rnd.next_u32() % 5 {
            0 => {
                // Next.
                if it.valid() {
                    it.advance();
                    model_pos += 1;
                    check_pos(&it, &keys, model, model_pos);
                }
            }
            1 => {
                // SeekToFirst.
                it.reset();
                it.advance();
                model_pos = 0;
                check_pos(&it, &keys, model, model_pos);
            }
            2 => {
                // Seek to an existing key.
                if !keys.is_empty() {
                    let idx = (rnd.next_u32() as usize) % keys.len();
                    let key = keys[idx].clone();
                    it.seek(&key);
                    model_pos = keys.partition_point(|k| k < &key);
                    check_pos(&it, &keys, model, model_pos);
                }
            }
            3 => {
                // Prev.
                if it.valid() {
                    it.prev();
                    model_pos = if model_pos == 0 {
                        keys.len()
                    } else {
                        model_pos - 1
                    };
                    check_pos(&it, &keys, model, model_pos);
                }
            }
            _ => {
                // SeekToLast-equivalent: seek directly to the last key.
                if let Some(last) = keys.last().cloned() {
                    it.seek(&last);
                    model_pos = keys.len() - 1;
                } else {
                    it.reset();
                    model_pos = keys.len();
                }
                check_pos(&it, &keys, model, model_pos);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_test_util_basic() {
        let v = vec![
            ("abc".as_bytes(), "def".as_bytes()),
            ("abd".as_bytes(), "deg".as_bytes()),
        ];
        let mut iter = TestLdbIter::new(v);
        assert_eq!(
            iter.next(),
            Some((Vec::from("abc".as_bytes()), Vec::from("def".as_bytes())))
        );
    }

    #[test]
    fn test_test_util_ldbiter_properties() {
        time_test!();
        let v;
        {
            time_test!("init");
            v = vec![
                ("abc".as_bytes(), "def".as_bytes()),
                ("abd".as_bytes(), "deg".as_bytes()),
                ("abe".as_bytes(), "deg".as_bytes()),
                ("abf".as_bytes(), "deg".as_bytes()),
            ];
        }
        test_iterator_properties(TestLdbIter::new(v));
    }
}
