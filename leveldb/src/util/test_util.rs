use crate::engine::sansio::{Poll, PollIterator, Supplied};
use crate::util::cmp::{Cmp, DefaultCmp};
use crate::util::error::Result;
use crate::util::iterator::LdbIterator;

use std::collections::BTreeMap;

type Pair = (Vec<u8>, Vec<u8>);

/// An in-memory iterator over entries sorted by key.
pub struct TestLdbIter<'a> {
    entries: Vec<(&'a [u8], &'a [u8])>,
    cursor: Cursor,
}

#[derive(Clone, Copy)]
enum Cursor {
    Fresh,
    At(usize),
    Done,
}

impl<'a> TestLdbIter<'a> {
    pub fn new(entries: Vec<(&'a [u8], &'a [u8])>) -> TestLdbIter<'a> {
        TestLdbIter {
            entries,
            cursor: Cursor::Fresh,
        }
    }

    fn land(&mut self, index: Option<usize>) {
        self.cursor = match index {
            Some(i) if i < self.entries.len() => Cursor::At(i),
            _ => Cursor::Done,
        };
    }
}

impl PollIterator for TestLdbIter<'_> {
    fn poll_advance(&mut self) -> Poll {
        match self.cursor {
            Cursor::Fresh => self.land(Some(0)),
            Cursor::At(i) => self.land(i.checked_add(1)),
            Cursor::Done => {}
        }
        Ok(())
    }

    fn poll_seek(&mut self, key: &[u8]) -> Poll {
        let index = self
            .entries
            .iter()
            .position(|(k, _)| DefaultCmp.cmp(k, key).is_ge());
        self.land(index);
        Ok(())
    }

    fn poll_prev(&mut self) -> Poll {
        if let Cursor::At(i) = self.cursor {
            self.land(i.checked_sub(1));
        }
        Ok(())
    }

    fn poll_seek_to_last(&mut self) -> Poll {
        self.land(self.entries.len().checked_sub(1));
        Ok(())
    }

    fn supply(&mut self, _supplied: Result<Supplied>) -> Poll {
        Ok(())
    }

    fn rewind(&mut self) {
        self.cursor = Cursor::Fresh;
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match self.cursor {
            Cursor::At(i) => self.entries.get(i).copied(),
            _ => None,
        }
    }

    fn is_valid(&self) -> bool {
        matches!(self.cursor, Cursor::At(_))
    }
}

/// Adapts an `LdbIterator` to `std::iter::Iterator`.
pub struct LdbIteratorIter<'a, It: 'a> {
    inner: &'a mut It,
}

impl<'a, It: LdbIterator> LdbIteratorIter<'a, It> {
    pub fn wrap(it: &'a mut It) -> LdbIteratorIter<'a, It> {
        LdbIteratorIter { inner: it }
    }
}

impl<It: LdbIterator> Iterator for LdbIteratorIter<'_, It> {
    type Item = Pair;

    fn next(&mut self) -> Option<Pair> {
        LdbIterator::next(self.inner)
    }
}

fn collect_forward<It: LdbIterator>(it: &mut It) -> Vec<Pair> {
    it.reset();
    LdbIteratorIter::wrap(it).collect()
}

/// Checks that an iterator with exactly four entries obeys the cursor contract in every
/// direction and at both ends.
pub fn test_iterator_properties<It: LdbIterator>(mut it: It) {
    assert!(!it.valid());
    let entries = collect_forward(&mut it);
    assert_eq!(entries.len(), 4);
    assert!(!it.valid());
    assert!(!it.advance());
    assert!(!it.prev());

    let at = |it: &It, i: usize| assert_eq!(it.current().as_ref(), entries.get(i));

    it.reset();
    assert!(!it.valid());
    for i in 0..4 {
        assert!(it.advance());
        at(&it, i);
    }

    for i in (0..3).rev() {
        assert!(it.prev());
        at(&it, i);
    }
    assert!(!it.prev());
    assert!(!it.valid());
    assert!(!it.advance());

    for (i, (key, _)) in entries.iter().enumerate() {
        it.seek(key);
        at(&it, i);
    }
    let mut beyond = entries[3].0.clone();
    beyond.push(0xff);
    it.seek(&beyond);
    assert!(!it.valid());
    assert!(!it.advance());

    it.reset();
    assert!(!it.prev());
    assert!(it.advance());
    at(&it, 0);

    it.seek_to_last();
    at(&it, 3);
    it.seek(&entries[1].0);
    assert!(it.prev());
    at(&it, 0);
    assert!(!it.prev());
    assert!(it.status().is_ok());
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Advance,
    Prev,
    SeekFirst,
    SeekExisting,
    SeekLast,
}

/// Replays 200 random steps against a sorted model and compares the iterator after each one,
/// after a full forward and a full backward scan. `make_iter` must return a fresh iterator over
/// the model's entries on each call. Only existing keys are seeked.
pub fn test_iterator_matches_model<It: LdbIterator>(
    model: &BTreeMap<Vec<u8>, Vec<u8>>,
    mut make_iter: impl FnMut() -> It,
    rnd: &mut crate::rand::rngs::StdRng,
) {
    use crate::rand::Rng;

    let expected: Vec<Pair> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();

    let mut it = make_iter();
    assert!(!it.valid());
    assert_eq!(collect_forward(&mut it), expected);

    let mut it = make_iter();
    if let Some((last, _)) = expected.last() {
        it.seek(last);
    }
    let mut backward = Vec::new();
    while let Some(entry) = it.current() {
        backward.push(entry);
        it.prev();
    }
    backward.reverse();
    assert_eq!(backward, expected);

    let mut it = make_iter();
    let mut at = expected.len();
    for _ in 0..200 {
        let step = match rnd.next_u32() % 5 {
            0 => Step::Advance,
            1 => Step::SeekFirst,
            2 => Step::SeekExisting,
            3 => Step::Prev,
            _ => Step::SeekLast,
        };
        match step {
            Step::Advance if it.valid() => {
                it.advance();
                at += 1;
            }
            Step::Prev if it.valid() => {
                it.prev();
                at = at.checked_sub(1).unwrap_or(expected.len());
            }
            Step::SeekFirst => {
                it.reset();
                it.advance();
                at = 0;
            }
            Step::SeekExisting if !expected.is_empty() => {
                let target = (rnd.next_u32() as usize) % expected.len();
                it.seek(&expected[target].0);
                at = target;
            }
            Step::SeekLast => {
                it.seek_to_last();
                at = expected.len().saturating_sub(1);
                if expected.is_empty() {
                    it.reset();
                    at = 0;
                }
            }
            _ => continue,
        }
        match expected.get(at) {
            Some(entry) => assert_eq!(it.current().as_ref(), Some(entry), "{step:?} at {at}"),
            None => assert!(!it.valid(), "{step:?} should leave the cursor invalid"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENTRIES: [(&[u8], &[u8]); 4] = [
        (b"abc", b"def"),
        (b"abd", b"deg"),
        (b"abe", b"deg"),
        (b"abf", b"deg"),
    ];

    #[test]
    fn iterates_in_order() {
        let mut it = TestLdbIter::new(ENTRIES.to_vec());
        assert_eq!(it.next(), Some((b"abc".to_vec(), b"def".to_vec())));
        assert_eq!(LdbIteratorIter::wrap(&mut it).count(), 3);
    }

    #[test]
    fn satisfies_the_iterator_contract() {
        test_iterator_properties(TestLdbIter::new(ENTRIES.to_vec()));
    }
}
