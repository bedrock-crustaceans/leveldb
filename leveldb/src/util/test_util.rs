use crate::util::cmp::{BytewiseComparator, Comparator};
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::Result;
use crate::util::poll_cursor::{Need, PollCursor, Polled, Supplied};

use std::collections::BTreeMap;

pub type Pair = (Vec<u8>, Vec<u8>);

pub fn pair(key: &[u8], value: &[u8]) -> Pair {
    (key.to_vec(), value.to_vec())
}

/// An in-memory iterator over entries sorted by key.
pub struct TestCursor<'a> {
    entries: Vec<(&'a [u8], &'a [u8])>,
    cursor: Cursor,
}

#[derive(Clone, Copy)]
enum Cursor {
    Fresh,
    At(usize),
    Done,
}

impl<'a> TestCursor<'a> {
    pub fn new(entries: Vec<(&'a [u8], &'a [u8])>) -> TestCursor<'a> {
        TestCursor {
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

impl EntryCursor for TestCursor<'_> {
    fn is_valid(&self) -> bool {
        matches!(self.cursor, Cursor::At(_))
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        match self.cursor {
            Cursor::At(i) => self.entries.get(i).copied(),
            _ => None,
        }
    }

    fn rewind(&mut self) {
        self.cursor = Cursor::Fresh;
    }
}

impl PollCursor for TestCursor<'_> {
    fn poll_step_forward(&mut self) -> Polled {
        match self.cursor {
            Cursor::Fresh => self.land(Some(0)),
            Cursor::At(i) => self.land(i.checked_add(1)),
            Cursor::Done => {}
        }
        Ok(())
    }

    fn poll_seek_ge(&mut self, key: &[u8]) -> Polled {
        let index = self
            .entries
            .iter()
            .position(|(k, _)| BytewiseComparator.compare(k, key).is_ge());
        self.land(index);
        Ok(())
    }

    fn poll_step_back(&mut self) -> Polled {
        if let Cursor::At(i) = self.cursor {
            self.land(i.checked_sub(1));
        }
        Ok(())
    }

    fn poll_seek_last(&mut self) -> Polled {
        self.land(self.entries.len().checked_sub(1));
        Ok(())
    }

    fn supply(&mut self, _supplied: Result<Supplied>) -> Polled {
        Ok(())
    }
}

/// Adapts an `BlockingCursor` to `std::iter::Iterator`.
pub struct CursorIter<'a, It: 'a> {
    inner: &'a mut It,
}

impl<'a, It: BlockingCursor> CursorIter<'a, It> {
    pub fn wrap(it: &'a mut It) -> CursorIter<'a, It> {
        CursorIter { inner: it }
    }
}

impl<It: BlockingCursor> Iterator for CursorIter<'_, It> {
    type Item = Pair;

    fn next(&mut self) -> Option<Pair> {
        BlockingCursor::next_entry(self.inner)
    }
}

fn collect_forward<It: BlockingCursor>(it: &mut It) -> Vec<Pair> {
    it.rewind();
    CursorIter::wrap(it).collect()
}

/// Checks that an iterator with exactly four entries obeys the cursor contract in every
/// direction and at both ends.
pub fn test_iterator_properties<It: BlockingCursor>(mut it: It) {
    assert!(!it.is_valid());
    let entries = collect_forward(&mut it);
    assert_eq!(entries.len(), 4);
    assert!(!it.is_valid());
    assert!(!it.step_forward());
    assert!(!it.step_back());

    let at = |it: &It, i: usize| assert_eq!(it.entry_to_vecs().as_ref(), entries.get(i));

    it.rewind();
    assert!(!it.is_valid());
    for i in 0..4 {
        assert!(it.step_forward());
        at(&it, i);
    }

    for i in (0..3).rev() {
        assert!(it.step_back());
        at(&it, i);
    }
    assert!(!it.step_back());
    assert!(!it.is_valid());
    assert!(!it.step_forward());

    for (i, (key, _)) in entries.iter().enumerate() {
        it.seek_ge(key);
        at(&it, i);
    }
    let mut beyond = entries[3].0.clone();
    beyond.push(0xff);
    it.seek_ge(&beyond);
    assert!(!it.is_valid());
    assert!(!it.step_forward());

    it.rewind();
    assert!(!it.step_back());
    assert!(it.step_forward());
    at(&it, 0);

    it.seek_last();
    at(&it, 3);
    it.seek_ge(&entries[1].0);
    assert!(it.step_back());
    at(&it, 0);
    assert!(!it.step_back());
    assert!(it.failure().is_ok());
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
pub fn test_iterator_matches_model<It: BlockingCursor>(
    model: &BTreeMap<Vec<u8>, Vec<u8>>,
    mut make_iter: impl FnMut() -> It,
    rnd: &mut rand::rngs::StdRng,
) {
    use rand::Rng;

    let expected: Vec<Pair> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();

    let mut it = make_iter();
    assert!(!it.is_valid());
    assert_eq!(collect_forward(&mut it), expected);

    let mut it = make_iter();
    if let Some((last, _)) = expected.last() {
        it.seek_ge(last);
    }
    let mut backward = Vec::new();
    while let Some(entry) = it.entry_to_vecs() {
        backward.push(entry);
        it.step_back();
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
            Step::Advance if it.is_valid() => {
                it.step_forward();
                at += 1;
            }
            Step::Prev if it.is_valid() => {
                it.step_back();
                at = at.checked_sub(1).unwrap_or(expected.len());
            }
            Step::SeekFirst => {
                it.rewind();
                it.step_forward();
                at = 0;
            }
            Step::SeekExisting if !expected.is_empty() => {
                let target = (rnd.next_u32() as usize) % expected.len();
                it.seek_ge(&expected[target].0);
                at = target;
            }
            Step::SeekLast => {
                it.seek_last();
                at = expected.len().saturating_sub(1);
                if expected.is_empty() {
                    it.rewind();
                    at = 0;
                }
            }
            _ => continue,
        }
        match expected.get(at) {
            Some(entry) => assert_eq!(it.entry_to_vecs().as_ref(), Some(entry), "{step:?} at {at}"),
            None => assert!(!it.is_valid(), "{step:?} should leave the cursor invalid"),
        }
    }
}

/// Drives a [`PollCursor`] to completion, answering every need with `resolver` and counting them.
pub struct Driven<C, R> {
    pub cursor: C,
    pub needs: usize,
    resolver: R,
}

impl<C: PollCursor, R: Fn(&Need) -> Result<Supplied>> Driven<C, R> {
    pub fn new(cursor: C, resolver: R) -> Driven<C, R> {
        Driven {
            cursor,
            needs: 0,
            resolver,
        }
    }

    fn settle(&mut self, mut poll: Polled) {
        while let Err(need) = poll {
            self.needs += 1;
            poll = self.cursor.supply((self.resolver)(&need));
        }
    }
}

impl<C: PollCursor, R: Fn(&Need) -> Result<Supplied>> EntryCursor for Driven<C, R> {
    fn is_valid(&self) -> bool {
        self.cursor.is_valid()
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.cursor.entry()
    }

    fn rewind(&mut self) {
        self.cursor.rewind();
    }

    fn failure(&self) -> Result<()> {
        self.cursor.failure()
    }
}

impl<C: PollCursor, R: Fn(&Need) -> Result<Supplied>> BlockingCursor for Driven<C, R> {
    fn step_forward(&mut self) -> bool {
        let poll = self.cursor.poll_step_forward();
        self.settle(poll);
        self.cursor.is_valid()
    }

    fn seek_ge(&mut self, key: &[u8]) {
        let poll = self.cursor.poll_seek_ge(key);
        self.settle(poll);
    }

    fn seek_last(&mut self) {
        let poll = self.cursor.poll_seek_last();
        self.settle(poll);
    }

    fn step_back(&mut self) -> bool {
        let poll = self.cursor.poll_step_back();
        self.settle(poll);
        self.cursor.is_valid()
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
        let mut it = TestCursor::new(ENTRIES.to_vec());
        assert_eq!(it.next_entry(), Some((b"abc".to_vec(), b"def".to_vec())));
        assert_eq!(CursorIter::wrap(&mut it).count(), 3);
    }

    #[test]
    fn satisfies_the_iterator_contract() {
        test_iterator_properties(TestCursor::new(ENTRIES.to_vec()));
    }
}
