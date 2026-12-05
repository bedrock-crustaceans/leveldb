use super::*;

use crate::engine::sansio::{Need, ReadRequest};
use crate::util::error::ErrorKind;
use crate::util::iterator::LdbIterator;
use crate::util::test_util::{LdbIteratorIter, TestLdbIter, test_iterator_properties};
use crate::util::types::FileNum;

fn abc_entries() -> TestLdbIter<'static> {
    let keys = [
        "aba", "abb", "abc", "abd", "abe", "abf", "abg", "abh", "abi", "abj", "abk", "abl", "abm",
        "abn", "abo", "abp", "abq", "abr", "abs", "abt", "abu", "abv", "abw", "abx", "aby", "abz",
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

    let mut miter = MergingIter::new(Comparator::Bytewise, vec![Box::new(iter), Box::new(iter2)]);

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

    let mut miter = MergingIter::new(Comparator::Bytewise, vec![Box::new(iter), Box::new(iter2)]);

    let first = miter.next();
    let second = miter.next();
    let third = miter.next();
    eprintln!("{first:?} {second:?} {third:?}");

    assert_ne!(first, third);
    assert!(miter.prev());
    assert_eq!(second, miter.current());
    assert!(miter.prev());
    assert_eq!(first, miter.current());
    assert!(miter.advance());
    assert_eq!(second, miter.current());
    assert!(miter.advance());
    assert_eq!(third, miter.current());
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
