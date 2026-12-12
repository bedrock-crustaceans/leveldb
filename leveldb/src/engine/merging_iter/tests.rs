use super::*;

use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::ErrorKind;
use crate::util::poll_cursor::{Need, ReadRequest};
use crate::util::test_util::{CursorIter, TestCursor, test_iterator_properties};
use crate::util::types::FileNum;

type Child = Box<dyn PollCursor + Send + Sync>;
type Keys = &'static [&'static str];

const PAYLOAD: &[u8] = b"payload";

fn memory_child(keys: Keys) -> Child {
    let entries = keys.iter().map(|k| (k.as_bytes(), PAYLOAD)).collect();
    Box::new(TestCursor::new(entries))
}

fn merge_memory(groups: &[Keys]) -> MergingIter {
    let children = groups.iter().map(|keys| memory_child(keys)).collect();
    MergingIter::new(KeyOrder::Bytewise, children)
}

fn expected_order(groups: &[Keys]) -> Vec<Vec<u8>> {
    let mut all: Vec<Vec<u8>> = groups
        .iter()
        .flat_map(|keys| keys.iter().map(|k| k.as_bytes().to_vec()))
        .collect();
    all.sort();
    all
}

fn drain_keys(iter: &mut MergingIter) -> Vec<Vec<u8>> {
    CursorIter::wrap(iter).map(|(k, _)| k).collect()
}

fn key_here(iter: &MergingIter) -> Option<Vec<u8>> {
    iter.entry_to_vecs().map(|(k, _)| k)
}

fn key_of(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

const SCENARIOS: &[(&str, &[Keys])] = &[
    ("no children", &[]),
    (
        "single child",
        &[&["aba", "abb", "abc", "abd", "abe", "abf"]],
    ),
    (
        "two identical children",
        &[&["aba", "abb", "abc", "abd"], &["aba", "abb", "abc", "abd"]],
    ),
    (
        "interleaved pair",
        &[&["aba", "abc", "abe"], &["abb", "abd"]],
    ),
    (
        "three way",
        &[
            &["a", "d", "g", "j"],
            &["b", "e", "h"],
            &["c", "f", "i", "k", "l"],
        ],
    ),
    (
        "empty children mixed in",
        &[&[], &["m", "n"], &[], &["a"], &[]],
    ),
    ("only empty children", &[&[], &[]]),
    ("disjoint ranges", &[&["x", "y", "z"], &["a", "b", "c"]]),
    ("shared keys", &[&["a", "b", "c"], &["b", "c", "d"], &["c"]]),
];

#[test]
fn forward_scan_matches_sorted_union() {
    for (name, groups) in SCENARIOS {
        let mut iter = merge_memory(groups);
        assert_eq!(drain_keys(&mut iter), expected_order(groups), "{name}");
        assert!(healthy(&iter), "{name}");
    }
}

#[test]
fn forward_scan_yields_values_of_children() {
    let mut iter = merge_memory(&[&["k1", "k3"], &["k2"]]);
    let all: Vec<_> = CursorIter::wrap(&mut iter).collect();
    assert_eq!(all.len(), 3);
    assert!(all.iter().all(|(_, v)| v == PAYLOAD));
}

#[test]
fn backward_scan_matches_reversed_union() {
    for (name, groups) in SCENARIOS {
        let mut iter = merge_memory(groups);
        let mut seen = Vec::new();
        to_end(&mut iter);
        while let Some(key) = key_here(&iter) {
            seen.push(key);
            back(&mut iter);
        }
        let mut want = expected_order(groups);
        want.reverse();
        assert_eq!(seen, want, "{name}");
    }
}

#[test]
fn seek_lands_on_first_key_not_below_target() {
    let targets = [
        "", "0", "a", "aa", "aba", "abaa", "abc", "abd0", "b", "bb", "c", "cc", "e", "k", "l", "m",
        "n", "o", "x", "z", "zz",
    ];
    for (name, groups) in SCENARIOS {
        let model = expected_order(groups);
        for target in targets {
            let mut iter = merge_memory(groups);
            iter.seek_ge(target.as_bytes());
            let want = model.iter().find(|k| k.as_slice() >= target.as_bytes());
            assert_eq!(key_here(&iter).as_ref(), want, "{name} seek {target:?}");
            assert_eq!(iter.is_valid(), want.is_some(), "{name} seek {target:?}");
        }
    }
}

#[test]
fn seek_then_scan_continues_in_order() {
    for (name, groups) in SCENARIOS {
        let model = expected_order(groups);
        for from in 0..model.len() {
            let mut iter = merge_memory(groups);
            iter.seek_ge(&model[from]);
            let first_equal = model.iter().position(|k| *k == model[from]).unwrap();
            let mut got = vec![key_here(&iter).unwrap()];
            got.extend(drain_keys(&mut iter));
            assert_eq!(got, model[first_equal..], "{name} from {from}");
        }
    }
}

#[test]
fn seek_to_first_and_last_hit_extremes() {
    for (name, groups) in SCENARIOS {
        let model = expected_order(groups);
        let mut iter = merge_memory(groups);
        to_start(&mut iter);
        assert_eq!(key_here(&iter).as_ref(), model.first(), "{name} first");
        to_end(&mut iter);
        assert_eq!(key_here(&iter).as_ref(), model.last(), "{name} last");
    }
}

#[test]
fn reset_returns_to_before_first_entry() {
    for (name, groups) in SCENARIOS {
        let model = expected_order(groups);
        let mut iter = merge_memory(groups);
        assert!(!alive(&iter), "{name}");
        drain_keys(&mut iter);
        rewind_all(&mut iter);
        assert!(!alive(&iter), "{name}");
        assert_eq!(drain_keys(&mut iter), model, "{name}");
    }
}

#[test]
fn reset_after_seek_restarts_from_the_beginning() {
    let mut iter = merge_memory(&[&["aba", "abc", "abe"], &["abb", "abd"]]);
    assert!(fwd(&mut iter));
    assert_eq!(key_here(&iter), Some(key_of("aba")));
    hop(&mut iter, b"abd");
    assert_eq!(key_here(&iter), Some(key_of("abd")));
    hop(&mut iter, b"zzz");
    assert_eq!(key_here(&iter), None);
    rewind_all(&mut iter);
    assert!(!alive(&iter));
    assert!(fwd(&mut iter));
    assert_eq!(key_here(&iter), Some(key_of("aba")));
}

#[test]
fn iterator_contract_holds_for_two_children() {
    test_iterator_properties(merge_memory(&[&["aba", "abc"], &["abb", "abd"]]));
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Next,
    Prev,
}

#[test]
fn direction_changes_follow_a_cursor_model() {
    let scripts: &[&[Step]] = &[
        &[
            Step::Next,
            Step::Next,
            Step::Next,
            Step::Prev,
            Step::Prev,
            Step::Next,
            Step::Next,
        ],
        &[Step::Next, Step::Prev],
        &[
            Step::Next,
            Step::Next,
            Step::Prev,
            Step::Next,
            Step::Prev,
            Step::Next,
        ],
        &[
            Step::Next,
            Step::Next,
            Step::Next,
            Step::Next,
            Step::Prev,
            Step::Prev,
            Step::Prev,
            Step::Next,
            Step::Next,
        ],
    ];
    for (name, groups) in SCENARIOS {
        let model = expected_order(groups);
        let distinct = model.windows(2).all(|w| w[0] != w[1]);
        if !distinct || model.len() < 6 {
            continue;
        }
        for script in scripts {
            let mut iter = merge_memory(groups);
            let mut at: usize = 0;
            fwd(&mut iter);
            assert_eq!(key_here(&iter).as_ref(), model.first(), "{name}");
            for step in *script {
                match step {
                    Step::Next => {
                        at += 1;
                        fwd(&mut iter);
                    }
                    Step::Prev => {
                        at -= 1;
                        back(&mut iter);
                    }
                }
                assert_eq!(key_here(&iter).as_ref(), model.get(at), "{name} {script:?}");
            }
        }
    }
}

#[test]
fn prev_after_seek_steps_to_predecessor() {
    let groups: &[Keys] = &[&["a", "c", "e"], &["b", "d"]];
    let model = expected_order(groups);
    for at in 1..model.len() {
        let mut iter = merge_memory(groups);
        iter.seek_ge(&model[at]);
        assert!(back(&mut iter));
        assert_eq!(key_here(&iter).as_ref(), Some(&model[at - 1]));
        iter.seek_ge(&model[at]);
        assert!(back(&mut iter));
        assert_eq!(key_here(&iter).as_ref(), Some(&model[at - 1]));
    }
}

#[test]
fn seek_after_seek_to_last_keeps_reverse_working() {
    let mut iter = merge_memory(&[&["a", "c"], &["b"]]);
    to_end(&mut iter);
    assert_eq!(key_here(&iter), Some(key_of("c")));
    hop(&mut iter, b"c");
    assert_eq!(key_here(&iter), Some(key_of("c")));
    assert!(back(&mut iter));
    assert_eq!(key_here(&iter), Some(key_of("b")));
}

#[test]
fn walking_back_from_the_front_invalidates_and_stays_invalid() {
    let mut iter = merge_memory(&[&["a", "c"], &["b", "d"]]);
    to_end(&mut iter);
    to_start(&mut iter);
    assert_eq!(key_here(&iter), Some(key_of("a")));
    assert!(!back(&mut iter));
    assert!(!alive(&iter));
    assert!(!fwd(&mut iter));
    assert!(!back(&mut iter));
    to_start(&mut iter);
    assert_eq!(key_here(&iter), Some(key_of("a")));
    rewind_all(&mut iter);
    assert_eq!(drain_keys(&mut iter).len(), 4);
}

#[test]
fn running_past_the_end_invalidates_and_stays_invalid() {
    let mut iter = merge_memory(&[&["b", "d"], &["a", "c"]]);
    assert_eq!(drain_keys(&mut iter).len(), 4);
    assert!(!alive(&iter));
    assert!(!fwd(&mut iter));
    assert!(!back(&mut iter));
    assert_eq!(drain_keys(&mut iter), Vec::<Vec<u8>>::new());
    rewind_all(&mut iter);
    assert_eq!(drain_keys(&mut iter).len(), 4);
}

struct FaultyChild {
    keys: Vec<Vec<u8>>,
    pos: Option<usize>,
    spent: bool,
    poison_from: Vec<u8>,
    poisoned: bool,
}

impl FaultyChild {
    fn boxed(keys: &[&str], poison_from: &str) -> Child {
        Box::new(FaultyChild {
            keys: keys.iter().map(|k| k.as_bytes().to_vec()).collect(),
            pos: None,
            spent: false,
            poison_from: poison_from.as_bytes().to_vec(),
            poisoned: false,
        })
    }

    fn land(&mut self, pos: Option<usize>) {
        self.poisoned |= pos.is_some_and(|p| self.keys[p] >= self.poison_from);
        self.pos = pos.filter(|_| !self.poisoned);
        self.spent = self.pos.is_none();
    }
}

impl EntryCursor for FaultyChild {
    fn is_valid(&self) -> bool {
        self.pos.is_some()
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.pos.map(|p| (self.keys[p].as_slice(), &[][..]))
    }

    fn rewind(&mut self) {
        self.pos = None;
        self.spent = false;
    }

    fn failure(&self) -> crate::util::error::Result<()> {
        if self.poisoned {
            crate::util::error::err(ErrorKind::Corruption, "injected fault")
        } else {
            Ok(())
        }
    }
}

impl PollCursor for FaultyChild {
    fn poll_step_forward(&mut self) -> Polled {
        if !self.spent {
            let next = self.pos.map_or(0, |p| p + 1);
            self.land(Some(next).filter(|&p| p < self.keys.len()));
        }
        Ok(())
    }

    fn poll_seek_ge(&mut self, key: &[u8]) -> Polled {
        let pos = self.keys.iter().position(|k| k.as_slice() >= key);
        self.land(pos);
        Ok(())
    }

    fn poll_step_back(&mut self) -> Polled {
        if let Some(p) = self.pos {
            self.land(p.checked_sub(1));
        }
        Ok(())
    }

    fn poll_seek_last(&mut self) -> Polled {
        self.land(self.keys.len().checked_sub(1));
        Ok(())
    }

    fn supply(&mut self, _supplied: Result<Supplied>) -> Polled {
        Ok(())
    }
}

fn healthy_plus_faulty() -> MergingIter {
    MergingIter::new(
        KeyOrder::Bytewise,
        vec![
            memory_child(&["a", "c", "e"]),
            FaultyChild::boxed(&["b", "d", "f"], "d"),
        ],
    )
}

fn assert_halted_with_corruption(iter: &MergingIter) {
    assert!(!alive(iter));
    assert_eq!(iter.failure().unwrap_err().kind(), ErrorKind::Corruption);
}

#[test]
fn child_fault_ends_forward_scan_and_sticks() {
    let mut iter = healthy_plus_faulty();
    assert_eq!(drain_keys(&mut iter), vec![b"a".to_vec(), b"b".to_vec()]);
    assert_halted_with_corruption(&iter);

    rewind_all(&mut iter);
    assert_halted_with_corruption(&iter);
    to_start(&mut iter);
    assert_halted_with_corruption(&iter);
    hop(&mut iter, b"a");
    assert_halted_with_corruption(&iter);
    assert!(!fwd(&mut iter));
    assert_halted_with_corruption(&iter);
}

#[test]
fn child_fault_is_reported_by_seeks() {
    let mut by_key = healthy_plus_faulty();
    by_key.seek_ge(b"c");
    assert_halted_with_corruption(&by_key);

    let mut by_last = healthy_plus_faulty();
    by_last.seek_last();
    assert_halted_with_corruption(&by_last);
}

#[test]
fn child_fault_ends_backward_step() {
    let mut iter = MergingIter::new(
        KeyOrder::Bytewise,
        vec![
            memory_child(&["a", "c", "e"]),
            FaultyChild::boxed(&["b", "d"], "b"),
        ],
    );
    hop(&mut iter, b"e");
    assert_eq!(key_here(&iter), Some(key_of("e")));
    assert!(healthy(&iter));
    assert!(!back(&mut iter));
    assert_halted_with_corruption(&iter);
}

enum Pending {
    Advance,
    Seek(Vec<u8>),
    Prev,
    Last,
}

struct BlockingChild {
    inner: TestCursor<'static>,
    pending: Option<Pending>,
}

impl BlockingChild {
    fn boxed(keys: Keys) -> Child {
        let entries = keys.iter().map(|k| (k.as_bytes(), PAYLOAD)).collect();
        Box::new(BlockingChild {
            inner: TestCursor::new(entries),
            pending: None,
        })
    }

    fn park(&mut self, op: Pending) -> Polled {
        self.pending = Some(op);
        Err(Need::Block {
            file: FileNum::of(1),
            request: ReadRequest { offset: 0, len: 0 },
            verify: false,
        })
    }
}

impl EntryCursor for BlockingChild {
    fn is_valid(&self) -> bool {
        self.inner.is_valid()
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.inner.entry()
    }

    fn rewind(&mut self) {
        self.inner.rewind();
    }
}

impl PollCursor for BlockingChild {
    fn poll_step_forward(&mut self) -> Polled {
        self.park(Pending::Advance)
    }

    fn poll_seek_ge(&mut self, key: &[u8]) -> Polled {
        self.park(Pending::Seek(key.to_vec()))
    }

    fn poll_step_back(&mut self) -> Polled {
        self.park(Pending::Prev)
    }

    fn poll_seek_last(&mut self) -> Polled {
        self.park(Pending::Last)
    }

    fn supply(&mut self, _supplied: Result<Supplied>) -> Polled {
        match self.pending.take().expect("a read was requested") {
            Pending::Advance => {
                self.inner.step_forward();
            }
            Pending::Seek(key) => self.inner.seek_ge(&key),
            Pending::Prev => {
                self.inner.step_back();
            }
            Pending::Last => self.inner.seek_last(),
        }
        Ok(())
    }
}

const BLOCKING_GROUPS: &[Keys] = &[
    &["a", "d", "g", "j"],
    &["b", "e", "h"],
    &["c", "f", "i", "k", "l"],
];

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn drive_to_completion(iter: &mut MergingIter, mut poll: Polled) -> usize {
    let mut reads = 0;
    while poll.is_err() {
        reads += 1;
        poll = iter.supply(Err(crate::util::error::mismatch()));
    }
    reads
}

#[test]
fn blocking_children_behave_like_in_memory_children() {
    for seed in [1_u64, 99, 0xdead_beef, 2024] {
        let mut direct = merge_memory(BLOCKING_GROUPS);
        let mut polled = MergingIter::new(
            KeyOrder::Bytewise,
            BLOCKING_GROUPS
                .iter()
                .map(|k| BlockingChild::boxed(k))
                .collect(),
        );
        let mut rng = seed;
        let mut reads = 0;
        for step in 0..300 {
            let roll = xorshift(&mut rng);
            let target = [b'a' + u8::try_from((roll >> 20) % 13).unwrap()];
            let poll = match roll % 9 {
                0..=2 => {
                    direct.step_forward();
                    polled.poll_step_forward()
                }
                3 | 4 => {
                    direct.step_back();
                    polled.poll_step_back()
                }
                5 | 6 => {
                    direct.seek_ge(&target);
                    polled.poll_seek_ge(&target)
                }
                7 => {
                    direct.seek_last();
                    polled.poll_seek_last()
                }
                _ => {
                    direct.rewind();
                    polled.rewind();
                    Ok(())
                }
            };
            reads += drive_to_completion(&mut polled, poll);
            assert_eq!(
                direct.is_valid(),
                polled.is_valid(),
                "seed {seed} step {step}"
            );
            assert_eq!(
                direct.entry_to_vecs(),
                polled.entry_to_vecs(),
                "seed {seed} step {step}"
            );
        }
        assert!(reads > 0);
    }
}

fn fwd(iter: &mut MergingIter) -> bool {
    iter.step_forward()
}

fn back(iter: &mut MergingIter) -> bool {
    iter.step_back()
}

fn to_end(iter: &mut MergingIter) {
    iter.seek_last();
}

fn to_start(iter: &mut MergingIter) {
    iter.seek_first();
}

fn rewind_all(iter: &mut MergingIter) {
    iter.rewind();
}

fn hop(iter: &mut MergingIter, target: &[u8]) {
    iter.seek_ge(target);
}

fn alive(iter: &MergingIter) -> bool {
    iter.is_valid()
}

fn healthy(iter: &MergingIter) -> bool {
    iter.failure().is_ok()
}

#[test]
#[ignore = "timing probe for the compaction merge path, run with --release --nocapture"]
fn merge_poll_throughput() {
    let keys: &'static [Vec<u8>] = Box::leak(
        (0..200_000u32)
            .map(|i| format!("key{i:08}").into_bytes())
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    );
    let groups = 4;
    let mut best = std::time::Duration::MAX;
    for _ in 0..5 {
        let children: Vec<Child> = (0..groups)
            .map(|g| {
                let entries = keys
                    .iter()
                    .skip(g)
                    .step_by(groups)
                    .map(|k| (k.as_slice(), PAYLOAD))
                    .collect();
                Box::new(TestCursor::new(entries)) as Child
            })
            .collect();
        let mut iter = MergingIter::new(KeyOrder::Bytewise, children);
        let start = std::time::Instant::now();
        let mut count = 0usize;
        while iter.poll_step_forward().is_ok() && iter.is_valid() {
            count += 1;
        }
        best = best.min(start.elapsed());
        assert_eq!(count, keys.len());
    }
    println!("merge_poll_throughput best {best:?}");
}

#[test]
fn memtable_children_fail_instead_of_panicking_when_polled_without_memtables() {
    let mut iter = MergingIter::with_memtables(KeyOrder::Bytewise, &[0], Vec::new());
    assert!(iter.poll_step_forward().is_ok());
    assert!(!iter.is_valid());
    assert_eq!(iter.failure().unwrap_err().kind(), ErrorKind::Internal);
}
