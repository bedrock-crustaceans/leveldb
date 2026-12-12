use super::*;
use crate::options;
use crate::util::cmp::{Comparator, KeyOrder};
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::key_types::Tag;
use crate::util::test_util::{CursorIter, test_iterator_properties};
use std::collections::BTreeMap;

const PUT: ValueType = ValueType::Value;
const DEL: ValueType = ValueType::Deletion;

struct Walker {
    tables: Memtables,
    inner: MemCursor,
}

type Entry<'a> = (&'a [u8], &'a [u8]);

fn walker(table: MemTable) -> Walker {
    Walker {
        tables: Memtables::new(table),
        inner: MemCursor::new(0),
    }
}

impl EntryCursor for Walker {
    fn is_valid(&self) -> bool {
        self.inner.is_valid()
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.inner.entry()
    }

    fn rewind(&mut self) {
        self.inner.rewind();
    }

    fn failure(&self) -> Result<()> {
        self.inner.failure()
    }
}

impl BlockingCursor for Walker {
    fn step_forward(&mut self) -> bool {
        self.inner.step_forward(Some(&self.tables));
        self.inner.is_valid()
    }

    fn seek_ge(&mut self, key: &[u8]) {
        self.inner.seek_ge(Some(&self.tables), key);
    }

    fn step_back(&mut self) -> bool {
        self.inner.step_back(Some(&self.tables));
        self.inner.is_valid()
    }

    fn seek_last(&mut self) {
        self.inner.seek_last(Some(&self.tables));
    }
}

fn empty_table() -> MemTable {
    MemTable::new(options::for_test().cmp)
}

fn put(table: &mut MemTable, seq: u64, kind: ValueType, key: &[u8], value: &[u8]) -> bool {
    table.add(SequenceNumber::of(seq), kind, key, value)
}

fn probe(key: &[u8], seq: u64) -> LookupKey {
    LookupKey::new(key, SequenceNumber::of(seq))
}

fn hit(value: &str) -> LookupResult {
    LookupResult::Value(value.as_bytes().to_vec())
}

fn table_from(rows: &[(u64, ValueType, &str, &str)]) -> MemTable {
    let mut table = empty_table();
    for &(seq, kind, key, value) in rows {
        assert!(put(&mut table, seq, kind, key.as_bytes(), value.as_bytes()));
    }
    table
}

fn sample_rows() -> [(u64, ValueType, &'static str, &'static str); 5] {
    [
        (30, PUT, "mango", "m-old"),
        (35, PUT, "mango", "m-new"),
        (36, PUT, "melon", "melon-v"),
        (37, DEL, "mint", "ignored"),
        (38, PUT, "mocha", "mocha-v"),
    ]
}

fn internal_key(user: &str, seq: u64) -> Vec<u8> {
    let mut out = user.as_bytes().to_vec();
    out.push(1);
    out.extend_from_slice(&seq.to_le_bytes()[..7]);
    out
}

fn split(ikey: &[u8]) -> (Vec<u8>, u64) {
    let parsed = InternalKey::from_bytes(ikey);
    (
        parsed.user_key().as_bytes().to_vec(),
        parsed.tag().unwrap().seq().get(),
    )
}

fn current_split(cur: &impl BlockingCursor) -> Option<(Vec<u8>, u64)> {
    cur.key().map(split)
}

fn current_user(cur: &impl BlockingCursor) -> Option<Vec<u8>> {
    current_split(cur).map(|(user, _)| user)
}

fn seek_user(cur: &mut Walker, user: &[u8]) {
    let key = LookupKey::new(user, SequenceNumber::MAX);
    cur.seek_ge(key.internal_key().as_bytes());
}

fn letter_table() -> MemTable {
    let mut table = empty_table();
    for (n, letter) in ('a'..='z').enumerate() {
        let key = format!("ab{letter}");
        assert!(put(&mut table, n as u64 + 1, PUT, key.as_bytes(), b"def"));
    }
    table
}

#[test]
fn tag_decodes_sequence_and_kind() {
    for seq in [0u64, 1, 12345, 1 << 40] {
        let tag = Tag::from_raw((seq << 8) | 1);
        assert_eq!(tag.value_type(), Some(PUT));
        assert_eq!(tag.seq(), SequenceNumber::of(seq));
    }
    let deleted = Tag::from_raw(77 << 8);
    assert_eq!(deleted.value_type(), Some(DEL));
    assert_eq!(deleted.seq(), SequenceNumber::of(77));
}

#[test]
fn single_entry_is_stored_as_internal_key_plus_value() {
    let mut table = empty_table();
    assert!(put(&mut table, 9, PUT, b"zed", b"payload"));

    let expected = internal_key("zed", 9);
    let (stored_key, stored_value) = table.entries().next().unwrap();
    assert_eq!(stored_key, expected.as_slice());
    assert_eq!(stored_value, b"payload");
    assert_eq!(table.entries().count(), 1);

    let mut cur = walker(table);
    assert!(cur.step_forward());
    assert_eq!(cur.key().unwrap(), expected.as_slice());
}

#[test]
fn lookups_pick_the_newest_visible_version() {
    let table = table_from(&sample_rows());
    let cases = [
        ("mango", 29, LookupResult::NotFound),
        ("mocha", 29, LookupResult::NotFound),
        ("mango", 31, hit("m-old")),
        ("mango", 35, hit("m-new")),
        ("mango", 1000, hit("m-new")),
        ("mint", 37, LookupResult::Deleted),
        ("mint", 36, LookupResult::NotFound),
        ("mocha", 99, hit("mocha-v")),
        ("absent", 99, LookupResult::NotFound),
    ];
    for (key, seq, expected) in cases {
        assert_eq!(
            table.get(&probe(key.as_bytes(), seq)),
            expected,
            "{key}@{seq}"
        );
    }
}

#[test]
fn rejected_duplicate_keeps_original_value() {
    let mut table = empty_table();
    assert!(put(&mut table, 4, PUT, b"dup", b"one"));
    assert!(!put(&mut table, 4, PUT, b"dup", b"two"));
    assert!(put(&mut table, 5, PUT, b"dup", b"three"));

    assert_eq!(table.len(), 2);
    assert_eq!(table.get(&probe(b"dup", 4)), hit("one"));
    assert_eq!(table.get(&probe(b"dup", 5)), hit("three"));
}

#[test]
fn cursor_is_unpositioned_until_advanced_and_rewinds() {
    let mut cur = walker(table_from(&sample_rows()));
    assert!(!cur.is_valid(), "cursor should be parked");
    assert_eq!(cur.entry(), None);

    assert!(cur.step_forward());
    assert_eq!(current_split(&cur), Some((b"mango".to_vec(), 35)));

    cur.rewind();
    assert!(!cur.is_valid(), "cursor should be parked");
    assert!(cur.step_forward());
    assert_eq!(current_split(&cur), Some((b"mango".to_vec(), 35)));
}

#[test]
fn seek_lands_on_first_entry_not_before_target() {
    let mut cur = walker(table_from(&sample_rows()));
    assert!(!cur.is_valid(), "cursor should be parked");

    let cases: [(&[u8], Option<Entry>); 6] = [
        (b"mango", Some((b"mango", b"m-new"))),
        (b"melon", Some((b"melon", b"melon-v"))),
        (b"men", Some((b"mint", b"ignored"))),
        (b"a", Some((b"mango", b"m-new"))),
        (b"mocha", Some((b"mocha", b"mocha-v"))),
        (b"zzz", None),
    ];
    for (target, expected) in cases {
        seek_user(&mut cur, target);
        let got = cur.entry().map(|(k, v)| (split(k).0, v.to_vec()));
        let want = expected.map(|(k, v)| (k.to_vec(), v.to_vec()));
        assert_eq!(got, want, "seek {:?}", String::from_utf8_lossy(target));
    }
}

#[test]
fn forward_iteration_yields_newest_version_first_within_a_key() {
    let mut cur = walker(table_from(&sample_rows()));
    let values: Vec<Vec<u8>> = CursorIter::wrap(&mut cur).map(|(_, v)| v).collect();
    let want: Vec<&[u8]> = vec![b"m-new", b"m-old", b"melon-v", b"ignored", b"mocha-v"];
    assert_eq!(values, want);
}

#[test]
fn stepping_forward_then_backward_retraces_entries() {
    let mut cur = walker(table_from(&sample_rows()));
    let order = [
        (b"mango".to_vec(), 35),
        (b"mango".to_vec(), 30),
        (b"melon".to_vec(), 36),
    ];

    for expected in &order {
        assert!(cur.step_forward());
        assert_eq!(current_split(&cur).as_ref(), Some(expected));
    }
    for expected in order.iter().rev().skip(1) {
        assert!(cur.step_back());
        assert_eq!(current_split(&cur).as_ref(), Some(expected));
    }
    assert!(!cur.step_back());
    assert!(!cur.is_valid(), "cursor should be parked");
}

#[test]
fn cursor_satisfies_generic_iterator_properties() {
    let table = table_from(&[
        (11, PUT, "kiwi", "a"),
        (12, PUT, "lime", "b"),
        (13, PUT, "lychee", "c"),
        (14, PUT, "papaya", "d"),
    ]);
    test_iterator_properties(walker(table));
}

#[test]
fn model_check_across_length_prefix_boundaries() {
    let key_sizes = [4usize, 117, 118, 119, 126, 127, 128, 129, 255, 256, 400];
    let value_sizes = [0usize, 1, 126, 127, 128, 130, 16382, 16383, 16385];

    let mut table = empty_table();
    let mut model: BTreeMap<(Vec<u8>, std::cmp::Reverse<u64>), Vec<u8>> = BTreeMap::new();
    let mut seq = 100;
    for (ki, &key_size) in key_sizes.iter().enumerate() {
        for (vi, &value_size) in value_sizes.iter().enumerate() {
            let mut key = format!("{:03}", ki * 20 + vi).into_bytes();
            key.resize(key_size, b'q');
            for &filler in b"12" {
                let value = vec![filler; value_size];
                assert!(table.add(SequenceNumber::of(seq), PUT, &key, &value));
                model.insert((key.clone(), std::cmp::Reverse(seq)), value);
                seq += 3;
            }
        }
    }

    for ((key, std::cmp::Reverse(seq)), value) in &model {
        assert_eq!(
            table.get(&probe(key, *seq)),
            LookupResult::Value(value.clone()),
            "{:?}@{}",
            String::from_utf8_lossy(&key[..3]),
            seq
        );
    }

    let mut cur = walker(table);
    for ((key, std::cmp::Reverse(seq)), value) in &model {
        assert!(cur.step_forward());
        let (ikey, stored) = cur.entry_to_vecs().unwrap();
        assert_eq!(split(&ikey), (key.clone(), *seq));
        assert_eq!(&stored, value);
    }
    assert!(!cur.step_forward());

    cur.seek_last();
    for ((key, std::cmp::Reverse(seq)), value) in model.iter().rev() {
        let (ikey, stored) = cur.entry_to_vecs().unwrap();
        assert_eq!(split(&ikey), (key.clone(), *seq));
        assert_eq!(&stored, value);
        cur.step_back();
    }
    assert!(!cur.is_valid(), "cursor should be parked");
}

#[test]
fn zero_length_user_key_is_a_valid_key() {
    let mut table = empty_table();
    assert!(put(&mut table, 2, PUT, b"", b"first"));
    assert!(put(&mut table, 3, DEL, b"", b""));
    assert!(put(&mut table, 4, PUT, b"x", b"ex"));

    let cases = [
        (2, hit("first")),
        (3, LookupResult::Deleted),
        (50, LookupResult::Deleted),
        (1, LookupResult::NotFound),
    ];
    for (seq, expected) in cases {
        assert_eq!(table.get(&probe(b"", seq)), expected, "@{seq}");
    }

    let mut cur = walker(table);
    seek_user(&mut cur, b"");
    assert_eq!(current_split(&cur), Some((Vec::new(), 3)));
    assert!(cur.step_forward());
    assert_eq!(current_split(&cur), Some((Vec::new(), 2)));
    assert!(cur.step_forward());
    assert_eq!(current_split(&cur), Some((b"x".to_vec(), 4)));
}

#[test]
fn lookup_requires_the_whole_user_key_to_match() {
    let mut table = empty_table();
    assert!(put(&mut table, 1, PUT, b"tree", b"oak"));
    for near_miss in [&b"tre"[..], b"treee", b"tr", b"", b"Tree"] {
        assert_eq!(
            table.get(&probe(near_miss, 10)),
            LookupResult::NotFound,
            "{:?}",
            String::from_utf8_lossy(near_miss)
        );
    }
    assert_eq!(table.get(&probe(b"tree", 10)), hit("oak"));
}

#[test]
fn largest_sequence_number_is_ordered_first() {
    let mut table = empty_table();
    assert!(table.add(SequenceNumber::MAX, PUT, b"edge", b"top"));
    assert!(put(&mut table, 1, PUT, b"edge", b"bottom"));

    let below_max = SequenceNumber::of(SequenceNumber::MAX.get() - 1);
    assert_eq!(
        table.get(&LookupKey::new(b"edge", SequenceNumber::MAX)),
        hit("top")
    );
    assert_eq!(
        table.get(&LookupKey::new(b"edge", below_max)),
        hit("bottom")
    );
    assert_eq!(table.get(&probe(b"edge", 0)), LookupResult::NotFound);
}

struct IgnoreCase;

impl Comparator for IgnoreCase {
    fn compare(&self, lhs: &[u8], rhs: &[u8]) -> std::cmp::Ordering {
        lhs.to_ascii_lowercase().cmp(&rhs.to_ascii_lowercase())
    }
    fn name(&self) -> &'static str {
        "memtable-tests.IgnoreCase"
    }
    fn separator(&self, from: &[u8], _to: &[u8]) -> Vec<u8> {
        from.to_vec()
    }
    fn successor(&self, key: &[u8]) -> Vec<u8> {
        key.to_vec()
    }
}

#[test]
fn custom_comparator_folds_case_when_looking_up() {
    let mut table = MemTable::new(KeyOrder::new(IgnoreCase));
    assert!(put(&mut table, 10, PUT, b"Widget", b"v10"));
    assert!(put(&mut table, 20, DEL, b"WIDGET", b""));
    assert!(put(&mut table, 30, PUT, b"wIdGeT", b"v30"));

    let cases = [
        (&b"widget"[..], 10, hit("v10")),
        (b"widget", 25, LookupResult::Deleted),
        (b"WIDGET", 30, hit("v30")),
        (b"WiDgEt", 9, LookupResult::NotFound),
    ];
    for (key, seq, expected) in cases {
        assert_eq!(table.get(&probe(key, seq)), expected, "{key:?}@{seq}");
    }
}

#[test]
fn empty_table_cursor_never_becomes_valid() {
    let mut cur = walker(empty_table());
    seek_user(&mut cur, b"anything");
    assert!(!cur.is_valid(), "cursor should be parked");
    cur.rewind();
    assert!(!cur.step_forward());
    cur.seek_last();
    assert!(!cur.is_valid(), "cursor should be parked");
    assert!(!cur.step_back());
    assert!(cur.failure().is_ok());
}

#[test]
fn prev_before_first_entry_invalidates_cursor() {
    let mut cur = walker(letter_table());
    assert!(!cur.is_valid(), "cursor should be parked");
    assert!(cur.step_forward());
    assert!(!cur.step_back());
    assert!(!cur.is_valid(), "cursor should be parked");
    assert!(!cur.step_back());

    seek_user(&mut cur, b"abm");
    assert!(cur.step_back());
    assert_eq!(current_user(&cur), Some(b"abl".to_vec()));
}

#[test]
fn seeking_and_stepping_at_both_ends() {
    let mut cur = walker(letter_table());

    seek_user(&mut cur, b"abz");
    assert_eq!(current_user(&cur), Some(b"abz".to_vec()));
    seek_user(&mut cur, b"ab{");
    assert!(!cur.is_valid(), "cursor should be parked");

    seek_user(&mut cur, b"");
    assert_eq!(current_user(&cur), Some(b"aba".to_vec()));
    assert!(!cur.step_back());
    assert!(!cur.is_valid(), "cursor should be parked");

    cur.seek_last();
    assert_eq!(current_user(&cur), Some(b"abz".to_vec()));
    assert!(!cur.step_forward());
    assert!(!cur.step_forward());
    assert!(!cur.step_back());
    assert_eq!(cur.entry_to_vecs(), None);
}

#[test]
fn backward_walk_from_last_visits_every_entry() {
    let mut cur = walker(letter_table());
    cur.seek_last();
    let mut visited = vec![current_user(&cur).unwrap()];
    while cur.step_back() {
        visited.push(current_user(&cur).unwrap());
    }
    assert_eq!(visited.len(), 26);
    assert_eq!(visited.first().unwrap(), b"abz");
    assert_eq!(visited.last().unwrap(), b"aba");
    assert!(visited.windows(2).all(|pair| pair[0] > pair[1]));
    assert!(!cur.is_valid(), "cursor should be parked");
}

#[test]
fn cursor_picks_up_entries_added_between_moves() {
    let mut cur = walker(letter_table());
    assert!(cur.step_forward());
    assert_eq!(current_user(&cur), Some(b"aba".to_vec()));

    assert!(put(&mut cur.tables.active, 500, PUT, b"abaa", b"fresh"));
    assert!(cur.step_forward());
    assert_eq!(current_user(&cur), Some(b"abaa".to_vec()));
}

#[test]
fn cursor_reports_failure_when_its_table_is_missing() {
    let mut cur = walker(letter_table());
    cur.inner = MemCursor::new(9);
    assert!(!cur.step_forward());
    assert!(!cur.is_valid(), "cursor should be parked");
    assert!(cur.failure().is_err());
    cur.rewind();
    assert!(cur.failure().is_err());
}
