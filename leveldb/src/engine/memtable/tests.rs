use super::*;
use crate::options;
use crate::util::iterator::LdbIterator;
use crate::util::key_types::{InternalKeyBuf, Tag};
use crate::util::test_util::{LdbIteratorIter, test_iterator_properties};

struct Bound {
    tables: Memtables,
    cursor: MemCursor,
}

fn cursor(table: MemTable) -> Bound {
    Bound {
        tables: Memtables::new(table),
        cursor: MemCursor::new(0),
    }
}

impl LdbIterator for Bound {
    fn advance(&mut self) -> bool {
        self.cursor.advance(&self.tables);
        self.cursor.is_valid()
    }
    fn seek(&mut self, key: &[u8]) {
        self.cursor.seek(&self.tables, key);
    }
    fn prev(&mut self) -> bool {
        self.cursor.prev(&self.tables);
        self.cursor.is_valid()
    }
    fn seek_to_last(&mut self) {
        self.cursor.seek_to_last(&self.tables);
    }
    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        self.cursor.entry()
    }
    fn reset(&mut self) {
        self.cursor.rewind();
    }
    fn valid(&self) -> bool {
        self.cursor.is_valid()
    }
    fn status(&self) -> Result<()> {
        self.cursor.failure()
    }
}

fn get_memtable() -> MemTable {
    let mut mt = MemTable::new(options::for_test().cmp);
    let entries = [
        (ValueType::TypeValue, 115, "abc", "122"),
        (ValueType::TypeValue, 120, "abc", "123"),
        (ValueType::TypeValue, 121, "abd", "124"),
        (ValueType::TypeDeletion, 122, "abe", "125"),
        (ValueType::TypeValue, 123, "abf", "126"),
    ];

    for e in &entries {
        assert!(mt.add(SequenceNumber::of(e.1), e.0, e.2.as_bytes(), e.3.as_bytes()));
    }
    mt
}

#[test]
fn test_memtable_parse_tag() {
    let tag = Tag::from_u64((12345 << 8) | 1);
    assert_eq!(tag.value_type(), Some(ValueType::TypeValue));
    assert_eq!(tag.seq(), SequenceNumber::of(12345));
}

#[test]
fn test_memtable_add() {
    let mut mt = MemTable::new(options::for_test().cmp);
    assert!(mt.add(
        SequenceNumber::of(123),
        ValueType::TypeValue,
        "abc".as_bytes(),
        "123".as_bytes(),
    ));

    assert_eq!(
        mt.entries().next().unwrap(),
        (&[97, 98, 99, 1, 123, 0, 0, 0, 0, 0, 0][..], &b"123"[..])
    );
    assert_eq!(
        cursor(mt).next().unwrap().0,
        &[97, 98, 99, 1, 123, 0, 0, 0, 0, 0, 0]
    );
}

#[test]
fn test_memtable_add_get() {
    let mt = get_memtable();

    assert_eq!(
        mt.get(&LookupKey::new("abc".as_bytes(), SequenceNumber::of(110))),
        LookupResult::NotFound
    );
    assert_eq!(
        mt.get(&LookupKey::new("abf".as_bytes(), SequenceNumber::of(110))),
        LookupResult::NotFound
    );

    assert_eq!(
        mt.get(&LookupKey::new("abc".as_bytes(), SequenceNumber::of(116))),
        LookupResult::Value(b"122".to_vec())
    );

    assert_eq!(
        mt.get(&LookupKey::new("abc".as_bytes(), SequenceNumber::of(120))),
        LookupResult::Value(b"123".to_vec())
    );

    assert_eq!(
        mt.get(&LookupKey::new("abe".as_bytes(), SequenceNumber::of(122))),
        LookupResult::Deleted
    );

    assert_eq!(
        mt.get(&LookupKey::new("abf".as_bytes(), SequenceNumber::of(129))),
        LookupResult::Value(b"126".to_vec())
    );
}

#[test]
fn test_memtable_iterator_init() {
    let mt = get_memtable();
    let mut iter = cursor(mt);

    assert!(!iter.valid());
    iter.next();
    assert!(iter.valid());
    assert_eq!(
        iter.current().unwrap().0,
        vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
    );
    iter.reset();
    assert!(!iter.valid());
}

#[test]
fn test_memtable_iterator_seek() {
    let mt = get_memtable();
    let mut iter = cursor(mt);

    assert!(!iter.valid());

    iter.seek(
        LookupKey::new("abc".as_bytes(), SequenceNumber::of(400))
            .internal_key()
            .as_bytes(),
    );
    let (gotkey, gotval) = iter.current().unwrap();
    let gotkey = InternalKeyBuf::from_vec(gotkey).into_user_key().into_vec();
    assert_eq!(
        ("abc".as_bytes(), "123".as_bytes()),
        (gotkey.as_slice(), gotval.as_slice())
    );

    iter.seek(
        LookupKey::new("xxx".as_bytes(), SequenceNumber::of(400))
            .internal_key()
            .as_bytes(),
    );
    assert!(!iter.valid());

    iter.seek(
        LookupKey::new("abd".as_bytes(), SequenceNumber::of(400))
            .internal_key()
            .as_bytes(),
    );
    let (gotkey, gotval) = iter.current().unwrap();
    let gotkey = InternalKeyBuf::from_vec(gotkey).into_user_key().into_vec();
    assert_eq!(
        ("abd".as_bytes(), "124".as_bytes()),
        (gotkey.as_slice(), gotval.as_slice())
    );
}

#[test]
fn test_memtable_iterator_fwd() {
    let mt = get_memtable();
    let mut iter = cursor(mt);

    let expected = [
        "123".as_bytes(), /* i.e., the abc entry with
                           * higher sequence number comes first */
        "122".as_bytes(),
        "124".as_bytes(),
        "125".as_bytes(),
        "126".as_bytes(),
    ];
    for (i, (_k, v)) in LdbIteratorIter::wrap(&mut iter).enumerate() {
        assert_eq!(v, expected[i]);
    }
}

#[test]
fn test_memtable_iterator_reverse() {
    let mt = get_memtable();
    let mut iter = cursor(mt);

    iter.next();
    assert!(iter.valid());
    assert_eq!(
        iter.current().unwrap().0,
        vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
    );

    iter.next();
    assert!(iter.valid());
    assert_eq!(
        iter.current().unwrap().0,
        vec![97, 98, 99, 1, 115, 0, 0, 0, 0, 0, 0].as_slice()
    );

    iter.next();
    assert!(iter.valid());
    assert_eq!(
        iter.current().unwrap().0,
        vec![97, 98, 100, 1, 121, 0, 0, 0, 0, 0, 0].as_slice()
    );

    iter.prev();
    assert!(iter.valid());
    assert_eq!(
        iter.current().unwrap().0,
        vec![97, 98, 99, 1, 115, 0, 0, 0, 0, 0, 0].as_slice()
    );

    iter.prev();
    assert!(iter.valid());
    assert_eq!(
        iter.current().unwrap().0,
        vec![97, 98, 99, 1, 120, 0, 0, 0, 0, 0, 0].as_slice()
    );

    iter.prev();
    assert!(!iter.valid());
}

#[test]
fn test_memtable_iterator_behavior() {
    let mut mt = MemTable::new(options::for_test().cmp);
    let entries = [
        (115, "abc", "122"),
        (120, "abd", "123"),
        (121, "abe", "124"),
        (123, "abf", "126"),
    ];

    for e in &entries {
        assert!(mt.add(
            SequenceNumber::of(e.0),
            ValueType::TypeValue,
            e.1.as_bytes(),
            e.2.as_bytes()
        ));
    }

    test_iterator_properties(cursor(mt));
}

#[test]
fn test_memtable_add_duplicate() {
    let mut mt = MemTable::new(options::for_test().cmp);
    assert!(mt.add(
        SequenceNumber::of(7),
        ValueType::TypeValue,
        b"abc",
        b"first"
    ));
    assert!(!mt.add(
        SequenceNumber::of(7),
        ValueType::TypeValue,
        b"abc",
        b"second"
    ));
    assert!(mt.add(
        SequenceNumber::of(8),
        ValueType::TypeValue,
        b"abc",
        b"third"
    ));
    assert_eq!(mt.len(), 2);
    assert_eq!(
        mt.get(&LookupKey::new(b"abc", SequenceNumber::of(7))),
        LookupResult::Value(b"first".to_vec())
    );
}

fn split_internal_key(ikey: &[u8]) -> (&[u8], u64) {
    let ikey = InternalKey::from_bytes(ikey);
    (ikey.user_key().as_bytes(), ikey.tag().unwrap().seq().get())
}

#[test]
fn test_memtable_varint_boundaries_model() {
    use std::cmp::Reverse;
    use std::collections::BTreeMap;

    let mut mt = MemTable::new(options::for_test().cmp);
    let mut model = BTreeMap::new();
    let mut seq = 1;
    for (i, key_len) in [5, 118, 119, 120, 121, 127, 128, 200, 300]
        .iter()
        .enumerate()
    {
        for (j, value_len) in [0, 1, 127, 128, 129, 16383, 16384].iter().enumerate() {
            let mut key = format!("{:05}", i * 10 + j).into_bytes();
            key.resize(*key_len, b'x');
            for fill in *b"vw" {
                let value = vec![fill; *value_len];
                assert!(mt.add(SequenceNumber::of(seq), ValueType::TypeValue, &key, &value));
                model.insert((key.clone(), Reverse(seq)), value);
                seq += 1;
            }
        }
    }

    for ((key, Reverse(seq)), value) in &model {
        assert_eq!(
            mt.get(&LookupKey::new(key, SequenceNumber::of(*seq))),
            LookupResult::Value(value.clone()),
            "{:?}@{}",
            &key[..5],
            seq
        );
    }

    let mut iter = cursor(mt);
    for ((key, Reverse(seq)), value) in &model {
        assert!(iter.advance());
        let (ikey, v) = iter.current().unwrap();
        assert_eq!(split_internal_key(&ikey), (key.as_slice(), *seq));
        assert_eq!(&v, value);
    }
    assert!(!iter.advance());

    iter.seek_to_last();
    for ((key, Reverse(seq)), value) in model.iter().rev() {
        let (ikey, v) = iter.current().unwrap();
        assert_eq!(split_internal_key(&ikey), (key.as_slice(), *seq));
        assert_eq!(&v, value);
        iter.prev();
    }
    assert!(!iter.valid());
}

#[test]
fn test_memtable_empty_user_key() {
    let mut mt = MemTable::new(options::for_test().cmp);
    assert!(mt.add(SequenceNumber::of(5), ValueType::TypeValue, b"", b"v5"));
    assert!(mt.add(SequenceNumber::of(6), ValueType::TypeDeletion, b"", b""));
    assert!(mt.add(SequenceNumber::of(7), ValueType::TypeValue, b"a", b"va"));
    assert_eq!(
        mt.get(&LookupKey::new(b"", SequenceNumber::of(5))),
        LookupResult::Value(b"v5".to_vec())
    );
    assert_eq!(
        mt.get(&LookupKey::new(b"", SequenceNumber::of(9))),
        LookupResult::Deleted
    );
    assert_eq!(
        mt.get(&LookupKey::new(b"", SequenceNumber::of(4))),
        LookupResult::NotFound
    );

    let mut iter = cursor(mt);
    iter.seek(
        LookupKey::new(b"", SequenceNumber::of(100))
            .internal_key()
            .as_bytes(),
    );
    let (ikey, _) = iter.current().unwrap();
    assert_eq!(split_internal_key(&ikey), (&b""[..], 6));
}

#[test]
fn test_memtable_get_does_not_match_prefix_keys() {
    let mut mt = MemTable::new(options::for_test().cmp);
    assert!(mt.add(SequenceNumber::of(1), ValueType::TypeValue, b"abc", b"1"));
    assert_eq!(
        mt.get(&LookupKey::new(b"ab", SequenceNumber::of(10))),
        LookupResult::NotFound
    );
    assert_eq!(
        mt.get(&LookupKey::new(b"abcd", SequenceNumber::of(10))),
        LookupResult::NotFound
    );
    assert_eq!(
        mt.get(&LookupKey::new(b"abc", SequenceNumber::of(10))),
        LookupResult::Value(b"1".to_vec())
    );
}

#[test]
fn test_memtable_max_sequence_number() {
    use crate::util::types::SequenceNumber;
    let mut mt = MemTable::new(options::for_test().cmp);
    assert!(mt.add(SequenceNumber::MAX, ValueType::TypeValue, b"k", b"max"));
    assert!(mt.add(SequenceNumber::of(1), ValueType::TypeValue, b"k", b"one"));
    assert_eq!(
        mt.get(&LookupKey::new(b"k", SequenceNumber::MAX)),
        LookupResult::Value(b"max".to_vec())
    );
    assert_eq!(
        mt.get(&LookupKey::new(
            b"k",
            SequenceNumber::of(SequenceNumber::MAX.get() - 1)
        )),
        LookupResult::Value(b"one".to_vec())
    );
}

#[test]
fn test_memtable_get_uses_user_comparator() {
    struct CaseInsensitive;
    impl crate::util::cmp::Cmp for CaseInsensitive {
        fn cmp(&self, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
            a.to_ascii_lowercase().cmp(&b.to_ascii_lowercase())
        }
        fn id(&self) -> &'static str {
            "test.CaseInsensitive"
        }
        fn find_shortest_sep(&self, a: &[u8], _: &[u8]) -> Vec<u8> {
            a.to_vec()
        }
        fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
            a.to_vec()
        }
    }

    let mut mt = MemTable::new(crate::util::cmp::Comparator::new(CaseInsensitive));
    assert!(mt.add(SequenceNumber::of(1), ValueType::TypeValue, b"Key", b"1"));
    assert!(mt.add(SequenceNumber::of(2), ValueType::TypeDeletion, b"KEY", b""));
    assert!(mt.add(SequenceNumber::of(3), ValueType::TypeValue, b"kEy", b"3"));
    assert_eq!(
        mt.get(&LookupKey::new(b"key", SequenceNumber::of(1))),
        LookupResult::Value(b"1".to_vec())
    );
    assert_eq!(
        mt.get(&LookupKey::new(b"key", SequenceNumber::of(2))),
        LookupResult::Deleted
    );
    assert_eq!(
        mt.get(&LookupKey::new(b"KEY", SequenceNumber::of(3))),
        LookupResult::Value(b"3".to_vec())
    );
}

fn many_keys() -> MemTable {
    let mut mt = MemTable::new(options::for_test().cmp);
    for (i, c) in ('a'..='z').enumerate() {
        let key = format!("ab{c}");
        assert!(mt.add(
            SequenceNumber::of(i as u64 + 1),
            ValueType::TypeValue,
            key.as_bytes(),
            b"def"
        ));
    }
    mt
}

fn user_key_of(iter: &impl LdbIterator) -> Option<Vec<u8>> {
    iter.key().map(|k| split_internal_key(k).0.to_vec())
}

fn lookup(key: &[u8]) -> Vec<u8> {
    LookupKey::new(key, SequenceNumber::MAX)
        .internal_key()
        .as_bytes()
        .to_vec()
}

#[test]
fn test_memtable_cursor_on_an_empty_memtable() {
    let mt = MemTable::new(options::for_test().cmp);
    let mut iter = cursor(mt);
    iter.seek(&lookup(b"abc"));
    assert!(!iter.valid());
    iter.reset();
    assert!(!iter.advance());
    iter.seek_to_last();
    assert!(!iter.valid());
    assert!(iter.status().is_ok());
}

#[test]
fn test_memtable_cursor_init_and_prev() {
    let mt = many_keys();
    let mut iter = cursor(mt);
    assert!(!iter.valid());
    iter.next();
    assert!(iter.valid());
    iter.prev();
    assert!(!iter.valid());
    assert!(!iter.prev());
    iter.seek(&lookup(b"abc"));
    assert!(iter.prev());
    assert_eq!(user_key_of(&iter), Some(b"abb".to_vec()));
}

#[test]
fn test_memtable_cursor_seek_boundaries() {
    let mt = many_keys();
    let mut iter = cursor(mt);
    iter.seek(&lookup(b"abz"));
    assert_eq!(user_key_of(&iter), Some(b"abz".to_vec()));
    iter.seek(&lookup(b"ab{"));
    assert!(!iter.valid());
    iter.seek(&lookup(b""));
    assert_eq!(user_key_of(&iter), Some(b"aba".to_vec()));
    iter.prev();
    assert!(!iter.valid());
    iter.seek_to_last();
    assert_eq!(user_key_of(&iter), Some(b"abz".to_vec()));
    assert!(!iter.advance());
    assert!(!iter.advance());
    assert!(!iter.prev());
    assert_eq!(iter.current(), None);
}

#[test]
fn test_memtable_cursor_walks_back_to_the_front() {
    let mt = many_keys();
    let mut iter = cursor(mt);
    iter.seek_to_last();
    let mut seen = 1;
    while iter.prev() {
        seen += 1;
    }
    assert_eq!(seen, 26);
    assert!(!iter.valid());
}

#[test]
fn test_memtable_cursor_sees_a_memtable_that_changed_between_moves() {
    let mut iter = cursor(many_keys());
    iter.next();
    assert_eq!(user_key_of(&iter), Some(b"aba".to_vec()));

    assert!(iter.tables.active.add(
        SequenceNumber::of(100),
        ValueType::TypeValue,
        b"abaa",
        b"later"
    ));
    iter.next();
    assert_eq!(user_key_of(&iter), Some(b"abaa".to_vec()));
}

#[test]
fn test_memtable_cursor_stops_when_its_memtable_is_gone() {
    let mut iter = cursor(many_keys());
    iter.cursor = MemCursor::new(7);
    assert!(!iter.advance());
    assert!(!iter.valid());
    assert!(iter.status().is_err());
    iter.reset();
    assert!(iter.status().is_err());
}
