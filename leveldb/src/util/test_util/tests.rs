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
