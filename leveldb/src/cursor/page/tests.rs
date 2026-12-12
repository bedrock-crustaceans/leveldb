use super::*;

fn sample() -> Page {
    let mut page = PageBuilder::new();
    page.push(b"a", b"1");
    page.push(b"", b"");
    page.push(b"bc", b"234");
    page.finish(false)
}

#[test]
fn page_iterates_entries_by_reference_in_order() {
    let page = sample();
    let seen: Vec<_> = page.iter().collect();
    assert_eq!(
        seen,
        vec![
            (&b"a"[..], &b"1"[..]),
            (&b""[..], &b""[..]),
            (&b"bc"[..], &b"234"[..])
        ]
    );
    assert_eq!(page.len(), 3);
    assert_eq!(page.byte_len(), 7);
    assert_eq!(page.get(2), Some((&b"bc"[..], &b"234"[..])));
    assert_eq!(page.get(3), None);
}

#[test]
fn page_hands_out_entries_in_order() {
    let entries: Vec<Entry> = sample().into_entries().collect();
    assert_eq!(
        entries,
        vec![
            (Bytes::from_static(b"a"), Bytes::from_static(b"1")),
            (Bytes::new(), Bytes::new()),
            (Bytes::from_static(b"bc"), Bytes::from_static(b"234")),
        ]
    );
}

#[test]
fn page_entries_share_the_page_buffer_without_copying() {
    let page = sample();
    let base = page.bytes.as_ptr() as usize;
    let (key, value) = page.get_entry(2).unwrap();
    assert_eq!(key.as_ptr() as usize, base + 2);
    assert_eq!(value.as_ptr() as usize, base + 4);
    assert_eq!(page.get_entry(3), None);
}

#[test]
fn copied_entry_splits_key_and_value() {
    let (key, value) = copy_entry(b"key", b"value");
    assert_eq!((&key[..], &value[..]), (&b"key"[..], &b"value"[..]));
}

#[test]
fn empty_page_has_no_entries() {
    let page = Page::new();
    assert!(page.is_empty());
    assert_eq!(page.iter().count(), 0);
    assert_eq!(page.into_entries().count(), 0);
}
