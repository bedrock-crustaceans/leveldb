use crate::util::coding::slice_within;
use bytes::{Bytes, BytesMut};

/// A key and a value, each a slice of the buffer it came from. Keeping one keeps that whole
/// buffer alive: for an entry of a [`Page`], the page's bytes, at most the `max_bytes` it was
/// asked for plus one entry.
pub type Entry = (Bytes, Bytes);

pub(crate) fn copy_entry(key: &[u8], value: &[u8]) -> Entry {
    let mut bytes = BytesMut::with_capacity(key.len() + value.len());
    bytes.extend_from_slice(key);
    bytes.extend_from_slice(value);
    let key = bytes.split_to(key.len()).freeze();
    (key, bytes.freeze())
}

/// The entries one [`IterStep::Next`](crate::engine::IterStep::Next) or
/// [`IterStep::Prev`](crate::engine::IterStep::Prev) moved over, kept in one shared byte buffer
/// with the offsets of each key and value, so a page costs a fixed number of allocations
/// however many entries it holds. The entries it hands out as [`Entry`] are slices of that
/// buffer and copy nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Page {
    bytes: Bytes,
    ends: Ends,
    /// Whether the iterator ran out of entries, so there are no more in that direction.
    pub exhausted: bool,
}

/// Collects the entries of a [`Page`].
#[derive(Debug, Default)]
pub struct PageBuilder {
    bytes: BytesMut,
    ends: Ends,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum Ends {
    #[default]
    Empty,
    One((usize, usize)),
    Many(Vec<(usize, usize)>),
}

impl Ends {
    fn push(&mut self, end: (usize, usize)) {
        *self = match std::mem::take(self) {
            Ends::Empty => Ends::One(end),
            Ends::One(first) => Ends::Many(vec![first, end]),
            Ends::Many(mut all) => {
                all.push(end);
                Ends::Many(all)
            }
        };
    }

    fn as_slice(&self) -> &[(usize, usize)] {
        match self {
            Ends::Empty => &[],
            Ends::One(one) => std::slice::from_ref(one),
            Ends::Many(all) => all,
        }
    }
}

impl PageBuilder {
    /// Creates a builder with no entries.
    #[must_use]
    pub fn new() -> PageBuilder {
        PageBuilder::default()
    }

    /// Appends an entry.
    pub fn push(&mut self, key: &[u8], value: &[u8]) {
        self.bytes.reserve(key.len() + value.len());
        self.bytes.extend_from_slice(key);
        let key_end = self.bytes.len();
        self.bytes.extend_from_slice(value);
        self.ends.push((key_end, self.bytes.len()));
    }

    /// The number of entries so far.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ends.as_slice().len()
    }

    /// Whether no entry was appended.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ends.as_slice().is_empty()
    }

    /// The bytes of keys and values so far.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    /// Ends the page, marking whether the iterator ran out of entries.
    #[must_use]
    pub fn finish(self, exhausted: bool) -> Page {
        Page {
            bytes: self.bytes.freeze(),
            ends: self.ends,
            exhausted,
        }
    }
}

impl Page {
    /// Creates an empty page.
    #[must_use]
    pub fn new() -> Page {
        Page::default()
    }

    /// The number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ends.as_slice().len()
    }

    /// Whether the page holds no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ends.as_slice().is_empty()
    }

    /// The bytes of keys and values held.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    fn start(&self, index: usize) -> usize {
        index
            .checked_sub(1)
            .and_then(|before| self.ends.as_slice().get(before))
            .map_or(0, |end| end.1)
    }

    fn bounds(&self, index: usize) -> Option<(usize, usize, usize)> {
        let &(key_end, value_end) = self.ends.as_slice().get(index)?;
        let start = self.start(index);
        self.bytes.get(start..value_end)?;
        Some((start, key_end, value_end))
    }

    /// The key and value of entry `index`, if there is one.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<(&[u8], &[u8])> {
        let (start, key_end, value_end) = self.bounds(index)?;
        Some((
            self.bytes.get(start..key_end)?,
            self.bytes.get(key_end..value_end)?,
        ))
    }

    /// Entry `index` as slices of the page's buffer, if there is one. Copies nothing, and keeps
    /// the whole buffer alive while the entry is held.
    #[must_use]
    pub fn get_entry(&self, index: usize) -> Option<Entry> {
        let (start, key_end, value_end) = self.bounds(index)?;
        Some((
            slice_within(&self.bytes, start, key_end)?,
            slice_within(&self.bytes, key_end, value_end)?,
        ))
    }

    fn entry(&self, index: usize) -> (&[u8], &[u8]) {
        let entry = self.get(index);
        debug_assert!(entry.is_some(), "page entry {index} out of its bytes");
        entry.unwrap_or_default()
    }

    /// The entries, in order, borrowed from the page.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&[u8], &[u8])> + '_ {
        (0..self.len()).map(|index| self.entry(index))
    }

    /// The entries, in order, as slices of the page's buffer. Copies nothing.
    pub fn into_entries(self) -> impl ExactSizeIterator<Item = Entry> {
        (0..self.len()).map(move |index| {
            let entry = self.get_entry(index);
            debug_assert!(entry.is_some(), "page entry {index} out of its bytes");
            entry.unwrap_or_default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Page {
        let mut page = PageBuilder::new();
        page.push(b"a", b"1");
        page.push(b"", b"");
        page.push(b"bc", b"234");
        page.finish(false)
    }

    #[test]
    fn test_page_iterates_entries_by_reference_in_order() {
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
    fn test_page_hands_out_entries_in_order() {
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
    fn test_page_entries_share_the_page_buffer_without_copying() {
        let page = sample();
        let base = page.bytes.as_ptr() as usize;
        let (key, value) = page.get_entry(2).unwrap();
        assert_eq!(key.as_ptr() as usize, base + 2);
        assert_eq!(value.as_ptr() as usize, base + 4);
        assert_eq!(page.get_entry(3), None);
    }

    #[test]
    fn test_copied_entry_splits_key_and_value() {
        let (key, value) = copy_entry(b"key", b"value");
        assert_eq!((&key[..], &value[..]), (&b"key"[..], &b"value"[..]));
    }

    #[test]
    fn test_empty_page_has_no_entries() {
        let page = Page::new();
        assert!(page.is_empty());
        assert_eq!(page.iter().count(), 0);
        assert_eq!(page.into_entries().count(), 0);
    }
}
