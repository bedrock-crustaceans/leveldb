/// A key and a value.
pub type Entry = (Vec<u8>, Vec<u8>);

/// The entries one [`IterStep::Next`](crate::engine::IterStep::Next) or
/// [`IterStep::Prev`](crate::engine::IterStep::Prev) moved over, kept in one byte buffer with the
/// offsets of each key and value, so a page costs a fixed number of allocations however many
/// entries it holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Page {
    bytes: Vec<u8>,
    ends: Ends,
    /// Whether the iterator ran out of entries, so there are no more in that direction.
    pub exhausted: bool,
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

impl Page {
    /// Creates an empty page.
    #[must_use]
    pub fn new() -> Page {
        Page::default()
    }

    /// Appends an entry.
    pub fn push(&mut self, key: &[u8], value: &[u8]) {
        self.bytes.reserve(key.len() + value.len());
        self.bytes.extend_from_slice(key);
        let key_end = self.bytes.len();
        self.bytes.extend_from_slice(value);
        self.ends.push((key_end, self.bytes.len()));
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

    /// The key and value of entry `index`, if there is one.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<(&[u8], &[u8])> {
        let &(key_end, value_end) = self.ends.as_slice().get(index)?;
        let start = self.start(index);
        Some((
            self.bytes.get(start..key_end)?,
            self.bytes.get(key_end..value_end)?,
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

    /// The entries, in order, each copied into its own key and value.
    pub fn into_entries(self) -> impl ExactSizeIterator<Item = Entry> {
        (0..self.len()).map(move |index| {
            let (key, value) = self.entry(index);
            (key.to_vec(), value.to_vec())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Page {
        let mut page = Page::new();
        page.push(b"a", b"1");
        page.push(b"", b"");
        page.push(b"bc", b"234");
        page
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
    fn test_page_hands_out_owned_entries_in_order() {
        let entries: Vec<Entry> = sample().into_entries().collect();
        assert_eq!(
            entries,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (Vec::new(), Vec::new()),
                (b"bc".to_vec(), b"234".to_vec()),
            ]
        );
    }

    #[test]
    fn test_empty_page_has_no_entries() {
        let page = Page::new();
        assert!(page.is_empty());
        assert_eq!(page.iter().count(), 0);
        assert_eq!(page.into_entries().count(), 0);
    }
}
