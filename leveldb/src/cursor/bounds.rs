use std::ops::{Bound, RangeBounds};

/// The keys an iterator yields: those in `[lower, upper)`, where a `None` bound leaves that side
/// open.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Bounds {
    /// The first key, inclusive.
    pub lower: Option<Vec<u8>>,
    /// The end of the keys, exclusive.
    pub upper: Option<Vec<u8>>,
}

fn successor(key: &[u8]) -> Vec<u8> {
    let mut next = key.to_vec();
    next.push(0);
    next
}

impl Bounds {
    /// Every key.
    #[must_use]
    pub fn all() -> Bounds {
        Bounds::default()
    }

    /// The keys in `range`, whose bounds may be inclusive, exclusive or open.
    #[must_use]
    pub fn range<K: AsRef<[u8]>>(range: impl RangeBounds<K>) -> Bounds {
        let lower = match range.start_bound() {
            Bound::Included(key) => Some(key.as_ref().to_vec()),
            Bound::Excluded(key) => Some(successor(key.as_ref())),
            Bound::Unbounded => None,
        };
        let upper = match range.end_bound() {
            Bound::Excluded(key) => Some(key.as_ref().to_vec()),
            Bound::Included(key) => Some(successor(key.as_ref())),
            Bound::Unbounded => None,
        };
        Bounds { lower, upper }
    }

    /// The keys that start with `prefix`.
    #[must_use]
    pub fn prefix(prefix: impl AsRef<[u8]>) -> Bounds {
        let prefix = prefix.as_ref();
        let mut end = prefix.to_vec();
        let upper = loop {
            match end.pop() {
                Some(0xff) => {}
                Some(last) => {
                    end.push(last + 1);
                    break Some(end);
                }
                None => break None,
            }
        };
        Bounds {
            lower: Some(prefix.to_vec()).filter(|lower| !lower.is_empty()),
            upper,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bounds(lower: Option<&[u8]>, upper: Option<&[u8]>) -> Bounds {
        Bounds {
            lower: lower.map(<[u8]>::to_vec),
            upper: upper.map(<[u8]>::to_vec),
        }
    }

    #[test]
    fn test_a_half_open_range_maps_to_its_keys() {
        assert_eq!(
            Bounds::range(b"a".as_slice()..b"c".as_slice()),
            bounds(Some(b"a"), Some(b"c"))
        );
    }

    #[test]
    fn test_inclusive_end_and_exclusive_start_take_the_next_key() {
        assert_eq!(
            Bounds::range((
                Bound::Excluded(b"a".to_vec()),
                Bound::Included(b"c".to_vec())
            )),
            bounds(Some(b"a\0"), Some(b"c\0"))
        );
    }

    #[test]
    fn test_open_ends_stay_open() {
        assert_eq!(Bounds::range(b"a".to_vec()..), bounds(Some(b"a"), None));
        assert_eq!(Bounds::range(..b"z".to_vec()), bounds(None, Some(b"z")));
    }

    #[test]
    fn test_a_prefix_ends_at_its_increment() {
        assert_eq!(Bounds::prefix(b"ab"), bounds(Some(b"ab"), Some(b"ac")));
        assert_eq!(
            Bounds::prefix([b'a', 0xff]),
            bounds(Some(&[b'a', 0xff]), Some(b"b"))
        );
    }

    #[test]
    fn test_a_prefix_of_ff_bytes_or_nothing_has_no_end() {
        assert_eq!(
            Bounds::prefix([0xff, 0xff]),
            bounds(Some(&[0xff, 0xff]), None)
        );
        assert_eq!(Bounds::prefix(b""), Bounds::all());
    }
}
