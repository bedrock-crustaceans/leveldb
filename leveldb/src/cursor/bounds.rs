use crate::util::cmp::Comparator;
use crate::util::error::{ErrorKind, Result, err};

use std::cmp::Ordering;
use std::ops::{Bound, RangeBounds};

/// The keys an iterator yields: those between `lower` and `upper`, each inclusive, exclusive or
/// open, that also start with `prefix` if there is one. The engine compares the bounds with the
/// database's comparator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bounds {
    /// Where the keys start.
    pub lower: Bound<Vec<u8>>,
    /// Where the keys end.
    pub upper: Bound<Vec<u8>>,
    /// A prefix every key has. It needs a comparator that keeps the keys of a prefix together
    /// and says where they end, as the default bytewise order does; with any other an iterator
    /// with a prefix fails with `InvalidArgument`.
    pub prefix: Option<Vec<u8>>,
}

impl Default for Bounds {
    fn default() -> Bounds {
        Bounds {
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
            prefix: None,
        }
    }
}

fn owned(bound: Bound<&impl AsRef<[u8]>>) -> Bound<Vec<u8>> {
    match bound {
        Bound::Included(key) => Bound::Included(key.as_ref().to_vec()),
        Bound::Excluded(key) => Bound::Excluded(key.as_ref().to_vec()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn key_of(bound: &Bound<Vec<u8>>) -> Option<&[u8]> {
    match bound {
        Bound::Included(key) | Bound::Excluded(key) => Some(key),
        Bound::Unbounded => None,
    }
}

/// The tighter of two bounds on the same side of a range. `wanted` is how a compares to b when a is
/// the tighter one.
fn tighter(
    cmp: &Comparator,
    a: Bound<Vec<u8>>,
    b: Bound<Vec<u8>>,
    wanted: Ordering,
) -> Bound<Vec<u8>> {
    let (Some(x), Some(y)) = (key_of(&a), key_of(&b)) else {
        return if matches!(a, Bound::Unbounded) { b } else { a };
    };
    match cmp.cmp(x, y) {
        Ordering::Equal if matches!(b, Bound::Excluded(_)) => b,
        Ordering::Equal => a,
        order if order == wanted => a,
        _ => b,
    }
}

pub(crate) type KeyRange = (Bound<Vec<u8>>, Bound<Vec<u8>>);

impl Bounds {
    /// Every key.
    #[must_use]
    pub fn all() -> Bounds {
        Bounds::default()
    }

    /// The keys in `range`, whose bounds may be inclusive, exclusive or open.
    #[must_use]
    pub fn range<K: AsRef<[u8]>>(range: impl RangeBounds<K>) -> Bounds {
        Bounds {
            lower: owned(range.start_bound()),
            upper: owned(range.end_bound()),
            prefix: None,
        }
    }

    /// The keys that start with `prefix`. An empty prefix is every key.
    #[must_use]
    pub fn prefix(prefix: impl AsRef<[u8]>) -> Bounds {
        let prefix = prefix.as_ref();
        Bounds {
            prefix: (!prefix.is_empty()).then(|| prefix.to_vec()),
            ..Bounds::default()
        }
    }

    pub(crate) fn resolve(self, cmp: &Comparator) -> Result<KeyRange> {
        let Some(prefix) = self.prefix else {
            return Ok((self.lower, self.upper));
        };
        let Some(end) = cmp.prefix_upper(&prefix) else {
            return err(
                ErrorKind::InvalidArgument,
                "the comparator does not bound the keys of a prefix",
            );
        };
        let lower = tighter(cmp, self.lower, Bound::Included(prefix), Ordering::Greater);
        let upper = tighter(cmp, self.upper, end, Ordering::Less);
        Ok((lower, upper))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::cmp::Cmp;

    fn resolved(bounds: Bounds) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        bounds.resolve(&Comparator::Bytewise).unwrap()
    }

    fn inc(key: &[u8]) -> Bound<Vec<u8>> {
        Bound::Included(key.to_vec())
    }

    fn exc(key: &[u8]) -> Bound<Vec<u8>> {
        Bound::Excluded(key.to_vec())
    }

    #[test]
    fn test_a_range_keeps_its_bounds() {
        assert_eq!(
            resolved(Bounds::range(b"a".as_slice()..b"c".as_slice())),
            (inc(b"a"), exc(b"c"))
        );
        assert_eq!(
            resolved(Bounds::range((
                Bound::Excluded(b"a".to_vec()),
                Bound::Included(b"c".to_vec())
            ))),
            (exc(b"a"), inc(b"c"))
        );
        assert_eq!(
            resolved(Bounds::range(b"a".to_vec()..)),
            (inc(b"a"), Bound::Unbounded)
        );
    }

    #[test]
    fn test_a_bytewise_prefix_ends_at_its_increment() {
        assert_eq!(resolved(Bounds::prefix(b"ab")), (inc(b"ab"), exc(b"ac")));
        assert_eq!(
            resolved(Bounds::prefix([b'a', 0xff])),
            (inc(&[b'a', 0xff]), exc(b"b"))
        );
        assert_eq!(
            resolved(Bounds::prefix([0xff, 0xff])),
            (inc(&[0xff, 0xff]), Bound::Unbounded)
        );
        assert_eq!(Bounds::prefix(b""), Bounds::all());
    }

    #[test]
    fn test_a_prefix_narrows_a_range() {
        let bounds = Bounds {
            lower: exc(b"abc"),
            upper: inc(b"zz"),
            prefix: Some(b"ab".to_vec()),
        };
        assert_eq!(resolved(bounds), (exc(b"abc"), exc(b"ac")));
        let bounds = Bounds {
            lower: inc(b"a"),
            upper: exc(b"ac"),
            prefix: Some(b"ab".to_vec()),
        };
        assert_eq!(resolved(bounds), (inc(b"ab"), exc(b"ac")));
    }

    struct Reverse;

    impl Cmp for Reverse {
        fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
            b.cmp(a)
        }
        fn find_shortest_sep(&self, from: &[u8], _: &[u8]) -> Vec<u8> {
            from.to_vec()
        }
        fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
            key.to_vec()
        }
        fn id(&self) -> &'static str {
            "reverse"
        }
    }

    #[test]
    fn test_a_prefix_needs_a_comparator_that_bounds_it() {
        let cmp = Comparator::new(Reverse);
        let e = Bounds::prefix(b"a").resolve(&cmp).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::InvalidArgument);
        assert!(Bounds::range(b"a".as_slice()..).resolve(&cmp).is_ok());
    }
}
