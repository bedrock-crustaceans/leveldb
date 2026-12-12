use crate::util::cmp::KeyOrder;
use crate::util::error::{ErrorKind, Result, err};

use std::cmp::Ordering;
use std::ops::{Bound, RangeBounds};

/// The keys an iterator yields: those between `lower` and `upper`, each inclusive, exclusive or
/// open, and starting with `prefix` if there is one. Bounds are compared with the database's
/// comparator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bounds {
    /// Where the keys start.
    pub lower: Bound<Vec<u8>>,
    /// Where the keys end.
    pub upper: Bound<Vec<u8>>,
    /// A prefix every key must have. The comparator must keep the keys of a prefix together and
    /// say where they end, as the bytewise order does. Otherwise the iterator fails with
    /// `InvalidArgument`.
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

/// The tighter of two bounds on the same side of a range. `wanted` is how `a` compares to `b`
/// when `a` is the tighter one.
fn tighter(
    cmp: &KeyOrder,
    a: Bound<Vec<u8>>,
    b: Bound<Vec<u8>>,
    wanted: Ordering,
) -> Bound<Vec<u8>> {
    let (Some(x), Some(y)) = (key_of(&a), key_of(&b)) else {
        return if matches!(a, Bound::Unbounded) { b } else { a };
    };
    match cmp.compare(x, y) {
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

    pub(crate) fn resolve(self, cmp: &KeyOrder) -> Result<KeyRange> {
        let Some(prefix) = self.prefix else {
            return Ok((self.lower, self.upper));
        };
        let Some(end) = cmp.prefix_bound(&prefix) else {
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
mod tests;
