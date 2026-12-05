use crate::util::key_types::{self, InternalKey, LookupKey, UserKey};
use crate::util::types;

use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::Arc;

/// A shared, thread-safe comparator.
pub type SharedCmp = Arc<dyn Cmp>;

/// Comparator trait, supporting types that can be nested (i.e., add additional functionality on
/// top of an inner comparator)
pub trait Cmp: Send + Sync {
    /// Compare to byte strings, bytewise.
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering;

    /// Return the shortest byte string that compares "Greater" to the first argument and "Less" to
    /// the second one.
    fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8>;
    /// Return the shortest byte string that compares "Greater" to the argument.
    fn find_short_succ(&self, key: &[u8]) -> Vec<u8>;

    /// A unique identifier for a comparator. A comparator wrapper (like `MemtableKeyCmp`) may
    /// return the id of its inner comparator.
    fn id(&self) -> &'static str;

    /// Where the keys that start with `prefix` end, if this order keeps them together right
    /// after `prefix` itself: the bound every such key is below. `None`, the default, means the
    /// order does not, and an iterator over a prefix fails with `InvalidArgument`.
    fn prefix_upper(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        let _ = prefix;
        None
    }
}

/// The default byte-wise comparator.
#[derive(Clone, Debug)]
pub struct DefaultCmp;

impl Cmp for DefaultCmp {
    #[inline]
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        a.cmp(b)
    }

    fn id(&self) -> &'static str {
        "leveldb.BytewiseComparator"
    }

    fn prefix_upper(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        let mut end = prefix.to_vec();
        while let Some(last) = end.pop() {
            if last != 0xff {
                end.push(last + 1);
                return Some(Bound::Excluded(end));
            }
        }
        Some(Bound::Unbounded)
    }

    #[inline]
    fn find_shortest_sep(&self, a: &[u8], b: &[u8]) -> Vec<u8> {
        if a == b {
            return a.to_vec();
        }

        let diff_at = a.iter().zip(b).take_while(|(x, y)| x == y).count();

        if let (Some(&diff), Some(&next), Some(prefix)) =
            (a.get(diff_at), b.get(diff_at), a.get(..=diff_at))
            && diff < 0xff
            && diff + 1 < next
        {
            let mut sep = prefix.to_vec();
            if let Some(last) = sep.last_mut() {
                *last += 1;
            }
            return sep;
        }
        a.to_vec()
    }

    #[inline]
    fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
        let Some(i) = a.iter().position(|&byte| byte != 0xff) else {
            return a.to_vec();
        };
        let mut result = a.get(..=i).unwrap_or(a).to_vec();
        if let Some(last) = result.last_mut() {
            *last += 1;
        }
        result
    }
}

#[derive(Clone)]
pub(crate) enum Comparator {
    Bytewise,
    Custom(SharedCmp),
    InternalBytewise,
    Internal(Arc<InternalKeyCmp>),
}

impl Comparator {
    pub(crate) fn new<C: Cmp + 'static>(cmp: C) -> Comparator {
        if std::any::TypeId::of::<C>() == std::any::TypeId::of::<DefaultCmp>() {
            Comparator::Bytewise
        } else {
            Comparator::Custom(Arc::new(cmp))
        }
    }

    pub(crate) fn internal(user: Comparator) -> Comparator {
        match user {
            Comparator::Bytewise => Comparator::InternalBytewise,
            user => Comparator::Internal(Arc::new(InternalKeyCmp(user))),
        }
    }

    #[inline]
    pub(crate) fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        match self {
            Comparator::Bytewise => a.cmp(b),
            Comparator::Custom(cmp) => cmp.cmp(a, b),
            Comparator::InternalBytewise => InternalKeyCmp(Comparator::Bytewise).cmp(a, b),
            Comparator::Internal(cmp) => cmp.cmp(a, b),
        }
    }

    #[inline]
    pub(crate) fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        match self {
            Comparator::Bytewise => DefaultCmp.find_shortest_sep(from, to),
            Comparator::Custom(cmp) => cmp.find_shortest_sep(from, to),
            Comparator::InternalBytewise => {
                InternalKeyCmp(Comparator::Bytewise).find_shortest_sep(from, to)
            }
            Comparator::Internal(cmp) => cmp.find_shortest_sep(from, to),
        }
    }

    #[inline]
    pub(crate) fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
        match self {
            Comparator::Bytewise => DefaultCmp.find_short_succ(key),
            Comparator::Custom(cmp) => cmp.find_short_succ(key),
            Comparator::InternalBytewise => {
                InternalKeyCmp(Comparator::Bytewise).find_short_succ(key)
            }
            Comparator::Internal(cmp) => cmp.find_short_succ(key),
        }
    }

    pub(crate) fn id(&self) -> &'static str {
        match self {
            Comparator::Bytewise => DefaultCmp.id(),
            Comparator::Custom(cmp) => cmp.id(),
            Comparator::InternalBytewise => InternalKeyCmp(Comparator::Bytewise).id(),
            Comparator::Internal(cmp) => cmp.id(),
        }
    }

    pub(crate) fn prefix_upper(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        match self {
            Comparator::Bytewise => DefaultCmp.prefix_upper(prefix),
            Comparator::Custom(cmp) => cmp.prefix_upper(prefix),
            Comparator::InternalBytewise | Comparator::Internal(_) => None,
        }
    }
}

impl Cmp for Comparator {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        Comparator::cmp(self, a, b)
    }

    fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        Comparator::find_shortest_sep(self, from, to)
    }

    fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
        Comparator::find_short_succ(self, key)
    }

    fn id(&self) -> &'static str {
        Comparator::id(self)
    }

    fn prefix_upper(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        Comparator::prefix_upper(self, prefix)
    }
}

/// Orders internal keys: by user key (using the wrapped user comparator), then by descending
/// sequence number. As a `Cmp`, it is the comparator of tables holding internal keys.
#[derive(Clone)]
pub struct InternalKeyCmp(pub(crate) Comparator);

impl Cmp for InternalKeyCmp {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.compare(InternalKey::from_bytes(a), InternalKey::from_bytes(b))
    }

    fn id(&self) -> &'static str {
        "leveldb.InternalKeyComparator"
    }

    fn find_shortest_sep(&self, a: &[u8], b: &[u8]) -> Vec<u8> {
        let start_ukey = InternalKey::from_bytes(a).user_key().as_bytes();
        let limit_ukey = InternalKey::from_bytes(b).user_key().as_bytes();
        let sep: Vec<u8> = self.0.find_shortest_sep(start_ukey, limit_ukey);

        if sep.len() < start_ukey.len() && self.0.cmp(start_ukey, &sep) == Ordering::Less {
            return LookupKey::new(&sep, types::SequenceNumber::MAX)
                .internal_key()
                .as_bytes()
                .to_vec();
        }
        a.to_vec()
    }

    fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
        let key = InternalKey::from_bytes(a).user_key().as_bytes();
        let succ: Vec<u8> = self.0.find_short_succ(key);
        if succ.len() < key.len() && self.0.cmp(key, &succ) == Ordering::Less {
            return LookupKey::new(&succ, types::SequenceNumber::MAX)
                .internal_key()
                .as_bytes()
                .to_vec();
        }
        a.to_vec()
    }
}

impl InternalKeyCmp {
    /// Compares two internal keys.
    pub fn compare(&self, a: InternalKey<'_>, b: InternalKey<'_>) -> Ordering {
        key_types::cmp_internal_key(&self.0, a, b)
    }

    /// Compares two user keys with the wrapped user comparator.
    pub fn user_compare(&self, a: UserKey<'_>, b: UserKey<'_>) -> Ordering {
        self.0.cmp(a.as_bytes(), b.as_bytes())
    }
}

#[cfg(test)]
mod tests;
