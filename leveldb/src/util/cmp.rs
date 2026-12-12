use crate::util::key_types::{self, InternalKey, UserKey, with_max_tag};

use std::any::TypeId;
use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::Arc;

/// A shared, thread-safe comparator.
pub type SharedCmp = Arc<dyn Cmp>;

/// A key ordering. Implementations can wrap an inner comparator.
pub trait Cmp: Send + Sync {
    /// Compares two byte strings.
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering;

    /// Returns a short byte string that compares greater than `from` and less than `to`.
    fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8>;
    /// Returns a short byte string that compares greater than `key`.
    fn find_short_succ(&self, key: &[u8]) -> Vec<u8>;

    /// A unique identifier for the comparator. A wrapper may return its inner comparator's id.
    fn id(&self) -> &'static str;

    /// The bound that every key starting with `prefix` is below, if the order keeps those keys
    /// together right after `prefix`. `None`, the default, means it does not, and an iterator
    /// over a prefix fails with `InvalidArgument`.
    fn prefix_upper(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        let _ = prefix;
        None
    }
}

/// The default bytewise comparator.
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
        Some(match prefix.iter().rposition(|&b| b != 0xff) {
            Some(i) => Bound::Excluded(increment_last(prefix, i.saturating_add(1))),
            None => Bound::Unbounded,
        })
    }

    #[inline]
    fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        let common = from.iter().zip(to).take_while(|(x, y)| x == y).count();
        if let (Some(&f), Some(&t)) = (from.get(common), to.get(common))
            && f < 0xff
            && f.saturating_add(1) < t
        {
            return increment_last(from, common.saturating_add(1));
        }
        from.to_vec()
    }

    #[inline]
    fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
        match key.iter().position(|&b| b != 0xff) {
            Some(i) => increment_last(key, i.saturating_add(1)),
            None => key.to_vec(),
        }
    }
}

fn increment_last(key: &[u8], len: usize) -> Vec<u8> {
    let mut out = key.get(..len).unwrap_or(key).to_vec();
    if let Some(last) = out.last_mut() {
        *last = last.saturating_add(1);
    }
    out
}

static INTERNAL_BYTEWISE: InternalKeyCmp = InternalKeyCmp(Comparator::Bytewise);

#[derive(Clone)]
pub(crate) enum Comparator {
    Bytewise,
    Custom(SharedCmp),
    InternalBytewise,
    Internal(Arc<InternalKeyCmp>),
}

impl Comparator {
    pub(crate) fn new<C: Cmp + 'static>(cmp: C) -> Comparator {
        if TypeId::of::<C>() == TypeId::of::<DefaultCmp>() {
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

    fn as_dyn(&self) -> &dyn Cmp {
        match self {
            Comparator::Bytewise => &DefaultCmp,
            Comparator::Custom(cmp) => cmp.as_ref(),
            Comparator::InternalBytewise => &INTERNAL_BYTEWISE,
            Comparator::Internal(cmp) => cmp.as_ref(),
        }
    }

    #[inline]
    pub(crate) fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        match self {
            Comparator::Bytewise => a.cmp(b),
            Comparator::Custom(cmp) => cmp.cmp(a, b),
            Comparator::InternalBytewise => INTERNAL_BYTEWISE.cmp(a, b),
            Comparator::Internal(cmp) => cmp.cmp(a, b),
        }
    }

    pub(crate) fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        self.as_dyn().find_shortest_sep(from, to)
    }

    pub(crate) fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
        self.as_dyn().find_short_succ(key)
    }

    pub(crate) fn id(&self) -> &'static str {
        self.as_dyn().id()
    }

    pub(crate) fn prefix_upper(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        self.as_dyn().prefix_upper(prefix)
    }
}

impl Cmp for Comparator {
    #[inline]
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

/// Orders internal keys by user key using the wrapped comparator, then by descending sequence
/// number.
#[derive(Clone)]
pub struct InternalKeyCmp(pub(crate) Comparator);

impl Cmp for InternalKeyCmp {
    #[inline]
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.compare(InternalKey::from_bytes(a), InternalKey::from_bytes(b))
    }

    fn id(&self) -> &'static str {
        "leveldb.InternalKeyComparator"
    }

    fn find_shortest_sep(&self, a: &[u8], b: &[u8]) -> Vec<u8> {
        let from = InternalKey::from_bytes(a).user_key().as_bytes();
        let to = InternalKey::from_bytes(b).user_key().as_bytes();
        let sep = self.0.find_shortest_sep(from, to);
        if sep.len() < from.len() && self.0.cmp(from, &sep) == Ordering::Less {
            with_max_tag(sep)
        } else {
            a.to_vec()
        }
    }

    fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
        let user = InternalKey::from_bytes(a).user_key().as_bytes();
        let succ = self.0.find_short_succ(user);
        if succ.len() < user.len() && self.0.cmp(user, &succ) == Ordering::Less {
            with_max_tag(succ)
        } else {
            a.to_vec()
        }
    }
}

impl InternalKeyCmp {
    /// Compares two internal keys.
    #[inline]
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
