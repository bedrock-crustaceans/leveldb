use crate::util::key_types::{self, InternalKey, UserKey, with_max_tag};

use std::any::TypeId;
use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::Arc;

/// A total order over keys. Implementations can wrap an inner comparator, and a comparator chosen
/// at run time can be passed as an `Arc<dyn Comparator>` or `Box<dyn Comparator>`.
pub trait Comparator: Send + Sync {
    /// Compares two byte strings.
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering;

    /// Returns a byte string `s` with `from <= s < to` in this order, given that `from < to`. It
    /// is stored in the index of a table, so a short one saves space. Defaults to `from`, which
    /// is always correct.
    fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        let _ = to;
        from.to_vec()
    }

    /// Returns a byte string `s` with `s >= key` in this order. It is stored in the index of a
    /// table, so a short one saves space. Defaults to `key`, which is always correct.
    fn successor(&self, key: &[u8]) -> Vec<u8> {
        key.to_vec()
    }

    /// The comparator's name, recorded in the MANIFEST and checked when a database is reopened.
    /// It must not change for the same order. A wrapper may return its inner comparator's name.
    fn name(&self) -> &str;

    /// The bound that every key starting with `prefix` is below, if the order keeps those keys
    /// together right after `prefix`. `None`, the default, means it does not, and an iterator
    /// over a prefix fails with `InvalidArgument`.
    fn prefix_bound(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        let _ = prefix;
        None
    }
}

macro_rules! forward_comparator {
    ($($pointer:ident),*) => {$(
        impl<T: Comparator + ?Sized> Comparator for $pointer<T> {
            fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
                (**self).compare(a, b)
            }

            fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
                (**self).separator(from, to)
            }

            fn successor(&self, key: &[u8]) -> Vec<u8> {
                (**self).successor(key)
            }

            fn name(&self) -> &str {
                (**self).name()
            }

            fn prefix_bound(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
                (**self).prefix_bound(prefix)
            }
        }
    )*};
}

forward_comparator!(Arc, Box);

/// The default bytewise comparator.
#[derive(Clone, Copy, Debug, Default)]
pub struct BytewiseComparator;

impl Comparator for BytewiseComparator {
    #[inline]
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        a.cmp(b)
    }

    fn name(&self) -> &'static str {
        "leveldb.BytewiseComparator"
    }

    fn prefix_bound(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        Some(match prefix.iter().rposition(|&b| b != 0xff) {
            Some(i) => Bound::Excluded(increment_last(prefix, i.saturating_add(1))),
            None => Bound::Unbounded,
        })
    }

    #[inline]
    fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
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
    fn successor(&self, key: &[u8]) -> Vec<u8> {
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

static INTERNAL_BYTEWISE: InternalKeyComparator = InternalKeyComparator(KeyOrder::Bytewise);

#[derive(Clone)]
pub(crate) enum KeyOrder {
    Bytewise,
    Custom(Arc<dyn Comparator>),
    InternalBytewise,
    Internal(Arc<InternalKeyComparator>),
}

impl KeyOrder {
    pub(crate) fn new<C: Comparator + 'static>(cmp: C) -> KeyOrder {
        if TypeId::of::<C>() == TypeId::of::<BytewiseComparator>() {
            KeyOrder::Bytewise
        } else {
            KeyOrder::Custom(Arc::new(cmp))
        }
    }

    pub(crate) fn internal(user: KeyOrder) -> KeyOrder {
        match user {
            KeyOrder::Bytewise => KeyOrder::InternalBytewise,
            user => KeyOrder::Internal(Arc::new(InternalKeyComparator(user))),
        }
    }

    fn as_dyn(&self) -> &dyn Comparator {
        match self {
            KeyOrder::Bytewise => &BytewiseComparator,
            KeyOrder::Custom(cmp) => cmp.as_ref(),
            KeyOrder::InternalBytewise => &INTERNAL_BYTEWISE,
            KeyOrder::Internal(cmp) => cmp.as_ref(),
        }
    }

    #[inline]
    pub(crate) fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        match self {
            KeyOrder::Bytewise => a.cmp(b),
            KeyOrder::Custom(cmp) => cmp.compare(a, b),
            KeyOrder::InternalBytewise => INTERNAL_BYTEWISE.compare(a, b),
            KeyOrder::Internal(cmp) => cmp.compare(a, b),
        }
    }

    pub(crate) fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        self.as_dyn().separator(from, to)
    }

    pub(crate) fn successor(&self, key: &[u8]) -> Vec<u8> {
        self.as_dyn().successor(key)
    }

    pub(crate) fn name(&self) -> &str {
        self.as_dyn().name()
    }

    pub(crate) fn prefix_bound(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        self.as_dyn().prefix_bound(prefix)
    }
}

impl Comparator for KeyOrder {
    #[inline]
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        KeyOrder::compare(self, a, b)
    }

    fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        KeyOrder::separator(self, from, to)
    }

    fn successor(&self, key: &[u8]) -> Vec<u8> {
        KeyOrder::successor(self, key)
    }

    fn name(&self) -> &str {
        KeyOrder::name(self)
    }

    fn prefix_bound(&self, prefix: &[u8]) -> Option<Bound<Vec<u8>>> {
        KeyOrder::prefix_bound(self, prefix)
    }
}

/// Orders internal keys by user key using the wrapped comparator, then by descending sequence
/// number.
#[derive(Clone)]
pub struct InternalKeyComparator(pub(crate) KeyOrder);

impl Comparator for InternalKeyComparator {
    #[inline]
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.compare_keys(InternalKey::from_bytes(a), InternalKey::from_bytes(b))
    }

    fn name(&self) -> &'static str {
        "leveldb.InternalKeyComparator"
    }

    fn separator(&self, a: &[u8], b: &[u8]) -> Vec<u8> {
        let from = InternalKey::from_bytes(a).user_key().as_bytes();
        let to = InternalKey::from_bytes(b).user_key().as_bytes();
        if self.0.compare(from, to) != Ordering::Less {
            return a.to_vec();
        }
        let sep = self.0.separator(from, to);
        if sep.len() < from.len() && self.0.compare(from, &sep) == Ordering::Less {
            with_max_tag(sep)
        } else {
            a.to_vec()
        }
    }

    fn successor(&self, a: &[u8]) -> Vec<u8> {
        let user = InternalKey::from_bytes(a).user_key().as_bytes();
        let succ = self.0.successor(user);
        if succ.len() < user.len() && self.0.compare(user, &succ) == Ordering::Less {
            with_max_tag(succ)
        } else {
            a.to_vec()
        }
    }
}

impl InternalKeyComparator {
    /// Compares two internal keys.
    #[inline]
    pub fn compare_keys(&self, a: InternalKey<'_>, b: InternalKey<'_>) -> Ordering {
        key_types::compare_internal_keys(&self.0, a, b)
    }

    /// Compares two user keys with the wrapped user comparator.
    pub fn compare_user_keys(&self, a: UserKey<'_>, b: UserKey<'_>) -> Ordering {
        self.0.compare(a.as_bytes(), b.as_bytes())
    }
}

#[cfg(test)]
mod tests;
