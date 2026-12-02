use crate::util::key_types::{self, InternalKey, LookupKey, UserKey};
use crate::util::types;

use std::cmp::Ordering;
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

    #[inline]
    fn find_shortest_sep(&self, a: &[u8], b: &[u8]) -> Vec<u8> {
        if a == b {
            return a.to_vec();
        }

        let min = if a.len() < b.len() { a.len() } else { b.len() };
        let mut diff_at = 0;

        while diff_at < min && a[diff_at] == b[diff_at] {
            diff_at += 1;
        }

        // Try to find a short separator by looking ONLY at the first byte where a and b differ
        // (diff_at). Only the prefix up to diff_at is known to be shared between a and b, so
        // checking further positions can synthesize a "sep" that is not actually between a and b
        // (e.g. a="foo", b="bar": the first mismatch is at index 0, but continuing to index 2
        // would build the invalid separator "fop", which is greater than "bar"). Inspect only
        // diff_at, never loop further.
        if diff_at < min {
            let diff = a[diff_at];
            if diff < 0xff && diff + 1 < b[diff_at] {
                let mut sep = Vec::from(&a[..=diff_at]);
                sep[diff_at] += 1;
                assert_eq!(self.cmp(&sep, b), Ordering::Less);
                return sep;
            }
        }

        let mut sep = a.to_vec();
        let Some(i) = sep.iter().rposition(|&byte| byte < 0xff) else {
            return sep;
        };
        sep[i] += 1;
        if self.cmp(&sep, b) == Ordering::Less {
            return sep;
        }
        a.to_vec()
    }

    #[inline]
    fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
        let mut result = a.to_vec();
        for i in 0..a.len() {
            if a[i] != 0xff {
                result[i] += 1;
                result.resize(i + 1, 0);
                return result;
            }
        }
        // `a` is a run of 0xff bytes (or empty): it can't be shortened, so leave it unchanged
        // rather than growing it.
        result
    }
}

/// The comparator the engine holds: the user's order, or the internal key order built on it. The default bytewise order is its own variant, so the hot
/// paths compare with an inlined `<[u8]>::cmp` and only a custom comparator pays a virtual call.
#[derive(Clone)]
pub(crate) enum Comparator {
    Bytewise,
    Custom(SharedCmp),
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
        Comparator::Internal(Arc::new(InternalKeyCmp(user)))
    }

    #[inline]
    pub(crate) fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        match self {
            Comparator::Bytewise => a.cmp(b),
            Comparator::Custom(cmp) => cmp.cmp(a, b),
            Comparator::Internal(cmp) => cmp.cmp(a, b),
        }
    }

    #[inline]
    pub(crate) fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        match self {
            Comparator::Bytewise => DefaultCmp.find_shortest_sep(from, to),
            Comparator::Custom(cmp) => cmp.find_shortest_sep(from, to),
            Comparator::Internal(cmp) => cmp.find_shortest_sep(from, to),
        }
    }

    #[inline]
    pub(crate) fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
        match self {
            Comparator::Bytewise => DefaultCmp.find_short_succ(key),
            Comparator::Custom(cmp) => cmp.find_short_succ(key),
            Comparator::Internal(cmp) => cmp.find_short_succ(key),
        }
    }

    pub(crate) fn id(&self) -> &'static str {
        match self {
            Comparator::Bytewise => DefaultCmp.id(),
            Comparator::Custom(cmp) => cmp.id(),
            Comparator::Internal(cmp) => cmp.id(),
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
}

/// Orders internal keys: by user key (using the wrapped user comparator), then by descending
/// sequence number. As a `Cmp`, it is the comparator of tables holding internal keys.
#[derive(Clone)]
pub struct InternalKeyCmp(pub(crate) Comparator);

impl Cmp for InternalKeyCmp {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.compare(InternalKey::from_bytes(a), InternalKey::from_bytes(b))
    }

    /// Not the name recorded in the MANIFEST: that is the user comparator's id (`self.0.id()`).
    fn id(&self) -> &'static str {
        "leveldb.InternalKeyComparator"
    }

    fn find_shortest_sep(&self, a: &[u8], b: &[u8]) -> Vec<u8> {
        let start_ukey = InternalKey::from_bytes(a).user_key().as_bytes();
        let limit_ukey = InternalKey::from_bytes(b).user_key().as_bytes();
        let sep: Vec<u8> = self.0.find_shortest_sep(start_ukey, limit_ukey);

        // Like LevelDB, only a strictly shorter user key replaces `a`; any other result (an
        // equal-length or widened key) is discarded. It is tagged with the maximum sequence
        // number so that it sorts before every entry of its user key.
        if sep.len() < start_ukey.len() && self.0.cmp(start_ukey, &sep) == Ordering::Less {
            return LookupKey::new(&sep, types::SequenceNumber::MAX)
                .internal_key()
                .as_bytes()
                .to_vec();
        }
        a.to_vec()
    }

    fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
        // Only replace the key when the successor is both shorter AND still compares greater than
        // the original user key -- in that case retag it with the max sequence number (matching
        // find_shortest_sep's analogous guard above). Otherwise (e.g. the all-0xff case, where the
        // key can't be shortened and comes back unchanged), leave the original internal key
        // completely unchanged.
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
mod tests {
    use super::*;
    use crate::util::types::SequenceNumber;
    use key_types::LookupKey;

    #[test]
    fn test_cmp_defaultcmp_shortest_sep() {
        assert_eq!(
            DefaultCmp.find_shortest_sep("abcd".as_bytes(), "abcf".as_bytes()),
            "abce".as_bytes()
        );
        assert_eq!(
            DefaultCmp.find_shortest_sep("abc".as_bytes(), "acd".as_bytes()),
            "abd".as_bytes()
        );
        assert_eq!(
            DefaultCmp.find_shortest_sep("abcdefghi".as_bytes(), "abcffghi".as_bytes()),
            "abce".as_bytes()
        );
        assert_eq!(
            DefaultCmp.find_shortest_sep("a".as_bytes(), "a".as_bytes()),
            "a".as_bytes()
        );
        assert_eq!(
            DefaultCmp.find_shortest_sep("a".as_bytes(), "b".as_bytes()),
            "a".as_bytes()
        );
        assert_eq!(
            DefaultCmp.find_shortest_sep("abc".as_bytes(), "zzz".as_bytes()),
            "b".as_bytes()
        );
        assert_eq!(
            DefaultCmp.find_shortest_sep("yyy".as_bytes(), "z".as_bytes()),
            "yyz".as_bytes()
        );
        assert_eq!(
            DefaultCmp.find_shortest_sep("".as_bytes(), "".as_bytes()),
            "".as_bytes()
        );
        // Empty `a` with non-empty `b` must not underflow; nothing shorter than the empty key
        // exists, so `a` is returned unchanged.
        assert_eq!(
            DefaultCmp.find_shortest_sep("".as_bytes(), "abc".as_bytes()),
            "".as_bytes()
        );
    }

    #[test]
    fn test_cmp_defaultcmp_shortest_sep_returns_a_without_a_shorter_separator() {
        let cases: [(&[u8], &[u8]); 4] = [
            (b"abc", &[b'a', b'b', b'c', 0]),
            (b"abc", b"abd"),
            (&[0xff, 0xff], &[0xff, 0xff, 1]),
            (b"a", b"b"),
        ];
        for (a, b) in cases {
            assert_eq!(DefaultCmp.find_shortest_sep(a, b), a);
        }
    }

    #[test]
    fn test_cmp_defaultcmp_shortest_sep_property() {
        let mut state = 0x2545_f491_u32;
        let mut next = move |bound: usize| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as usize % bound
        };
        let alphabet = [0u8, 1, 0x7f, 0xfe, 0xff];
        for _ in 0..20_000 {
            let mut random_key = || -> Vec<u8> {
                let len = next(6);
                (0..len).map(|_| alphabet[next(alphabet.len())]).collect()
            };
            let mut a = random_key();
            let mut b = random_key();
            if a > b {
                std::mem::swap(&mut a, &mut b);
            }
            let sep = DefaultCmp.find_shortest_sep(&a, &b);
            assert!(sep >= a, "sep {sep:?} below a {a:?}");
            assert!(sep.len() <= a.len(), "sep {sep:?} longer than a {a:?}");
            assert!(sep < b || sep == a, "sep {sep:?} not below b {b:?}");
        }
    }

    #[test]
    fn test_cmp_defaultcmp_short_succ() {
        assert_eq!(
            DefaultCmp.find_short_succ("abcd".as_bytes()),
            "b".as_bytes()
        );
        assert_eq!(
            DefaultCmp.find_short_succ("zzzz".as_bytes()),
            "{".as_bytes()
        );
        // A key that can't be shortened (empty, or a run of 0xff bytes) is left unchanged,
        // matching the upstream comparator.
        assert_eq!(DefaultCmp.find_short_succ(&[]), &[] as &[u8]);
        assert_eq!(
            DefaultCmp.find_short_succ(&[0xff, 0xff, 0xff]),
            &[0xff, 0xff, 0xff]
        );
    }

    #[test]
    fn test_cmp_internalkeycmp_shortest_sep() {
        let cmp = InternalKeyCmp(Comparator::Bytewise);
        let ikey = |k: &str, seq| {
            LookupKey::new(k.as_bytes(), SequenceNumber::of(seq))
                .internal_key()
                .as_bytes()
                .to_vec()
        };

        // A strictly shorter user key replaces the start key and sorts before every entry for
        // that user key.
        assert_eq!(
            cmp.find_shortest_sep(&ikey("abc", 1), &ikey("zzz", 2)),
            ikey("b", types::SequenceNumber::MAX.get())
        );

        // Otherwise the start key is kept unchanged, sequence number included.
        for (a, b) in [
            ("abcd", "abcf"),
            ("abcd", "abce"),
            ("abc", "acd"),
            ("abc", "abe"),
            ("b", "f"),
            ("", ""),
            ("abc", "abc"),
        ] {
            assert_eq!(cmp.find_shortest_sep(&ikey(a, 5), &ikey(b, 2)), ikey(a, 5));
        }
    }

    #[test]
    fn test_cmp_internalkeycmp_id() {
        assert_eq!(
            InternalKeyCmp(Comparator::Bytewise).id(),
            "leveldb.InternalKeyComparator"
        );
    }

    #[test]
    fn test_cmp_internalkeycmp() {
        let cmp = InternalKeyCmp(Comparator::Bytewise);
        // abc@2 < abc@1 < abd@3: the newer entry of a user key sorts first.
        let newer_abc = LookupKey::new("abc".as_bytes(), SequenceNumber::of(2))
            .internal_key()
            .as_bytes()
            .to_vec();
        let older_abc = LookupKey::new("abc".as_bytes(), SequenceNumber::of(1))
            .internal_key()
            .as_bytes()
            .to_vec();
        let abd = LookupKey::new("abd".as_bytes(), SequenceNumber::of(3))
            .internal_key()
            .as_bytes()
            .to_vec();
        let xyy = UserKey::from_bytes(b"xyy");
        let xyz = UserKey::from_bytes(b"xyz");

        assert_eq!(Ordering::Less, cmp.cmp(&newer_abc, &older_abc));
        assert_eq!(Ordering::Equal, cmp.cmp(&newer_abc, &newer_abc));
        assert_eq!(Ordering::Greater, cmp.cmp(&older_abc, &newer_abc));
        assert_eq!(Ordering::Less, cmp.cmp(&newer_abc, &abd));
        assert_eq!(Ordering::Less, cmp.user_compare(xyy, xyz));
        assert_eq!(Ordering::Greater, cmp.user_compare(xyz, xyy));
    }

    #[test]
    fn test_cpp_port_internal_key_short_separator() {
        use crate::util::key_types::ValueType;

        fn ikey(key: &str, seq: u64, vt: ValueType) -> Vec<u8> {
            LookupKey::new_full(key.as_bytes(), SequenceNumber::of(seq), vt)
                .internal_key()
                .as_bytes()
                .to_vec()
        }

        let cmp = InternalKeyCmp(Comparator::Bytewise);

        // When user keys are the same, the separator is the first key unchanged,
        // regardless of how the sequence numbers/types compare.
        assert_eq!(
            ikey("foo", 100, ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foo", 100, ValueType::TypeValue),
                &ikey("foo", 99, ValueType::TypeValue)
            )
        );
        assert_eq!(
            ikey("foo", 100, ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foo", 100, ValueType::TypeValue),
                &ikey("foo", 101, ValueType::TypeValue)
            )
        );
        assert_eq!(
            ikey("foo", 100, ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foo", 100, ValueType::TypeValue),
                &ikey("foo", 100, ValueType::TypeValue)
            )
        );
        assert_eq!(
            ikey("foo", 100, ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foo", 100, ValueType::TypeValue),
                &ikey("foo", 100, ValueType::TypeDeletion)
            )
        );

        // When user keys are misordered (start > limit), the separator is the
        // first key unchanged.
        assert_eq!(
            ikey("foo", 100, ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foo", 100, ValueType::TypeValue),
                &ikey("bar", 99, ValueType::TypeValue)
            )
        );

        // When user keys differ but are correctly ordered.
        assert_eq!(
            ikey("g", types::SequenceNumber::MAX.get(), ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foo", 100, ValueType::TypeValue),
                &ikey("hello", 200, ValueType::TypeValue)
            )
        );

        // When the start user key is a prefix of the limit user key.
        assert_eq!(
            ikey("foo", 100, ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foo", 100, ValueType::TypeValue),
                &ikey("foobar", 200, ValueType::TypeValue)
            )
        );

        // When the limit user key is a prefix of the start user key.
        assert_eq!(
            ikey("foobar", 100, ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foobar", 100, ValueType::TypeValue),
                &ikey("foo", 200, ValueType::TypeValue)
            )
        );
    }

    #[test]
    fn test_cpp_port_internal_key_shortest_successor() {
        use crate::util::key_types::ValueType;

        fn ikey(key: &str, seq: u64, vt: ValueType) -> Vec<u8> {
            LookupKey::new_full(key.as_bytes(), SequenceNumber::of(seq), vt)
                .internal_key()
                .as_bytes()
                .to_vec()
        }

        let cmp = InternalKeyCmp(Comparator::Bytewise);

        assert_eq!(
            ikey("g", types::SequenceNumber::MAX.get(), ValueType::TypeValue),
            cmp.find_short_succ(&ikey("foo", 100, ValueType::TypeValue))
        );
        // Raw 0xff bytes (not valid UTF-8), so built directly instead of via the
        // `&str`-based `ikey` helper.
        let ff_ff = LookupKey::new_full(
            &[0xffu8, 0xff],
            SequenceNumber::of(100),
            ValueType::TypeValue,
        )
        .internal_key()
        .as_bytes()
        .to_vec();
        assert_eq!(ff_ff, cmp.find_short_succ(&ff_ff));
    }
}
