use crate::util::key_types::{self, LookupKey};
use crate::util::types;

use std::cmp::Ordering;
use std::sync::Arc;

type WrappedCmp = Arc<dyn Cmp + Send + Sync>;

/// Comparator trait, supporting types that can be nested (i.e., add additional functionality on
/// top of an inner comparator)
pub trait Cmp {
    /// Compare to byte strings, bytewise.
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering;

    /// Return the shortest byte string that compares "Greater" to the first argument and "Less" to
    /// the second one.
    fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8>;
    /// Return the shortest byte string that compares "Greater" to the argument.
    fn find_short_succ(&self, key: &[u8]) -> Vec<u8>;

    /// A unique identifier for a comparator. A comparator wrapper (like MemtableKeyCmp) may
    /// return the id of its inner comparator.
    fn id(&self) -> &'static str;
}

/// The default byte-wise comparator.
#[derive(Clone)]
pub struct DefaultCmp;

impl Cmp for DefaultCmp {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        a.cmp(b)
    }

    fn id(&self) -> &'static str {
        "leveldb.BytewiseComparator"
    }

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
                let mut sep = Vec::from(&a[0..diff_at + 1]);
                sep[diff_at] += 1;
                assert!(self.cmp(&sep, b) == Ordering::Less);
                return sep;
            }
        }

        // If `a` is empty, no shorter (or equal-length) separator can be constructed; return `a`
        // unchanged.
        if a.is_empty() {
            return a.to_vec();
        }

        let mut sep = Vec::with_capacity(a.len() + 1);
        sep.extend_from_slice(a);
        // Try increasing a and check if it's still smaller than b. First find the last byte
        // smaller than 0xff, and then increment that byte. Only if the separator is lesser than b,
        // return it.
        let mut i = a.len() - 1;
        while i > 0 && sep[i] == 0xff {
            i -= 1;
        }
        if sep[i] < 0xff {
            sep[i] += 1;
            if self.cmp(&sep, b) == Ordering::Less {
                return sep;
            } else {
                sep[i] -= 1;
            }
        }

        // Backup case: either `a` is full of 0xff, or all different places are less than 2
        // characters apart.
        // The result is not necessarily short, but a good separator: e.g., "abc" vs "abd" ->
        // "abc\0", which is greater than abc and lesser than abd.
        // Append a 0 byte; by making it longer than a, it will compare greater to it.
        sep.extend_from_slice(&[0]);
        sep
    }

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

/// Same as memtable_key_cmp, but for InternalKeys.
#[derive(Clone)]
pub struct InternalKeyCmp(pub Arc<dyn Cmp + Send + Sync>);

impl Cmp for InternalKeyCmp {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        key_types::cmp_internal_key(self.0.as_ref(), a, b)
    }

    /// Not the name recorded in the MANIFEST: that is the user comparator's id (`self.0.id()`).
    fn id(&self) -> &'static str {
        "leveldb.InternalKeyComparator"
    }

    fn find_shortest_sep(&self, a: &[u8], b: &[u8]) -> Vec<u8> {
        if a == b {
            return a.to_vec();
        }

        let (_, seqa, keya) = key_types::parse_internal_key(a);
        let (_, _, keyb) = key_types::parse_internal_key(b);

        let sep: Vec<u8> = self.0.find_shortest_sep(keya, keyb);

        if sep.len() < keya.len() && self.0.cmp(keya, &sep) == Ordering::Less {
            return LookupKey::new(&sep, types::MAX_SEQUENCE_NUMBER)
                .internal_key()
                .to_vec();
        }

        // `sep` may come from the user comparator's "backup" separator search (widening rather
        // than shortening `keya`, e.g. "abcd"/"abce" -> "abcd\0"). NOTE: callers are expected to
        // always pass keya <= keyb; if that contract is violated, the backup search can produce a
        // `sep` that isn't actually between `keya` and `keyb` (e.g. keya="foo" > keyb="bar" gives
        // sep="foo\0", which is > "bar", not < it). Only use `sep` once it is verified to actually
        // be a valid separator (keya < sep < keyb); otherwise leave `a` completely unchanged.
        if sep != keya
            && self.0.cmp(keya, &sep) == Ordering::Less
            && self.0.cmp(&sep, keyb) == Ordering::Less
        {
            return LookupKey::new(&sep, seqa).internal_key().to_vec();
        }
        a.to_vec()
    }

    fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
        // Only replace the key when the successor is both shorter AND still compares greater than
        // the original user key -- in that case retag it with the max sequence number (matching
        // find_shortest_sep's analogous guard above). Otherwise (e.g. the all-0xff case, where the
        // key can't be shortened and comes back unchanged), leave the original internal key
        // completely unchanged.
        let (_, _, key) = key_types::parse_internal_key(a);
        let succ: Vec<u8> = self.0.find_short_succ(key);
        if succ.len() < key.len() && self.0.cmp(key, &succ) == Ordering::Less {
            return LookupKey::new(&succ, types::MAX_SEQUENCE_NUMBER)
                .internal_key()
                .to_vec();
        }
        a.to_vec()
    }
}

impl InternalKeyCmp {
    /// cmp_inner compares a and b using the underlying comparator (the "user comparator").
    pub fn cmp_inner(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.0.cmp(a, b)
    }
}

/// An internal comparator wrapping a user-supplied comparator. This comparator is used to compare
/// memtable keys, which contain length prefixes and a sequence number.
/// The ordering is determined by asking the wrapped comparator; ties are broken by *reverse*
/// ordering the sequence numbers. (This means that when having an entry abx/4 and seRching for
/// abx/5, then abx/4 is counted as "greater-or-equal", making snapshot functionality work at all)
#[derive(Clone)]
pub struct MemtableKeyCmp(pub Arc<dyn Cmp + Send + Sync>);

impl Cmp for MemtableKeyCmp {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        key_types::cmp_memtable_key(self.0.as_ref(), a, b)
    }

    fn id(&self) -> &'static str {
        self.0.id()
    }

    // The following two impls should not be used (by principle) although they should be correct.
    // They will crash the program.
    fn find_shortest_sep(&self, _: &[u8], _: &[u8]) -> Vec<u8> {
        panic!("find* functions are invalid on MemtableKeyCmp");
    }

    fn find_short_succ(&self, _: &[u8]) -> Vec<u8> {
        panic!("find* functions are invalid on MemtableKeyCmp");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            "a\0".as_bytes()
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
        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));
        assert_eq!(
            cmp.find_shortest_sep(
                LookupKey::new("abcd".as_bytes(), 1).internal_key(),
                LookupKey::new("abcf".as_bytes(), 2).internal_key()
            ),
            LookupKey::new("abce".as_bytes(), 1).internal_key()
        );
        assert_eq!(
            cmp.find_shortest_sep(
                LookupKey::new("abcd".as_bytes(), 1).internal_key(),
                LookupKey::new("abce".as_bytes(), 2).internal_key()
            ),
            LookupKey::new("abcd\0".as_bytes(), 1).internal_key()
        );
        assert_eq!(
            cmp.find_shortest_sep(
                LookupKey::new("abc".as_bytes(), 1).internal_key(),
                LookupKey::new("zzz".as_bytes(), 2).internal_key()
            ),
            LookupKey::new("b".as_bytes(), types::MAX_SEQUENCE_NUMBER).internal_key()
        );
        assert_eq!(
            cmp.find_shortest_sep(
                LookupKey::new("abc".as_bytes(), 1).internal_key(),
                LookupKey::new("acd".as_bytes(), 2).internal_key()
            ),
            LookupKey::new("abd".as_bytes(), 1).internal_key()
        );
        assert_eq!(
            cmp.find_shortest_sep(
                LookupKey::new("abc".as_bytes(), 1).internal_key(),
                LookupKey::new("abe".as_bytes(), 2).internal_key()
            ),
            LookupKey::new("abd".as_bytes(), 1).internal_key()
        );
        assert_eq!(
            cmp.find_shortest_sep(
                LookupKey::new("".as_bytes(), 1).internal_key(),
                LookupKey::new("".as_bytes(), 2).internal_key()
            ),
            LookupKey::new("".as_bytes(), 1).internal_key()
        );
        assert_eq!(
            cmp.find_shortest_sep(
                LookupKey::new("abc".as_bytes(), 2).internal_key(),
                LookupKey::new("abc".as_bytes(), 2).internal_key()
            ),
            LookupKey::new("abc".as_bytes(), 2).internal_key()
        );
    }

    #[test]
    fn test_cmp_internalkeycmp_id() {
        assert_eq!(
            InternalKeyCmp(Arc::new(DefaultCmp)).id(),
            "leveldb.InternalKeyComparator"
        );
    }

    #[test]
    fn test_cmp_internalkeycmp() {
        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));
        // a < b < c
        let a = LookupKey::new("abc".as_bytes(), 2).internal_key().to_vec();
        let b = LookupKey::new("abc".as_bytes(), 1).internal_key().to_vec();
        let c = LookupKey::new("abd".as_bytes(), 3).internal_key().to_vec();
        let d = "xyy".as_bytes();
        let e = "xyz".as_bytes();

        assert_eq!(Ordering::Less, cmp.cmp(&a, &b));
        assert_eq!(Ordering::Equal, cmp.cmp(&a, &a));
        assert_eq!(Ordering::Greater, cmp.cmp(&b, &a));
        assert_eq!(Ordering::Less, cmp.cmp(&a, &c));
        assert_eq!(Ordering::Less, cmp.cmp_inner(d, e));
        assert_eq!(Ordering::Greater, cmp.cmp_inner(e, d));
    }

    // Internal keys here are plain byte slices built via LookupKey rather than a
    // dedicated InternalKey type, so a key/seq/type triple is constructed via
    // LookupKey::new_full(...).internal_key().
    #[test]
    fn test_cpp_port_internal_key_short_separator() {
        use crate::util::key_types::ValueType;

        fn ikey(key: &str, seq: u64, vt: ValueType) -> Vec<u8> {
            LookupKey::new_full(key.as_bytes(), seq, vt)
                .internal_key()
                .to_vec()
        }

        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));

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
            ikey("g", types::MAX_SEQUENCE_NUMBER, ValueType::TypeValue),
            cmp.find_shortest_sep(
                &ikey("foo", 100, ValueType::TypeValue),
                &ikey("hello", 200, ValueType::TypeValue)
            )
        );

        // When start user key is a prefix of the limit user key: `find_shortest_sep`
        // still tries a "widen and append a 0 byte" backup search even in the
        // prefix case, and that backup result ("foo\0") IS a valid separator
        // (keya="foo" < "foo\0" < keyb="foobar"), so it gets used, tagged with the
        // original sequence number.
        assert_eq!(
            ikey("foo\0", 100, ValueType::TypeValue),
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
            LookupKey::new_full(key.as_bytes(), seq, vt)
                .internal_key()
                .to_vec()
        }

        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));

        assert_eq!(
            ikey("g", types::MAX_SEQUENCE_NUMBER, ValueType::TypeValue),
            cmp.find_short_succ(&ikey("foo", 100, ValueType::TypeValue))
        );
        // Raw 0xff bytes (not valid UTF-8), so built directly instead of via the
        // `&str`-based `ikey` helper.
        let ff_ff = LookupKey::new_full(&[0xffu8, 0xff], 100, ValueType::TypeValue)
            .internal_key()
            .to_vec();
        assert_eq!(ff_ff, cmp.find_short_succ(&ff_ff));
    }

    // Internal keys are plain byte slices/Vec<u8> built via LookupKey and
    // manipulated with free functions (parse_internal_key, cmp_internal_key)
    // rather than a dedicated struct with a debug-string method, so there is
    // nothing to test here beyond what the other cases already cover.

    // Encode/decode round-tripping is covered in key_types.rs
    // (memtable_key_roundtrip proptest for encode/decode across many seq values
    // and both ValueTypes; test_parse_internal_key_truncated for the
    // empty/too-short decode case).

    #[test]
    fn test_cmp_memtablekeycmp_corrupt_keys_no_panic() {
        // Malformed memtable keys (here a claimed key length of 1, smaller than the 8-byte tag)
        // must not panic/underflow; cmp_memtable_key falls back to a raw byte comparison.
        let cmp = MemtableKeyCmp(Arc::new(DefaultCmp));
        assert_eq!(Ordering::Less, cmp.cmp(&[1, 2, 3], &[4, 5, 6]));
    }
}
