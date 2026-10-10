use crate::util::cmp::Cmp;
use crate::util::types::{SequenceNumber, MAX_SEQUENCE_NUMBER};

use std::cmp::Ordering;
use std::io::Write;

use integer_encoding::{FixedInt, FixedIntWriter, VarInt, VarIntWriter};

// The following typedefs are used to distinguish between the different key formats used internally
// by different modules.

// TODO: At some point, convert those into actual types with conversions between them. That's a lot
// of boilerplate, but increases type safety.

#[derive(Debug, Clone, Copy, PartialOrd, PartialEq)]
pub enum ValueType {
    TypeDeletion = 0,
    TypeValue = 1,
}

/// A MemtableKey consists of the following elements: [keylen, key, tag, (vallen, value)] where
/// keylen is a varint32 encoding the length of key+tag. tag is a fixed 8 bytes segment encoding
/// the entry type and the sequence number. vallen and value are optional components at the end.
pub type MemtableKey<'a> = &'a [u8];

/// A UserKey is the actual key supplied by the calling application, without any internal
/// decorations.
pub type UserKey<'a> = &'a [u8];

/// An InternalKey consists of [key, tag], so it's basically a MemtableKey without the initial
/// length specification. This type is used as item type of MemtableIterator, and as the key
/// type of tables.
pub type InternalKey<'a> = &'a [u8];

/// A LookupKey is the first part of a memtable key, consisting of [keylen: varint32, key: *u8,
/// tag: u64]
/// keylen is the length of key plus 8 (for the tag; this for LevelDB compatibility)
#[derive(Clone, Debug)]
pub struct LookupKey {
    key: Vec<u8>,
    key_offset: usize,
}

const U64_SPACE: usize = 8;

impl LookupKey {
    pub fn new(k: UserKey, s: SequenceNumber) -> LookupKey {
        LookupKey::new_full(k, s, ValueType::TypeValue)
    }

    pub fn new_full(k: UserKey, s: SequenceNumber, t: ValueType) -> LookupKey {
        // The sequence number is packed into the upper 56 bits of the tag (see
        // build_memtable_key); a value larger than MAX_SEQUENCE_NUMBER would overflow into
        // the type byte and corrupt both fields. This is an internal invariant (sequence
        // numbers are assigned by the DB, never by external data), so a debug_assert catches it
        // without a release-mode panic.
        debug_assert!(s <= MAX_SEQUENCE_NUMBER);
        let mut key = Vec::new();
        let internal_keylen = k.len() + U64_SPACE;
        key.resize(k.len() + internal_keylen.required_space() + U64_SPACE, 0);

        {
            let mut writer = key.as_mut_slice();
            writer
                .write_varint(internal_keylen)
                .expect("write to slice failed");
            writer.write_all(k).expect("write to slice failed");
            writer
                .write_fixedint((s << 8) | t as u64)
                .expect("write to slice failed");
        }

        LookupKey {
            key,
            key_offset: internal_keylen.required_space(),
        }
    }

    /// Returns the full memtable-formatted key.
    pub fn memtable_key<'a>(&'a self) -> MemtableKey<'a> {
        self.key.as_slice()
    }

    /// Returns only the user key portion.
    pub fn user_key<'a>(&'a self) -> UserKey<'a> {
        &self.key[self.key_offset..self.key.len() - 8]
    }

    /// Returns key and tag.
    pub fn internal_key<'a>(&'a self) -> InternalKey<'a> {
        &self.key[self.key_offset..]
    }
}

/// Parses a tag into (type, sequence number). Returns `None` if the type byte does not
/// correspond to a known `ValueType`, rejecting any byte greater than the highest known type,
/// matching canonical LevelDB behavior. The sequence number is always recoverable from the upper
/// 56 bits, so callers that only need the sequence (e.g. comparators) can fall back to `tag >> 8`.
pub fn parse_tag(tag: u64) -> Option<(ValueType, u64)> {
    let seq = tag >> 8;
    let typ = tag & 0xff;

    match typ {
        0 => Some((ValueType::TypeDeletion, seq)),
        1 => Some((ValueType::TypeValue, seq)),
        // Any other type byte indicates corruption; do not silently treat it as a value.
        _ => None,
    }
}

/// A memtable key is a bytestring containing (keylen, key, tag, vallen, val). This function
/// builds such a key. It's called key because the underlying Map implementation will only be
/// concerned with keys; the value field is not used (instead, the value is encoded in the key,
/// and for lookups we just search for the next bigger entry).
/// keylen is the length of key + 8 (to account for the tag)
pub fn build_memtable_key(key: &[u8], value: &[u8], t: ValueType, seq: SequenceNumber) -> Vec<u8> {
    // Encodes key and value into the key that is used for insertion into the SkipMap.
    // The format is: [key_size: varint32, key_data: [u8], flags: u64, value_size: varint32,
    // value_data: [u8]]

    // See LookupKey::new_full: seq is packed into the upper 56 bits of the tag, so a value
    // exceeding MAX_SEQUENCE_NUMBER would overflow into the type byte. Sequence numbers are an
    // internal, DB-assigned invariant, so a debug_assert catches it here too.
    debug_assert!(seq <= MAX_SEQUENCE_NUMBER);
    let keysize = key.len() + U64_SPACE;
    let valsize = value.len();
    let mut buf =
        vec![0_u8; keysize + valsize + keysize.required_space() + valsize.required_space()];

    {
        let mut writer = buf.as_mut_slice();
        writer.write_varint(keysize).expect("write to slice failed");
        writer.write_all(key).expect("write to slice failed");
        writer
            .write_fixedint((t as u64) | (seq << 8))
            .expect("write to slice failed");
        writer.write_varint(valsize).expect("write to slice failed");
        writer.write_all(value).expect("write to slice failed");
        assert_eq!(writer.len(), 0);
    }
    buf
}

/// Parses a memtable key and returns  (keylen, key offset, tag, vallen, val offset).
/// If the key only contains (keylen, key, tag), the vallen and val offset return values will be
/// meaningless.
pub fn parse_memtable_key(mkey: MemtableKey) -> (usize, usize, u64, usize, usize) {
    // A well-formed memtable key always carries an internal key of at least U64_SPACE (the tag),
    // so keylen >= 8. Truncated or corrupt input could violate this; guard against varint failure
    // and usize underflow instead of unwrapping/panicking. On corruption this returns a degenerate
    // all-zero parse, the least-surprising safe behavior for the infallible callers (the
    // resulting empty user key simply won't match a lookup), rather than aborting.
    let (keylen, i): (usize, usize) = match VarInt::decode_var(mkey) {
        Some(v) => v,
        None => return (0, 0, 0, 0, 0),
    };
    // keylen counts the user key plus the 8-byte tag.
    if keylen < U64_SPACE {
        return (0, 0, 0, 0, 0);
    }
    let userkeylen = keylen - U64_SPACE;
    let keyoff = i;
    let mut i = i + userkeylen;

    // The tag must be fully present to read a value; otherwise treat as a key-only memtable key.
    if mkey.len() >= i + U64_SPACE {
        let tag = FixedInt::decode_fixed(&mkey[i..i + U64_SPACE]);
        i += U64_SPACE;
        let (vallen, j): (usize, usize) = match VarInt::decode_var(&mkey[i..]) {
            Some(v) => v,
            None => return (userkeylen, keyoff, tag, 0, 0),
        };
        i += j;
        let valoff = i;
        (userkeylen, keyoff, tag, vallen, valoff)
    } else {
        (userkeylen, keyoff, 0, 0, 0)
    }
}

/// Decodes the varint32 keylen prefix of a memtable key, with an inline single-byte fast path.
/// Memtable keylens are (user key len + 8-byte tag); with real-world keys this is almost always
/// < 128, so the fast path handles the overwhelmingly common case with a single comparison and
/// no generic varint loop, falling back to the general decoder otherwise. Only *how* the length
/// is extracted changes here -- the decoded (value, bytes-consumed) pair is identical to what
/// `VarInt::decode_var` would produce, so callers' behavior is unaffected.
#[inline]
fn decode_keylen(src: &[u8]) -> Option<(usize, usize)> {
    match src.first() {
        Some(&b) if b < 0x80 => Some((b as usize, 1)),
        _ => VarInt::decode_var(src),
    }
}

/// cmp_memtable_key efficiently compares two memtable keys by only parsing what's actually needed.
pub fn cmp_memtable_key(ucmp: &dyn Cmp, a: MemtableKey<'_>, b: MemtableKey<'_>) -> Ordering {
    // This is invoked from the comparator (which must return an Ordering), so it cannot surface a
    // Corruption. We guard against truncated varints and usize underflow and fall back to a raw
    // byte comparison for malformed keys rather than panicking.
    let (alen, aoff): (usize, usize) = match decode_keylen(a) {
        Some(v) if v.0 >= U64_SPACE => v,
        _ => return a.cmp(b),
    };
    let (blen, boff): (usize, usize) = match decode_keylen(b) {
        Some(v) if v.0 >= U64_SPACE => v,
        _ => return a.cmp(b),
    };
    let auend = aoff + alen - U64_SPACE;
    let buend = boff + blen - U64_SPACE;
    if auend > a.len() || aoff + alen > a.len() || buend > b.len() || boff + blen > b.len() {
        return a.cmp(b);
    }
    let userkey_a = &a[aoff..auend];
    let userkey_b = &b[boff..buend];

    match ucmp.cmp(userkey_a, userkey_b) {
        Ordering::Less => Ordering::Less,
        Ordering::Greater => Ordering::Greater,
        Ordering::Equal => {
            let atag: u64 = FixedInt::decode_fixed(&a[auend..aoff + alen]);
            let btag: u64 = FixedInt::decode_fixed(&b[buend..boff + blen]);
            // Only the sequence number matters for tie-breaking; recover it directly so a corrupt
            // type byte doesn't affect ordering.
            let aseq = atag >> 8;
            let bseq = btag >> 8;

            // reverse!
            bseq.cmp(&aseq)
        }
    }
}

/// Parse a key in InternalKey format.
pub fn parse_internal_key(ikey: InternalKey) -> (ValueType, SequenceNumber, UserKey) {
    // An internal key shorter than the 8-byte tag is corrupt/truncated. This infallible
    // signature can't propagate an error, so it returns an empty user key tagged as a deletion:
    // the safe behavior is to treat unparseable data as a tombstone (hidden) rather than serving
    // it as a value.
    if ikey.len() < U64_SPACE {
        return (ValueType::TypeDeletion, 0, &ikey[0..0]);
    }
    let tag = FixedInt::decode_fixed(&ikey[ikey.len() - U64_SPACE..]);
    // An unknown type byte is corruption; recover the sequence number but report the entry as a
    // deletion so it is skipped instead of surfaced as a value.
    let (typ, seq) = parse_tag(tag).unwrap_or((ValueType::TypeDeletion, tag >> 8));
    (typ, seq, &ikey[0..ikey.len() - U64_SPACE])
}

/// cmp_internal_key efficiently compares keys in InternalKey format by only parsing the parts that
/// are actually needed for a comparison.
pub fn cmp_internal_key(ucmp: &dyn Cmp, a: InternalKey<'_>, b: InternalKey<'_>) -> Ordering {
    // Invoked from a comparator, so it can't surface Corruption. Guard against keys shorter than
    // the 8-byte tag (which would underflow) by falling back to a raw byte comparison.
    if a.len() < U64_SPACE || b.len() < U64_SPACE {
        return a.cmp(b);
    }
    match ucmp.cmp(&a[0..a.len() - U64_SPACE], &b[0..b.len() - U64_SPACE]) {
        Ordering::Less => Ordering::Less,
        Ordering::Greater => Ordering::Greater,
        Ordering::Equal => {
            // Only the sequence number is needed for tie-breaking; read it directly so a corrupt
            // type byte doesn't matter.
            let atag: u64 = FixedInt::decode_fixed(&a[a.len() - U64_SPACE..]);
            let btag: u64 = FixedInt::decode_fixed(&b[b.len() - U64_SPACE..]);
            let seqa = atag >> 8;
            let seqb = btag >> 8;
            // reverse comparison!
            seqb.cmp(&seqa)
        }
    }
}

/// Formats an internal key as `'<user key>' @ <seq> : <type>`, or `(bad)<key>` if it does not
/// parse (LevelDB's `InternalKey::DebugString`).
pub fn debug_internal_key(ikey: InternalKey<'_>) -> String {
    if ikey.len() >= U64_SPACE {
        let (ukey, tag) = ikey.split_at(ikey.len() - U64_SPACE);
        if let Some((typ, seq)) = parse_tag(u64::decode_fixed(tag)) {
            return format!("'{}' @ {} : {}", escape(ukey), seq, typ as u8);
        }
    }
    format!("(bad){}", escape(ikey))
}

/// Escapes non-printable bytes as `\xNN` (LevelDB's `EscapeString`).
fn escape(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len());
    for &b in bytes {
        if (b' '..=b'~').contains(&b) {
            s.push(b as char);
        } else {
            s.push_str(&format!("\\x{b:02x}"));
        }
    }
    s
}

/// truncate_to_userkey performs an in-place conversion from InternalKey to UserKey format.
pub fn truncate_to_userkey(ikey: &mut Vec<u8>) {
    let len = ikey.len();
    assert!(len >= 8);
    ikey.truncate(len - 8);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_debug_internal_key() {
        let k = LookupKey::new_full(b"a\x00~\x7f", 7, ValueType::TypeDeletion);
        assert_eq!(
            debug_internal_key(k.internal_key()),
            "'a\\x00~\\x7f' @ 7 : 0"
        );
        assert_eq!(debug_internal_key(b"ab\n"), "(bad)ab\\x0a");
        let mut unknown_type = LookupKey::new(b"a", 7).internal_key().to_vec();
        let tag_type = unknown_type.len() - 8;
        unknown_type[tag_type] = 2;
        assert_eq!(
            debug_internal_key(&unknown_type),
            "(bad)a\\x02\\x07\\x00\\x00\\x00\\x00\\x00\\x00"
        );
    }

    #[test]
    fn test_memtable_lookupkey() {
        use integer_encoding::VarInt;

        let lk1 = LookupKey::new("abcde".as_bytes(), 123);
        let lk2 = LookupKey::new("xyabxy".as_bytes(), 97);

        // Assert correct allocation strategy
        assert_eq!(lk1.key.len(), 14);
        assert_eq!(lk1.key.capacity(), 14);

        assert_eq!(lk1.user_key(), "abcde".as_bytes());
        assert_eq!(u32::decode_var(lk1.memtable_key()).unwrap(), (13, 1));
        assert_eq!(
            lk2.internal_key(),
            vec![120, 121, 97, 98, 120, 121, 1, 97, 0, 0, 0, 0, 0, 0].as_slice()
        );
    }

    #[test]
    fn test_build_memtable_key() {
        assert_eq!(
            build_memtable_key(
                "abc".as_bytes(),
                "123".as_bytes(),
                ValueType::TypeValue,
                231
            ),
            vec![11, 97, 98, 99, 1, 231, 0, 0, 0, 0, 0, 0, 3, 49, 50, 51]
        );
        assert_eq!(
            build_memtable_key("".as_bytes(), "123".as_bytes(), ValueType::TypeValue, 231),
            vec![8, 1, 231, 0, 0, 0, 0, 0, 0, 3, 49, 50, 51]
        );
        assert_eq!(
            build_memtable_key(
                "abc".as_bytes(),
                "123".as_bytes(),
                ValueType::TypeDeletion,
                231
            ),
            vec![11, 97, 98, 99, 0, 231, 0, 0, 0, 0, 0, 0, 3, 49, 50, 51]
        );
        assert_eq!(
            build_memtable_key(
                "abc".as_bytes(),
                "".as_bytes(),
                ValueType::TypeDeletion,
                231
            ),
            vec![11, 97, 98, 99, 0, 231, 0, 0, 0, 0, 0, 0, 0]
        );
    }

    // Bug A: parse_memtable_key must not panic/underflow on truncated or corrupt input.
    #[test]
    fn test_parse_memtable_key_truncated() {
        // Empty buffer: varint decode fails -> degenerate, no panic.
        assert_eq!(parse_memtable_key(&[]), (0, 0, 0, 0, 0));
        // A claimed keylen < 8 would underflow `keylen - 8`; guarded against above.
        assert_eq!(parse_memtable_key(&[3, 1, 2, 3]), (0, 0, 0, 0, 0));
        // keylen says 8 (user key empty + tag) but the tag bytes are missing: key-only result,
        // no panic.
        let (ulen, _, tag, vlen, _) = parse_memtable_key(&[8, 1, 2, 3]);
        assert_eq!((ulen, tag, vlen), (0, 0, 0));
    }

    #[test]
    fn test_parse_memtable_key_truncated_varint() {
        // A varint with the continuation bit set on every byte never terminates -> decode_var
        // returns None, and is handled without unwrapping/panicking.
        assert_eq!(
            parse_memtable_key(&[0xff, 0xff, 0xff, 0xff, 0xff]),
            (0, 0, 0, 0, 0)
        );
    }

    #[test]
    fn test_parse_memtable_key_valid_roundtrip() {
        let mk = build_memtable_key(
            "abc".as_bytes(),
            "123".as_bytes(),
            ValueType::TypeValue,
            231,
        );
        let (ulen, uoff, tag, vlen, voff) = parse_memtable_key(&mk);
        assert_eq!(&mk[uoff..uoff + ulen], "abc".as_bytes());
        assert_eq!(&mk[voff..voff + vlen], "123".as_bytes());
        assert_eq!(parse_tag(tag), Some((ValueType::TypeValue, 231)));
    }

    // Bug B: parse_tag must reject unknown type bytes as corruption, not coerce to TypeValue.
    #[test]
    fn test_parse_tag_unknown_type_is_corruption() {
        assert_eq!(parse_tag((5 << 8) | 0), Some((ValueType::TypeDeletion, 5)));
        assert_eq!(parse_tag((5 << 8) | 1), Some((ValueType::TypeValue, 5)));
        // Any other type byte -> None (corruption), not a silent TypeValue.
        assert_eq!(parse_tag((5 << 8) | 2), None);
        assert_eq!(parse_tag((5 << 8) | 0xff), None);
    }

    #[test]
    fn test_parse_internal_key_corrupt_tag_hidden_as_deletion() {
        // user key "ab" + tag with bogus type byte 0x42.
        let mut ikey = b"ab".to_vec();
        ikey.extend_from_slice(&((7u64 << 8) | 0x42).encode_fixed_vec());
        let (typ, seq, ukey) = parse_internal_key(&ikey);
        assert_eq!(typ, ValueType::TypeDeletion);
        assert_eq!(seq, 7);
        assert_eq!(ukey, b"ab");
    }

    #[test]
    fn test_parse_internal_key_truncated() {
        // shorter than the 8-byte tag -> safe deletion, no panic.
        let (typ, seq, ukey) = parse_internal_key(&[1, 2, 3]);
        assert_eq!(typ, ValueType::TypeDeletion);
        assert_eq!(seq, 0);
        assert!(ukey.is_empty());
    }

    // Bug C: the maximum sequence number (2^56 - 1) packs without clobbering the type byte.
    #[test]
    fn test_max_sequence_number_packs_cleanly() {
        let mk = build_memtable_key(
            "k".as_bytes(),
            "v".as_bytes(),
            ValueType::TypeValue,
            MAX_SEQUENCE_NUMBER,
        );
        let (_, _, tag, _, _) = parse_memtable_key(&mk);
        // The type byte must be preserved and the sequence intact.
        assert_eq!(
            parse_tag(tag),
            Some((ValueType::TypeValue, MAX_SEQUENCE_NUMBER))
        );
    }

    #[test]
    #[should_panic]
    #[cfg(debug_assertions)]
    fn test_sequence_number_over_max_rejected() {
        // One past the maximum would overflow into the type byte; debug_assert catches it.
        build_memtable_key(
            "k".as_bytes(),
            "v".as_bytes(),
            ValueType::TypeValue,
            MAX_SEQUENCE_NUMBER + 1,
        );
    }
}

#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes fed to parse_memtable_key must never panic or
        /// underflow. The result is a tuple; any values are acceptable.
        #[test]
        fn parse_memtable_key_arbitrary_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            let _ = parse_memtable_key(&data);
        }

        /// Arbitrary u64 fed to parse_tag must never panic.
        #[test]
        fn parse_tag_arbitrary_no_panic(tag in any::<u64>()) {
            let _ = parse_tag(tag);
        }

        /// Arbitrary bytes fed to parse_internal_key must never panic or
        /// underflow.
        #[test]
        fn parse_internal_key_arbitrary_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            let _ = parse_internal_key(&data);
        }

        /// Arbitrary bytes fed to cmp_memtable_key must never panic.
        #[test]
        fn cmp_memtable_key_arbitrary_no_panic(
            a in proptest::collection::vec(any::<u8>(), 0..128),
            b in proptest::collection::vec(any::<u8>(), 0..128),
        ) {
            use crate::util::cmp::DefaultCmp;
            let cmp = DefaultCmp;
            let _ = cmp_memtable_key(&cmp, &a, &b);
        }

        /// Arbitrary bytes fed to cmp_internal_key must never panic.
        #[test]
        fn cmp_internal_key_arbitrary_no_panic(
            a in proptest::collection::vec(any::<u8>(), 0..128),
            b in proptest::collection::vec(any::<u8>(), 0..128),
        ) {
            use crate::util::cmp::DefaultCmp;
            let cmp = DefaultCmp;
            let _ = cmp_internal_key(&cmp, &a, &b);
        }

        /// Roundtrip: build_memtable_key then parse_memtable_key must recover
        /// the original user key, value, and tag.
        #[test]
        fn memtable_key_roundtrip(
            key in proptest::collection::vec(any::<u8>(), 0..64),
            value in proptest::collection::vec(any::<u8>(), 0..64),
            seq in 0u64..MAX_SEQUENCE_NUMBER,
            is_value in any::<bool>(),
        ) {
            let vt = if is_value { ValueType::TypeValue } else { ValueType::TypeDeletion };
            let mk = build_memtable_key(&key, &value, vt, seq);
            let (ulen, uoff, tag, vlen, voff) = parse_memtable_key(&mk);
            assert_eq!(&mk[uoff..uoff + ulen], key.as_slice());
            assert_eq!(&mk[voff..voff + vlen], value.as_slice());
            let (parsed_vt, parsed_seq) = parse_tag(tag).expect("tag must round-trip");
            assert_eq!(parsed_vt, vt);
            assert_eq!(parsed_seq, seq);
        }
    }
}
