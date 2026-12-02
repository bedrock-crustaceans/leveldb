use crate::util::cmp::Cmp;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::types::SequenceNumber;

use std::cmp::Ordering;
use std::fmt;
use std::io::Write;

use integer_encoding::{FixedIntWriter, VarInt, VarIntWriter};

// LevelDB handles two key formats, which are kept apart by type:
//
// - `UserKey`: the key as the application supplied it.
// - `InternalKey`: [user key, tag], the key format of tables and of the merged iterators.
//
// The borrowed forms are `Copy` wrappers around a byte slice, so they cost nothing at runtime; the owned
// `*Buf` forms lend them through `as_key`.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValueType {
    TypeDeletion = 0,
    TypeValue = 1,
}

impl TryFrom<u8> for ValueType {
    /// The unknown type byte.
    type Error = u8;

    fn try_from(b: u8) -> std::result::Result<ValueType, u8> {
        match b {
            0 => Ok(ValueType::TypeDeletion),
            1 => Ok(ValueType::TypeValue),
            _ => Err(b),
        }
    }
}

/// The 8 bytes that end an internal key: the sequence number in the upper 56 bits and the value
/// type in the lowest byte.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Tag(u64);

impl Tag {
    pub const fn pack(seq: SequenceNumber, t: ValueType) -> Tag {
        Tag((seq.get() << 8) | t as u64)
    }

    /// Takes a tag as read from an encoded key; its type byte may be unknown.
    #[cfg(test)]
    pub const fn from_u64(tag: u64) -> Tag {
        Tag(tag)
    }

    pub const fn to_u64(self) -> u64 {
        self.0
    }

    pub const fn seq(self) -> SequenceNumber {
        match SequenceNumber::new(self.0 >> 8) {
            Some(seq) => seq,
            None => unreachable!(),
        }
    }

    /// The value type, or `None` if the type byte is unknown (a corrupt entry).
    pub fn value_type(self) -> Option<ValueType> {
        // The type is the lowest byte.
        ValueType::try_from(self.0.to_le_bytes()[0]).ok()
    }
}

/// Length of the tag that ends an internal key.
const U64_SPACE: usize = 8;

macro_rules! byte_key {
    ($(#[$meta:meta])* $name:ident, $buf:ident) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash)]
        pub struct $name<'a>(&'a [u8]);

        impl<'a> $name<'a> {
            /// Views `bytes` as this kind of key without checking its format.
            pub fn from_bytes(bytes: &'a [u8]) -> $name<'a> {
                $name(bytes)
            }

            pub fn as_bytes(self) -> &'a [u8] {
                self.0
            }

            /// Copies the key into an owned buffer.
            pub fn to_owned(self) -> $buf {
                $buf(self.0.to_vec())
            }
        }
    };
}

byte_key!(
    /// A key as supplied by the application, without any internal decoration.
    UserKey,
    UserKeyBuf
);

byte_key!(
    /// A key in table format: the user key followed by an 8-byte tag holding the sequence number
    /// and the value type. Byte order is not key order: compare with `InternalKeyCmp`.
    InternalKey,
    InternalKeyBuf
);

// Any byte string is a valid user key.
impl<'a> From<&'a [u8]> for UserKey<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        UserKey(bytes)
    }
}

impl<'a, const N: usize> From<&'a [u8; N]> for UserKey<'a> {
    fn from(bytes: &'a [u8; N]) -> Self {
        UserKey(bytes)
    }
}

impl<'a> From<&'a Vec<u8>> for UserKey<'a> {
    fn from(bytes: &'a Vec<u8>) -> Self {
        UserKey(bytes)
    }
}

impl<'a> From<&'a str> for UserKey<'a> {
    fn from(s: &'a str) -> Self {
        UserKey(s.as_bytes())
    }
}

impl<'a> From<&'a UserKeyBuf> for UserKey<'a> {
    fn from(buf: &'a UserKeyBuf) -> Self {
        buf.as_key()
    }
}

impl fmt::Debug for UserKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "'{}'", escape(self.0))
    }
}

impl fmt::Debug for InternalKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&debug_internal_key(*self))
    }
}

/// The parts of a well-formed internal key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParsedInternalKey<'a> {
    pub user_key: UserKey<'a>,
    pub seq: SequenceNumber,
    pub value_type: ValueType,
}

impl<'a> InternalKey<'a> {
    pub fn len(self) -> usize {
        self.0.len()
    }

    /// Parses the key, or fails with `Corruption` if it is too short to hold a tag or its type
    /// byte is unknown.
    pub fn parse(self) -> Result<ParsedInternalKey<'a>> {
        match self.split() {
            Some((user_key, tag)) => match tag.value_type() {
                Some(value_type) => Ok(ParsedInternalKey {
                    user_key,
                    seq: tag.seq(),
                    value_type,
                }),
                None => err(ErrorKind::Corruption, "unknown value type in internal key"),
            },
            None => err(ErrorKind::Corruption, "internal key too short"),
        }
    }

    /// Splits the key into user key and tag, or `None` if it is too short to hold a tag.
    fn split(self) -> Option<(UserKey<'a>, Tag)> {
        let ukey_len = self.0.len().checked_sub(U64_SPACE)?;
        let (ukey, tag) = self.0.split_at(ukey_len);
        let tag: [u8; U64_SPACE] = tag.try_into().ok()?;
        Some((UserKey::from_bytes(ukey), Tag(u64::from_le_bytes(tag))))
    }

    /// The user key; empty for a key too short to hold a tag.
    pub fn user_key(self) -> UserKey<'a> {
        self.split()
            .map_or(UserKey::from_bytes(&[]), |(ukey, _)| ukey)
    }

    /// The tag, or `None` for a key too short to hold one.
    pub fn tag(self) -> Option<Tag> {
        self.split().map(|(_, tag)| tag)
    }

    /// The sequence number, or `None` for a key too short to hold a tag.
    pub fn seq(self) -> Option<SequenceNumber> {
        self.tag().map(Tag::seq)
    }

    /// The value type, or `None` for a key too short to hold a tag or with an unknown type byte.
    pub fn value_type(self) -> Option<ValueType> {
        self.tag().and_then(Tag::value_type)
    }
}

/// Appends the internal key of `ukey` at `seq` with type `t` to `dst`.
pub(crate) fn append_internal_key(
    dst: &mut Vec<u8>,
    ukey: &[u8],
    seq: SequenceNumber,
    t: ValueType,
) {
    dst.extend_from_slice(ukey);
    dst.extend_from_slice(&Tag::pack(seq, t).to_u64().to_le_bytes());
}

/// An owned `InternalKey`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct InternalKeyBuf(Vec<u8>);

impl InternalKeyBuf {
    /// The internal key of `ukey` at `seq` with type `t`.
    pub fn new<'a>(ukey: impl Into<UserKey<'a>>, seq: SequenceNumber, t: ValueType) -> Self {
        let ukey = ukey.into().as_bytes();
        let mut bytes = Vec::with_capacity(ukey.len() + U64_SPACE);
        append_internal_key(&mut bytes, ukey, seq, t);
        InternalKeyBuf(bytes)
    }

    /// Takes `bytes` as an internal key without checking its format.
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        InternalKeyBuf(bytes)
    }

    /// Borrows the buffer as a key.
    pub fn as_key(&self) -> InternalKey<'_> {
        InternalKey(&self.0)
    }

    /// Replaces the contents with `key`, reusing the allocation.
    pub fn assign(&mut self, key: InternalKey<'_>) {
        self.0.clear();
        self.0.extend_from_slice(key.as_bytes());
    }

    /// Strips the tag; a key too short to hold one becomes the empty user key.
    #[cfg(test)]
    pub fn into_user_key(mut self) -> UserKeyBuf {
        let ukey_len = self.as_key().user_key().as_bytes().len();
        self.0.truncate(ukey_len);
        UserKeyBuf(self.0)
    }
}

impl fmt::Debug for InternalKeyBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_key().fmt(f)
    }
}

/// An owned `UserKey`.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct UserKeyBuf(Vec<u8>);

impl UserKeyBuf {
    /// Borrows the buffer as a key.
    pub fn as_key(&self) -> UserKey<'_> {
        UserKey(&self.0)
    }

    /// Replaces the contents with `ukey`, reusing the allocation.
    pub fn assign(&mut self, ukey: UserKey<'_>) {
        self.0.clear();
        self.0.extend_from_slice(ukey.as_bytes());
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }

    #[cfg(test)]
    pub fn into_vec(self) -> Vec<u8> {
        self.0
    }
}

impl From<Vec<u8>> for UserKeyBuf {
    fn from(bytes: Vec<u8>) -> Self {
        UserKeyBuf(bytes)
    }
}

impl fmt::Debug for UserKeyBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_key().fmt(f)
    }
}

/// A `LookupKey` is the first part of a memtable key, consisting of `[keylen: varint32, key: *u8,
/// tag: u64]`.
/// `keylen` is the length of key plus 8 (for the tag; this for LevelDB compatibility)
#[derive(Clone, Debug)]
pub struct LookupKey {
    key: Vec<u8>,
    key_offset: usize,
}

impl LookupKey {
    pub fn new<'a>(k: impl Into<UserKey<'a>>, s: SequenceNumber) -> LookupKey {
        LookupKey::new_full(k, s, ValueType::TypeValue)
    }

    pub fn new_full<'a>(k: impl Into<UserKey<'a>>, s: SequenceNumber, t: ValueType) -> LookupKey {
        let k = k.into().as_bytes();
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
                .write_fixedint(Tag::pack(s, t).to_u64())
                .expect("write to slice failed");
        }

        LookupKey {
            key,
            key_offset: internal_keylen.required_space(),
        }
    }

    /// Returns only the user key portion.
    pub fn user_key(&self) -> UserKey<'_> {
        UserKey::from_bytes(&self.key[self.key_offset..self.key.len() - 8])
    }

    /// Returns key and tag.
    pub fn internal_key(&self) -> InternalKey<'_> {
        InternalKey::from_bytes(&self.key[self.key_offset..])
    }
}

/// `cmp_internal_key` efficiently compares keys in `InternalKey` format by only parsing the parts
/// that are actually needed for a comparison.
pub fn cmp_internal_key<C: Cmp + ?Sized>(
    ucmp: &C,
    a: InternalKey<'_>,
    b: InternalKey<'_>,
) -> Ordering {
    // Invoked from a comparator, so it can't surface Corruption. Guard against keys shorter than
    // the 8-byte tag (which would underflow) by falling back to a raw byte comparison.
    let (Some((ukey_a, atag)), Some((ukey_b, btag))) = (a.split(), b.split()) else {
        return a.as_bytes().cmp(b.as_bytes());
    };
    match ucmp.cmp(ukey_a.as_bytes(), ukey_b.as_bytes()) {
        Ordering::Less => Ordering::Less,
        Ordering::Greater => Ordering::Greater,
        Ordering::Equal => {
            // Only the sequence number is needed for tie-breaking; read it directly so a corrupt
            // type byte doesn't matter.
            (btag.to_u64() >> 8).cmp(&(atag.to_u64() >> 8))
        }
    }
}

/// Formats an internal key as `'<user key>' @ <seq> : <type>`, or `(bad)<key>` if it does not
/// parse (LevelDB's `InternalKey::DebugString`).
pub fn debug_internal_key(ikey: InternalKey<'_>) -> String {
    if let Some((ukey, tag)) = ikey.split()
        && let Some(typ) = tag.value_type()
    {
        return format!(
            "'{}' @ {} : {}",
            escape(ukey.as_bytes()),
            tag.seq(),
            typ as u8
        );
    }
    format!("(bad){}", escape(ikey.as_bytes()))
}

/// Escapes non-printable bytes as `\xNN` (LevelDB's `EscapeString`).
fn escape(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut s = String::with_capacity(bytes.len());
    for &b in bytes {
        if (b' '..=b'~').contains(&b) {
            s.push(char::from(b));
        } else {
            write!(s, "\\x{b:02x}").expect("writing to a String cannot fail");
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::types::SequenceNumber;
    use integer_encoding::FixedInt;

    #[test]
    fn test_debug_internal_key() {
        let k = LookupKey::new_full(
            b"a\x00~\x7f",
            SequenceNumber::of(7),
            ValueType::TypeDeletion,
        );
        assert_eq!(
            debug_internal_key(k.internal_key()),
            "'a\\x00~\\x7f' @ 7 : 0"
        );
        assert_eq!(
            debug_internal_key(InternalKey::from_bytes(b"ab\n")),
            "(bad)ab\\x0a"
        );
        let mut unknown_type = LookupKey::new(b"a", SequenceNumber::of(7))
            .internal_key()
            .as_bytes()
            .to_vec();
        let tag_type = unknown_type.len() - 8;
        unknown_type[tag_type] = 2;
        assert_eq!(
            debug_internal_key(InternalKey::from_bytes(&unknown_type)),
            "(bad)a\\x02\\x07\\x00\\x00\\x00\\x00\\x00\\x00"
        );
    }

    #[test]
    fn test_memtable_lookupkey() {
        let lk1 = LookupKey::new("abcde".as_bytes(), SequenceNumber::of(123));
        let lk2 = LookupKey::new("xyabxy".as_bytes(), SequenceNumber::of(97));

        // Assert correct allocation strategy
        assert_eq!(lk1.key.len(), 14);
        assert_eq!(lk1.key.capacity(), 14);

        assert_eq!(lk1.user_key().as_bytes(), "abcde".as_bytes());
        assert_eq!(
            lk2.internal_key().as_bytes(),
            vec![120, 121, 97, 98, 120, 121, 1, 97, 0, 0, 0, 0, 0, 0].as_slice()
        );
    }

    // Bug B: a tag's unknown type byte is corruption, not coerced to TypeValue.
    #[test]
    fn test_tag_unknown_type_is_corruption() {
        let tag = |raw: u64| Tag::from_u64(raw).value_type();
        assert_eq!(tag(5 << 8), Some(ValueType::TypeDeletion));
        assert_eq!(tag((5 << 8) | 1), Some(ValueType::TypeValue));
        // Any other type byte -> None (corruption), not a silent TypeValue.
        assert_eq!(tag((5 << 8) | 2), None);
        assert_eq!(tag((5 << 8) | 0xff), None);
        assert_eq!(Tag::from_u64((5 << 8) | 0xff).seq(), SequenceNumber::of(5));
    }

    #[test]
    fn test_tag_pack() {
        let tag = Tag::pack(SequenceNumber::of(5), ValueType::TypeValue);
        assert_eq!(tag.to_u64(), (5 << 8) | 1);
        assert_eq!(tag.seq(), SequenceNumber::of(5));
        assert_eq!(tag.value_type(), Some(ValueType::TypeValue));
    }

    #[test]
    fn test_parse_internal_key() {
        let ikey = LookupKey::new_full(b"ab", SequenceNumber::of(7), ValueType::TypeDeletion);
        let parsed = ikey.internal_key().parse().unwrap();
        assert_eq!(parsed.user_key.as_bytes(), b"ab");
        assert_eq!(parsed.seq, SequenceNumber::of(7));
        assert_eq!(parsed.value_type, ValueType::TypeDeletion);
    }

    #[test]
    fn test_parse_internal_key_corrupt_tag_is_corruption() {
        // user key "ab" + tag with bogus type byte 0x42.
        let mut ikey = b"ab".to_vec();
        ikey.extend_from_slice(&((7u64 << 8) | 0x42).encode_fixed_vec());
        let ikey = InternalKey::from_bytes(&ikey);
        assert_eq!(ikey.parse().unwrap_err().kind(), ErrorKind::Corruption);
        assert_eq!(ikey.value_type(), None);
        assert_eq!(ikey.seq(), Some(SequenceNumber::of(7)));
        assert_eq!(ikey.user_key().as_bytes(), b"ab");
    }

    #[test]
    fn test_parse_internal_key_truncated() {
        // Shorter than the 8-byte tag: corruption, not a seek-to-first tombstone.
        let ikey = InternalKey::from_bytes(&[1, 2, 3]);
        assert_eq!(ikey.parse().unwrap_err().kind(), ErrorKind::Corruption);
        assert_eq!(ikey.tag(), None);
        assert_eq!(ikey.user_key().as_bytes().len(), 0);
    }

    // Bug C: the maximum sequence number (2^56 - 1) packs without clobbering the type byte.
    #[test]
    fn test_max_sequence_number_packs_cleanly() {
        let ikey = InternalKeyBuf::new("k".as_bytes(), SequenceNumber::MAX, ValueType::TypeValue);
        let tag = ikey.as_key().tag().unwrap();
        // The type byte must be preserved and the sequence intact.
        assert_eq!(tag.value_type(), Some(ValueType::TypeValue));
        assert_eq!(tag.seq(), SequenceNumber::MAX);
    }

    #[test]
    fn test_sequence_number_over_max_rejected() {
        // One past the maximum would overflow into the type byte, so it is not a sequence number.
        let max = SequenceNumber::MAX.get();
        assert_eq!(SequenceNumber::new(max), Some(SequenceNumber::MAX));
        assert_eq!(SequenceNumber::new(max + 1), None);
        assert_eq!(SequenceNumber::MAX.checked_add(1), None);
        assert_eq!(
            SequenceNumber::of(max - 1).checked_add(1),
            Some(SequenceNumber::MAX)
        );
    }
}

#[cfg(test)]
mod proptests {
    use super::*;
    use crate::util::types::SequenceNumber;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary u64 read as a tag must never panic.
        #[test]
        fn tag_arbitrary_no_panic(tag in any::<u64>()) {
            let tag = Tag::from_u64(tag);
            let _ = (tag.seq(), tag.value_type());
        }

        /// Arbitrary bytes parsed as an internal key must never panic or
        /// underflow.
        #[test]
        fn parse_internal_key_arbitrary_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            let _ = InternalKey::from_bytes(&data).parse();
        }

        /// Arbitrary bytes fed to cmp_internal_key must never panic.
        #[test]
        fn cmp_internal_key_arbitrary_no_panic(
            a in proptest::collection::vec(any::<u8>(), 0..128),
            b in proptest::collection::vec(any::<u8>(), 0..128),
        ) {
            use crate::util::cmp::DefaultCmp;
            let cmp = DefaultCmp;
            let _ = cmp_internal_key(&cmp, InternalKey::from_bytes(&a), InternalKey::from_bytes(&b));
        }

        /// Building an internal key then parsing it must recover the original parts.
        #[test]
        fn internal_key_roundtrip(
            key in proptest::collection::vec(any::<u8>(), 0..64),
            seq in 0u64..SequenceNumber::MAX.get(),
            is_value in any::<bool>(),
        ) {
            let vt = if is_value { ValueType::TypeValue } else { ValueType::TypeDeletion };
            let ikey = InternalKeyBuf::new(&key, SequenceNumber::of(seq), vt);
            let parsed = ikey.as_key().parse().unwrap();
            assert_eq!(parsed.user_key.as_bytes(), key.as_slice());
            assert_eq!(parsed.value_type, vt);
            assert_eq!(parsed.seq, SequenceNumber::of(seq));
        }
    }
}
