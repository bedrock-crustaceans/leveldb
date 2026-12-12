#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::util::cmp::Comparator;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::types::SequenceNumber;

use std::cmp::Ordering;
use std::fmt;

/// What an entry does to its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValueType {
    Deletion = 0,
    Value = 1,
}

impl TryFrom<u8> for ValueType {
    type Error = u8;

    fn try_from(byte: u8) -> std::result::Result<ValueType, u8> {
        [ValueType::Deletion, ValueType::Value]
            .into_iter()
            .find(|t| *t as u8 == byte)
            .ok_or(byte)
    }
}

const TAG_LEN: usize = size_of::<u64>();

/// The 8 bytes that end an internal key: the sequence number in the upper 56 bits and the value
/// type in the lowest byte.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Tag(u64);

impl Tag {
    pub const fn new(seq: SequenceNumber, t: ValueType) -> Tag {
        Tag((seq.get() << 8) | t as u64)
    }

    /// Takes a tag as read from an encoded key; its type byte may be unknown.
    #[cfg(test)]
    pub const fn from_raw(tag: u64) -> Tag {
        Tag(tag)
    }

    pub const fn raw(self) -> u64 {
        self.0
    }

    pub const fn seq(self) -> SequenceNumber {
        match SequenceNumber::new(self.0 >> 8) {
            Some(seq) => seq,
            None => SequenceNumber::MAX,
        }
    }

    /// The value type, or `None` if the type byte is unknown (a corrupt entry).
    pub fn value_type(self) -> Option<ValueType> {
        ValueType::try_from(self.0.to_le_bytes()[0]).ok()
    }

    fn to_bytes(self) -> [u8; TAG_LEN] {
        self.0.to_le_bytes()
    }
}

macro_rules! borrowed_key {
    ($(#[$meta:meta])* $name:ident => $owned:ident) => {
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
            pub fn to_owned(self) -> $owned {
                $owned(Vec::from(self.0))
            }
        }
    };
}

borrowed_key!(
    /// A key as the user wrote it.
    UserKey => UserKeyBuf
);
borrowed_key!(
    /// A user key followed by its 8-byte tag.
    InternalKey => InternalKeyBuf
);

impl<'a> From<&'a [u8]> for UserKey<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        UserKey(bytes)
    }
}

impl<'a, const N: usize> From<&'a [u8; N]> for UserKey<'a> {
    fn from(bytes: &'a [u8; N]) -> Self {
        UserKey(bytes.as_slice())
    }
}

impl<'a> From<&'a Vec<u8>> for UserKey<'a> {
    fn from(bytes: &'a Vec<u8>) -> Self {
        UserKey(bytes.as_slice())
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
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "'{}'", escape(self.0))
    }
}

impl fmt::Debug for InternalKey<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&debug_internal_key(*self))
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
        let Some((user_key, tag)) = self.split() else {
            return err(ErrorKind::Corruption, "internal key too short");
        };
        let Some(value_type) = tag.value_type() else {
            return err(ErrorKind::Corruption, "unknown value type in internal key");
        };
        Ok(ParsedInternalKey {
            user_key,
            seq: tag.seq(),
            value_type,
        })
    }

    fn split(self) -> Option<(UserKey<'a>, Tag)> {
        let (user, tag) = self.0.split_last_chunk::<TAG_LEN>()?;
        Some((UserKey(user), Tag(u64::from_le_bytes(*tag))))
    }

    /// The user key; empty for a key too short to hold a tag.
    pub fn user_key(self) -> UserKey<'a> {
        self.split().map_or(UserKey(&[]), |(user, _)| user)
    }

    /// The tag, or `None` for a key too short to hold one.
    pub fn tag(self) -> Option<Tag> {
        Some(self.split()?.1)
    }

    /// The sequence number, or `None` for a key too short to hold a tag.
    pub fn seq(self) -> Option<SequenceNumber> {
        Some(self.tag()?.seq())
    }

    /// The value type, or `None` for a key too short to hold a tag or with an unknown type byte.
    pub fn value_type(self) -> Option<ValueType> {
        self.tag()?.value_type()
    }
}

pub(crate) fn append_internal_key(
    dst: &mut Vec<u8>,
    ukey: &[u8],
    seq: SequenceNumber,
    t: ValueType,
) {
    dst.reserve(ukey.len().saturating_add(TAG_LEN));
    dst.extend_from_slice(ukey);
    dst.extend_from_slice(&Tag::new(seq, t).to_bytes());
}

/// An owned `InternalKey`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct InternalKeyBuf(Vec<u8>);

impl InternalKeyBuf {
    /// The internal key of `ukey` at `seq` with type `t`.
    pub fn new<'a>(ukey: impl Into<UserKey<'a>>, seq: SequenceNumber, t: ValueType) -> Self {
        let mut bytes = Vec::new();
        append_internal_key(&mut bytes, ukey.into().as_bytes(), seq, t);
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
        self.0.extend_from_slice(key.0);
    }

    /// Strips the tag; a key too short to hold one becomes the empty user key.
    #[cfg(test)]
    pub fn into_user_key(mut self) -> UserKeyBuf {
        let user_len = self.as_key().user_key().as_bytes().len();
        self.0.truncate(user_len);
        UserKeyBuf(self.0)
    }
}

impl fmt::Debug for InternalKeyBuf {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.as_key(), out)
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
        self.0.extend_from_slice(ukey.0);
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
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.as_key(), out)
    }
}

/// The internal key a read starts from: a user key tagged with a snapshot's sequence number.
#[derive(Clone, Debug)]
pub struct LookupKey(Vec<u8>);

impl LookupKey {
    pub fn new<'a>(k: impl Into<UserKey<'a>>, s: SequenceNumber) -> LookupKey {
        LookupKey::with_type(k, s, ValueType::Value)
    }

    pub fn with_type<'a>(k: impl Into<UserKey<'a>>, s: SequenceNumber, t: ValueType) -> LookupKey {
        let mut bytes = Vec::new();
        append_internal_key(&mut bytes, k.into().as_bytes(), s, t);
        LookupKey(bytes)
    }

    /// The user key.
    pub fn user_key(&self) -> UserKey<'_> {
        self.internal_key().user_key()
    }

    /// The user key and tag.
    pub fn internal_key(&self) -> InternalKey<'_> {
        InternalKey(&self.0)
    }
}

/// Compares two internal keys, parsing only the parts a comparison needs.
pub fn compare_internal_keys<C: Comparator + ?Sized>(
    ucmp: &C,
    a: InternalKey<'_>,
    b: InternalKey<'_>,
) -> Ordering {
    match (a.split(), b.split()) {
        (Some((user_a, tag_a)), Some((user_b, tag_b))) => ucmp
            .compare(user_a.0, user_b.0)
            .then_with(|| tag_b.raw().cmp(&tag_a.raw())),
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => Ordering::Less,
        (None, None) => a.0.cmp(b.0),
    }
}

/// Turns a user key into the internal key that sorts before every entry of that user key, by
/// appending the largest possible tag.
pub(crate) fn with_max_tag(mut user: Vec<u8>) -> Vec<u8> {
    user.extend_from_slice(&Tag::new(SequenceNumber::MAX, ValueType::Value).to_bytes());
    user
}

/// Formats an internal key as `'<user key>' @ <seq> : <type>`, or `(bad)<key>` if it does not
/// parse.
pub fn debug_internal_key(ikey: InternalKey<'_>) -> String {
    match ikey.parse() {
        Ok(p) => format!(
            "'{}' @ {} : {}",
            escape(p.user_key.0),
            p.seq,
            p.value_type as u8
        ),
        Err(_) => format!("(bad){}", escape(ikey.0)),
    }
}

fn escape(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    bytes.iter().fold(String::new(), |mut acc, &b| {
        if b.is_ascii_graphic() || b == b' ' {
            acc.push(char::from(b));
        } else {
            let _ = write!(acc, "\\x{b:02x}");
        }
        acc
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seq(n: u64) -> SequenceNumber {
        SequenceNumber::of(n)
    }

    #[test]
    fn internal_key_fixed_bytes() {
        let key = InternalKeyBuf::new(b"xyabxy", seq(97), ValueType::Value);
        assert_eq!(key.as_key().as_bytes(), b"xyabxy\x01a\0\0\0\0\0\0");
        let del = InternalKeyBuf::new(b"k", seq(0x0102), ValueType::Deletion);
        assert_eq!(del.as_key().as_bytes(), b"k\x00\x02\x01\0\0\0\0\0");
    }

    #[test]
    fn lookup_key_is_a_tagged_user_key() {
        let lk = LookupKey::new("abcde", seq(123));
        assert_eq!(lk.user_key().as_bytes(), b"abcde");
        assert_eq!(lk.internal_key().len(), 13);
        assert_eq!(lk.internal_key().value_type(), Some(ValueType::Value));
        assert_eq!(lk.internal_key().seq(), Some(seq(123)));
    }

    #[test]
    fn max_tag_appended() {
        let key = with_max_tag(b"ab".to_vec());
        let parsed = InternalKey::from_bytes(&key).parse().unwrap();
        assert_eq!(parsed.seq, SequenceNumber::MAX);
        assert_eq!(parsed.value_type, ValueType::Value);
        assert_eq!(parsed.user_key.as_bytes(), b"ab");
        assert_eq!(&key[2..], &[1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
    }

    #[test]
    fn debug_format() {
        let key = LookupKey::with_type(b"a\0~\x7f", seq(7), ValueType::Deletion);
        assert_eq!(
            debug_internal_key(key.internal_key()),
            "'a\\x00~\\x7f' @ 7 : 0"
        );
        assert_eq!(
            debug_internal_key(InternalKey::from_bytes(b"ab\n")),
            "(bad)ab\\x0a"
        );
        let mut raw = LookupKey::new(b"a", seq(7))
            .internal_key()
            .as_bytes()
            .to_vec();
        raw[1] = 2;
        assert_eq!(
            debug_internal_key(InternalKey::from_bytes(&raw)),
            "(bad)a\\x02\\x07\\x00\\x00\\x00\\x00\\x00\\x00"
        );
    }

    #[test]
    fn tag_layout() {
        let tag = Tag::new(seq(5), ValueType::Value);
        assert_eq!(tag.raw(), 0x501);
        assert_eq!(tag.seq(), seq(5));
        assert_eq!(tag.value_type(), Some(ValueType::Value));
        for (raw, expected) in [
            (0x500, Some(ValueType::Deletion)),
            (0x502, None),
            (0x5ff, None),
        ] {
            assert_eq!(Tag::from_raw(raw).value_type(), expected);
            assert_eq!(Tag::from_raw(raw).seq(), seq(5));
        }
    }

    #[test]
    fn parse_reports_corruption() {
        let good = LookupKey::with_type(b"ab", seq(7), ValueType::Deletion);
        let parsed = good.internal_key().parse().unwrap();
        assert_eq!(parsed.user_key.as_bytes(), b"ab");
        assert_eq!(parsed.seq, seq(7));
        assert_eq!(parsed.value_type, ValueType::Deletion);

        let mut bad_type = good.internal_key().as_bytes().to_vec();
        bad_type[2] = 0x42;
        let bad_type = InternalKey::from_bytes(&bad_type);
        assert_eq!(bad_type.parse().unwrap_err().kind(), ErrorKind::Corruption);
        assert_eq!(bad_type.value_type(), None);
        assert_eq!(bad_type.seq(), Some(seq(7)));
        assert_eq!(bad_type.user_key().as_bytes(), b"ab");

        let short = InternalKey::from_bytes(&[1, 2, 3]);
        assert_eq!(short.parse().unwrap_err().kind(), ErrorKind::Corruption);
        assert_eq!(short.tag(), None);
        assert_eq!(short.user_key().as_bytes(), b"");
    }

    #[test]
    fn sequence_number_bounds() {
        let max = SequenceNumber::MAX.get();
        assert_eq!(SequenceNumber::new(max), Some(SequenceNumber::MAX));
        assert_eq!(SequenceNumber::new(max + 1), None);
        assert_eq!(SequenceNumber::MAX.checked_add(1), None);
        assert_eq!(seq(max - 1).checked_add(1), Some(SequenceNumber::MAX));
        let packed = InternalKeyBuf::new("k", SequenceNumber::MAX, ValueType::Value);
        assert_eq!(packed.as_key().seq(), Some(SequenceNumber::MAX));
    }

    #[test]
    fn ordering_is_user_key_then_newest_first() {
        let key = |u: &str, n| InternalKeyBuf::new(u, seq(n), ValueType::Value);
        let (a5, a9, b1) = (key("a", 5), key("a", 9), key("b", 1));
        let cmp = |x: &InternalKeyBuf, y: &InternalKeyBuf| {
            compare_internal_keys(
                &crate::util::cmp::BytewiseComparator,
                x.as_key(),
                y.as_key(),
            )
        };
        assert_eq!(cmp(&a9, &a5), Ordering::Less);
        assert_eq!(cmp(&a5, &b1), Ordering::Less);
        assert_eq!(cmp(&a5, &a5), Ordering::Equal);
        let short = InternalKeyBuf::from_vec(vec![0xff]);
        assert_eq!(cmp(&short, &a5), Ordering::Less);
        assert_eq!(cmp(&a5, &short), Ordering::Greater);
    }
}

#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::collection::vec;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn arbitrary_tag_never_panics(raw in any::<u64>()) {
            let tag = Tag::from_raw(raw);
            let _ = (tag.seq(), tag.value_type());
        }

        #[test]
        fn arbitrary_bytes_never_panic(a in vec(any::<u8>(), 0..256), b in vec(any::<u8>(), 0..128)) {
            let _ = InternalKey::from_bytes(&a).parse();
            let _ = debug_internal_key(InternalKey::from_bytes(&a));
            let _ = compare_internal_keys(
                &crate::util::cmp::BytewiseComparator,
                InternalKey::from_bytes(&a),
                InternalKey::from_bytes(&b),
            );
        }

        #[test]
        fn internal_key_round_trips(
            user in vec(any::<u8>(), 0..64),
            n in 0u64..SequenceNumber::MAX.get(),
            is_value in any::<bool>(),
        ) {
            let kind = if is_value { ValueType::Value } else { ValueType::Deletion };
            let key = InternalKeyBuf::new(&user, SequenceNumber::of(n), kind);
            let parsed = key.as_key().parse().unwrap();
            prop_assert_eq!(parsed.user_key.as_bytes(), user.as_slice());
            prop_assert_eq!(parsed.value_type, kind);
            prop_assert_eq!(parsed.seq, SequenceNumber::of(n));
        }
    }
}
