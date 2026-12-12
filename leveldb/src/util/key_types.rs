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
mod tests;

#[cfg(test)]
mod proptests;
