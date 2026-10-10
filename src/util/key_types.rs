use crate::util::cmp::Cmp;
use crate::util::error::{err, Result, StatusCode};
use crate::util::types::SequenceNumber;

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::fmt;
use std::io::Write;
use std::ops::Deref;

use integer_encoding::{FixedInt, FixedIntWriter, VarInt, VarIntWriter};

// LevelDB handles three key formats, which are kept apart by type:
//
// - `UserKey`: the key as the application supplied it.
// - `InternalKey`: [user key, tag], the key format of tables and of the merged iterators.
// - `MemtableKey`: [keylen, user key, tag, (vallen, value)], the entries of the memtable.
//
// The borrowed forms are unsized wrappers around `[u8]`, so they cost nothing at runtime; the owned
// `*Buf` forms dereference to them.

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
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[repr(transparent)]
        #[derive(PartialEq, Eq, Hash)]
        pub struct $name([u8]);

        impl $name {
            /// Views `bytes` as this kind of key without checking its format.
            pub fn from_bytes(bytes: &[u8]) -> &$name {
                // SAFETY: `$name` is a `repr(transparent)` wrapper around `[u8]`.
                unsafe { &*(std::ptr::from_ref::<[u8]>(bytes) as *const $name) }
            }

            pub fn as_bytes(&self) -> &[u8] {
                &self.0
            }

            pub fn len(&self) -> usize {
                self.0.len()
            }
        }

        impl AsRef<[u8]> for $name {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }

        impl AsRef<$name> for $name {
            fn as_ref(&self) -> &$name {
                self
            }
        }
    };
}

byte_key!(
    /// A key as supplied by the application, without any internal decoration.
    UserKey
);

byte_key!(
    /// A key in table format: the user key followed by an 8-byte tag holding the sequence number
    /// and the value type. Byte order is not key order: compare with `InternalKeyCmp`.
    InternalKey
);

byte_key!(
    /// A memtable entry: [keylen: varint32, user key, tag: u64, vallen: varint32, value], where
    /// keylen counts the user key and the tag. A lookup key ends after the tag.
    MemtableKey
);

// Any byte string is a valid user key.
impl AsRef<UserKey> for [u8] {
    fn as_ref(&self) -> &UserKey {
        UserKey::from_bytes(self)
    }
}

impl<const N: usize> AsRef<UserKey> for [u8; N] {
    fn as_ref(&self) -> &UserKey {
        UserKey::from_bytes(self)
    }
}

impl AsRef<UserKey> for Vec<u8> {
    fn as_ref(&self) -> &UserKey {
        UserKey::from_bytes(self)
    }
}

impl AsRef<UserKey> for str {
    fn as_ref(&self) -> &UserKey {
        UserKey::from_bytes(self.as_bytes())
    }
}

impl fmt::Debug for UserKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "'{}'", escape(&self.0))
    }
}

impl fmt::Debug for InternalKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&debug_internal_key(self))
    }
}

impl fmt::Debug for MemtableKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MemtableKey({})", escape(&self.0))
    }
}

/// The parts of a well-formed internal key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParsedInternalKey<'a> {
    pub user_key: &'a UserKey,
    pub seq: SequenceNumber,
    pub value_type: ValueType,
}

impl InternalKey {
    /// Parses the key, or fails with `Corruption` if it is too short to hold a tag or its type
    /// byte is unknown.
    pub fn parse(&self) -> Result<ParsedInternalKey<'_>> {
        match self.split() {
            Some((user_key, tag)) => match tag.value_type() {
                Some(value_type) => Ok(ParsedInternalKey {
                    user_key,
                    seq: tag.seq(),
                    value_type,
                }),
                None => err(StatusCode::Corruption, "unknown value type in internal key"),
            },
            None => err(StatusCode::Corruption, "internal key too short"),
        }
    }

    /// Splits the key into user key and tag, or `None` if it is too short to hold a tag.
    fn split(&self) -> Option<(&UserKey, Tag)> {
        let ukey_len = self.0.len().checked_sub(U64_SPACE)?;
        let (ukey, tag) = self.0.split_at(ukey_len);
        Some((UserKey::from_bytes(ukey), Tag(u64::decode_fixed(tag)?)))
    }

    /// The user key; empty for a key too short to hold a tag.
    pub fn user_key(&self) -> &UserKey {
        self.split()
            .map_or(UserKey::from_bytes(&[]), |(ukey, _)| ukey)
    }

    /// The tag, or `None` for a key too short to hold one.
    pub fn tag(&self) -> Option<Tag> {
        self.split().map(|(_, tag)| tag)
    }

    /// The sequence number, or `None` for a key too short to hold a tag.
    pub fn seq(&self) -> Option<SequenceNumber> {
        self.tag().map(Tag::seq)
    }

    /// The value type, or `None` for a key too short to hold a tag or with an unknown type byte.
    pub fn value_type(&self) -> Option<ValueType> {
        self.tag().and_then(Tag::value_type)
    }
}

impl ToOwned for InternalKey {
    type Owned = InternalKeyBuf;

    fn to_owned(&self) -> InternalKeyBuf {
        InternalKeyBuf(self.0.to_vec())
    }
}

impl ToOwned for UserKey {
    type Owned = UserKeyBuf;

    fn to_owned(&self) -> UserKeyBuf {
        UserKeyBuf(self.0.to_vec())
    }
}

/// An owned `InternalKey`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct InternalKeyBuf(Vec<u8>);

impl InternalKeyBuf {
    /// The internal key of `ukey` at `seq` with type `t`.
    pub fn new(ukey: &(impl AsRef<UserKey> + ?Sized), seq: SequenceNumber, t: ValueType) -> Self {
        LookupKey::new_full(ukey, seq, t).internal_key().to_owned()
    }

    /// Takes `bytes` as an internal key without checking its format.
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        InternalKeyBuf(bytes)
    }

    /// Replaces the contents with `key`, reusing the allocation.
    pub fn assign(&mut self, key: &InternalKey) {
        self.0.clear();
        self.0.extend_from_slice(key.as_bytes());
    }

    /// Strips the tag; a key too short to hold one becomes the empty user key.
    #[cfg(test)]
    pub fn into_user_key(mut self) -> UserKeyBuf {
        let ukey_len = self.user_key().len();
        self.0.truncate(ukey_len);
        UserKeyBuf(self.0)
    }
}

impl Deref for InternalKeyBuf {
    type Target = InternalKey;

    fn deref(&self) -> &InternalKey {
        InternalKey::from_bytes(&self.0)
    }
}

impl Borrow<InternalKey> for InternalKeyBuf {
    fn borrow(&self) -> &InternalKey {
        self
    }
}

impl AsRef<InternalKey> for InternalKeyBuf {
    fn as_ref(&self) -> &InternalKey {
        self
    }
}

impl fmt::Debug for InternalKeyBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (**self).fmt(f)
    }
}

/// An owned `UserKey`.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct UserKeyBuf(Vec<u8>);

impl UserKeyBuf {
    /// Replaces the contents with `ukey`, reusing the allocation.
    pub fn assign(&mut self, ukey: &UserKey) {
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

impl Deref for UserKeyBuf {
    type Target = UserKey;

    fn deref(&self) -> &UserKey {
        UserKey::from_bytes(&self.0)
    }
}

impl Borrow<UserKey> for UserKeyBuf {
    fn borrow(&self) -> &UserKey {
        self
    }
}

impl AsRef<UserKey> for UserKeyBuf {
    fn as_ref(&self) -> &UserKey {
        self
    }
}

impl fmt::Debug for UserKeyBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (**self).fmt(f)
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
    pub fn new(k: &(impl AsRef<UserKey> + ?Sized), s: SequenceNumber) -> LookupKey {
        LookupKey::new_full(k, s, ValueType::TypeValue)
    }

    pub fn new_full(
        k: &(impl AsRef<UserKey> + ?Sized),
        s: SequenceNumber,
        t: ValueType,
    ) -> LookupKey {
        let k = k.as_ref().as_bytes();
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

    /// Returns the full memtable-formatted key.
    pub fn memtable_key(&self) -> &MemtableKey {
        MemtableKey::from_bytes(&self.key)
    }

    /// Returns only the user key portion.
    pub fn user_key(&self) -> &UserKey {
        UserKey::from_bytes(&self.key[self.key_offset..self.key.len() - 8])
    }

    /// Returns key and tag.
    pub fn internal_key(&self) -> &InternalKey {
        InternalKey::from_bytes(&self.key[self.key_offset..])
    }
}

/// A memtable key is a bytestring containing (keylen, key, tag, vallen, val). This function
/// builds such a key. It's called key because the underlying Map implementation will only be
/// concerned with keys; the value field is not used (instead, the value is encoded in the key,
/// and for lookups we just search for the next bigger entry).
/// keylen is the length of key + 8 (to account for the tag)
pub fn build_memtable_key(
    key: &(impl AsRef<UserKey> + ?Sized),
    value: &[u8],
    t: ValueType,
    seq: SequenceNumber,
) -> Vec<u8> {
    // Encodes key and value into the key that is used for insertion into the SkipMap.
    // The format is: [key_size: varint32, key_data: [u8], flags: u64, value_size: varint32,
    // value_data: [u8]]
    let key = key.as_ref().as_bytes();
    let keysize = key.len() + U64_SPACE;
    let valsize = value.len();
    let mut buf =
        vec![0_u8; keysize + valsize + keysize.required_space() + valsize.required_space()];

    {
        let mut writer = buf.as_mut_slice();
        writer.write_varint(keysize).expect("write to slice failed");
        writer.write_all(key).expect("write to slice failed");
        writer
            .write_fixedint(Tag::pack(seq, t).to_u64())
            .expect("write to slice failed");
        writer.write_varint(valsize).expect("write to slice failed");
        writer.write_all(value).expect("write to slice failed");
        assert_eq!(writer.len(), 0);
    }
    buf
}

impl MemtableKey {
    /// The internal key (user key and tag) of this entry. Of malformed input (which the memtable
    /// never holds), it is a prefix of at most 8 bytes, or what there is after a valid length.
    pub fn internal_key(&self) -> &InternalKey {
        let (keylen, keyoff, _, _, _) = parse_memtable_key(self);
        let end = (keyoff + keylen + U64_SPACE).min(self.len());
        InternalKey::from_bytes(self.0.get(keyoff..end).unwrap_or_default())
    }

    /// The value of this entry; empty for a lookup key or malformed input.
    pub fn value(&self) -> &[u8] {
        let (_, _, _, vallen, valoff) = parse_memtable_key(self);
        self.0.get(valoff..valoff + vallen).unwrap_or_default()
    }
}

/// Parses a memtable key and returns  (keylen, key offset, tag, vallen, val offset).
/// If the key only contains (keylen, key, tag), the vallen and val offset return values will be
/// meaningless.
pub fn parse_memtable_key(mkey: &MemtableKey) -> (usize, usize, Tag, usize, usize) {
    let mkey = mkey.as_bytes();
    // A well-formed memtable key always carries an internal key of at least U64_SPACE (the tag),
    // so keylen >= 8. Truncated or corrupt input could violate this; guard against varint failure
    // and usize underflow instead of unwrapping/panicking. On corruption this returns a degenerate
    // all-zero parse, the least-surprising safe behavior for the infallible callers (the
    // resulting empty user key simply won't match a lookup), rather than aborting.
    let (keylen, i): (usize, usize) = match VarInt::decode_var(mkey) {
        Some(v) => v,
        None => return (0, 0, Tag(0), 0, 0),
    };
    // keylen counts the user key plus the 8-byte tag.
    if keylen < U64_SPACE {
        return (0, 0, Tag(0), 0, 0);
    }
    let userkeylen = keylen - U64_SPACE;
    let keyoff = i;
    let mut i = i + userkeylen;

    // The tag must be fully present to read a value; otherwise treat as a key-only memtable key.
    if mkey.len() >= i + U64_SPACE {
        let tag = Tag(u64::decode_fixed(&mkey[i..i + U64_SPACE]).unwrap());
        i += U64_SPACE;
        let (vallen, j): (usize, usize) = match VarInt::decode_var(&mkey[i..]) {
            Some(v) => v,
            None => return (userkeylen, keyoff, tag, 0, 0),
        };
        i += j;
        let valoff = i;
        (userkeylen, keyoff, tag, vallen, valoff)
    } else {
        (userkeylen, keyoff, Tag(0), 0, 0)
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

/// `cmp_memtable_key` efficiently compares two memtable keys by only parsing what's actually
/// needed.
pub fn cmp_memtable_key(ucmp: &dyn Cmp, a: &MemtableKey, b: &MemtableKey) -> Ordering {
    let (a, b) = (a.as_bytes(), b.as_bytes());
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
            let atag = Tag(u64::decode_fixed(&a[auend..aoff + alen]).unwrap());
            let btag = Tag(u64::decode_fixed(&b[buend..boff + blen]).unwrap());
            // Only the sequence number matters for tie-breaking, so a corrupt type byte doesn't
            // affect ordering.
            let aseq = atag.seq();
            let bseq = btag.seq();

            // reverse!
            bseq.cmp(&aseq)
        }
    }
}

/// `cmp_internal_key` efficiently compares keys in `InternalKey` format by only parsing the parts
/// that are actually needed for a comparison.
pub fn cmp_internal_key(ucmp: &dyn Cmp, a: &InternalKey, b: &InternalKey) -> Ordering {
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
            let aseq = atag.seq();
            let bseq = btag.seq();
            // reverse comparison!
            bseq.cmp(&aseq)
        }
    }
}

/// Formats an internal key as `'<user key>' @ <seq> : <type>`, or `(bad)<key>` if it does not
/// parse (LevelDB's `InternalKey::DebugString`).
pub fn debug_internal_key(ikey: &InternalKey) -> String {
    if let Some((ukey, tag)) = ikey.split() {
        if let Some(typ) = tag.value_type() {
            return format!(
                "'{}' @ {} : {}",
                escape(ukey.as_bytes()),
                tag.seq(),
                typ as u8
            );
        }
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
        use integer_encoding::VarInt;

        let lk1 = LookupKey::new("abcde".as_bytes(), SequenceNumber::of(123));
        let lk2 = LookupKey::new("xyabxy".as_bytes(), SequenceNumber::of(97));

        // Assert correct allocation strategy
        assert_eq!(lk1.key.len(), 14);
        assert_eq!(lk1.key.capacity(), 14);

        assert_eq!(lk1.user_key().as_bytes(), "abcde".as_bytes());
        assert_eq!(
            u32::decode_var(lk1.memtable_key().as_bytes()).unwrap(),
            (13, 1)
        );
        assert_eq!(
            lk2.internal_key().as_bytes(),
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
                SequenceNumber::of(231)
            ),
            vec![11, 97, 98, 99, 1, 231, 0, 0, 0, 0, 0, 0, 3, 49, 50, 51]
        );
        assert_eq!(
            build_memtable_key(
                "".as_bytes(),
                "123".as_bytes(),
                ValueType::TypeValue,
                SequenceNumber::of(231)
            ),
            vec![8, 1, 231, 0, 0, 0, 0, 0, 0, 3, 49, 50, 51]
        );
        assert_eq!(
            build_memtable_key(
                "abc".as_bytes(),
                "123".as_bytes(),
                ValueType::TypeDeletion,
                SequenceNumber::of(231)
            ),
            vec![11, 97, 98, 99, 0, 231, 0, 0, 0, 0, 0, 0, 3, 49, 50, 51]
        );
        assert_eq!(
            build_memtable_key(
                "abc".as_bytes(),
                "".as_bytes(),
                ValueType::TypeDeletion,
                SequenceNumber::of(231)
            ),
            vec![11, 97, 98, 99, 0, 231, 0, 0, 0, 0, 0, 0, 0]
        );
    }

    // Bug A: parse_memtable_key must not panic/underflow on truncated or corrupt input.
    #[test]
    fn test_parse_memtable_key_truncated() {
        // Empty buffer: varint decode fails -> degenerate, no panic.
        assert_eq!(
            parse_memtable_key(MemtableKey::from_bytes(&[])),
            (0, 0, Tag::from_u64(0), 0, 0)
        );
        // A claimed keylen < 8 would underflow `keylen - 8`; guarded against above.
        assert_eq!(
            parse_memtable_key(MemtableKey::from_bytes(&[3, 1, 2, 3])),
            (0, 0, Tag::from_u64(0), 0, 0)
        );
        // keylen says 8 (user key empty + tag) but the tag bytes are missing: key-only result,
        // no panic.
        let (key_len, _, tag, val_len, _) =
            parse_memtable_key(MemtableKey::from_bytes(&[8, 1, 2, 3]));
        assert_eq!((key_len, tag, val_len), (0, Tag::from_u64(0), 0));
    }

    #[test]
    fn test_parse_memtable_key_truncated_varint() {
        // A varint with the continuation bit set on every byte never terminates -> decode_var
        // returns None, and is handled without unwrapping/panicking.
        assert_eq!(
            parse_memtable_key(MemtableKey::from_bytes(&[0xff, 0xff, 0xff, 0xff, 0xff])),
            (0, 0, Tag::from_u64(0), 0, 0)
        );
    }

    #[test]
    fn test_parse_memtable_key_valid_roundtrip() {
        let mk = build_memtable_key(
            "abc".as_bytes(),
            "123".as_bytes(),
            ValueType::TypeValue,
            SequenceNumber::of(231),
        );
        let (key_len, key_off, tag, val_len, val_off) =
            parse_memtable_key(MemtableKey::from_bytes(&mk));
        assert_eq!(&mk[key_off..key_off + key_len], "abc".as_bytes());
        assert_eq!(&mk[val_off..val_off + val_len], "123".as_bytes());
        assert_eq!(tag.value_type(), Some(ValueType::TypeValue));
        assert_eq!(tag.seq(), SequenceNumber::of(231));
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
        assert_eq!(ikey.parse().unwrap_err().code, StatusCode::Corruption);
        assert_eq!(ikey.value_type(), None);
        assert_eq!(ikey.seq(), Some(SequenceNumber::of(7)));
        assert_eq!(ikey.user_key().as_bytes(), b"ab");
    }

    #[test]
    fn test_parse_internal_key_truncated() {
        // Shorter than the 8-byte tag: corruption, not a seek-to-first tombstone.
        let ikey = InternalKey::from_bytes(&[1, 2, 3]);
        assert_eq!(ikey.parse().unwrap_err().code, StatusCode::Corruption);
        assert_eq!(ikey.tag(), None);
        assert!(ikey.user_key().as_bytes().is_empty());
    }

    // Bug C: the maximum sequence number (2^56 - 1) packs without clobbering the type byte.
    #[test]
    fn test_max_sequence_number_packs_cleanly() {
        let mk = build_memtable_key(
            "k".as_bytes(),
            "v".as_bytes(),
            ValueType::TypeValue,
            SequenceNumber::MAX,
        );
        let (_, _, tag, _, _) = parse_memtable_key(MemtableKey::from_bytes(&mk));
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

        /// Arbitrary bytes fed to parse_memtable_key must never panic or
        /// underflow. The result is a tuple; any values are acceptable.
        #[test]
        fn parse_memtable_key_arbitrary_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            let _ = parse_memtable_key(MemtableKey::from_bytes(&data));
        }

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

        /// Arbitrary bytes fed to cmp_memtable_key must never panic.
        #[test]
        fn cmp_memtable_key_arbitrary_no_panic(
            a in proptest::collection::vec(any::<u8>(), 0..128),
            b in proptest::collection::vec(any::<u8>(), 0..128),
        ) {
            use crate::util::cmp::DefaultCmp;
            let cmp = DefaultCmp;
            let _ = cmp_memtable_key(&cmp, MemtableKey::from_bytes(&a), MemtableKey::from_bytes(&b));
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

        /// Roundtrip: build_memtable_key then parse_memtable_key must recover
        /// the original user key, value, and tag.
        #[test]
        fn memtable_key_roundtrip(
            key in proptest::collection::vec(any::<u8>(), 0..64),
            value in proptest::collection::vec(any::<u8>(), 0..64),
            seq in 0u64..SequenceNumber::MAX.get(),
            is_value in any::<bool>(),
        ) {
            let vt = if is_value { ValueType::TypeValue } else { ValueType::TypeDeletion };
            let mk = build_memtable_key(&key, &value, vt, SequenceNumber::of(seq));
            let (key_len, key_off, tag, val_len, val_off) =
                parse_memtable_key(MemtableKey::from_bytes(&mk));
            assert_eq!(&mk[key_off..key_off + key_len], key.as_slice());
            assert_eq!(&mk[val_off..val_off + val_len], value.as_slice());
            assert_eq!(tag.value_type(), Some(vt));
            assert_eq!(tag.seq(), SequenceNumber::of(seq));
        }
    }
}
