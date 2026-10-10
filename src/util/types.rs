//! A collection of fundamental and/or simple types used by other modules

use crate::util::error::{err, Result, StatusCode};
use crate::util::key_types::InternalKeyBuf;

use std::num::NonZeroU64;
use std::path::Path;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use parking_lot::RwLock;

pub const NUM_LEVELS: usize = 7;

/// A level of the LSM tree. Always below `NUM_LEVELS`.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Level(u8);

impl Level {
    pub const ZERO: Level = Level(0);

    /// Returns `level` if it is below `NUM_LEVELS`.
    // `level < NUM_LEVELS` (7) is checked first, so the cast is lossless; `u8::try_from` is not
    // `const`.
    #[allow(clippy::cast_possible_truncation)]
    pub const fn new(level: usize) -> Option<Level> {
        if level < NUM_LEVELS {
            Some(Level(level as u8))
        } else {
            None
        }
    }

    /// Unwraps `Level::new(level)`; for tests that name levels by number.
    #[cfg(test)]
    pub fn of(level: usize) -> Level {
        Level::new(level).expect("level out of range")
    }

    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }

    /// The level below this one, unless this is the last level.
    pub const fn next(self) -> Option<Level> {
        Level::new(self.as_usize() + 1)
    }

    /// Every level, from level 0 down.
    pub fn all() -> impl Iterator<Item = Level> {
        Level::ZERO.and_below()
    }

    /// This level and every level below it.
    pub fn and_below(self) -> impl Iterator<Item = Level> {
        (self.as_usize()..NUM_LEVELS).filter_map(Level::new)
    }
}

impl std::fmt::Display for Level {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// One `T` per level, indexed by `Level`.
#[derive(Clone, Copy, Debug, Default)]
pub struct PerLevel<T>([T; NUM_LEVELS]);

impl<T> PerLevel<T> {
    pub fn iter(&self) -> std::slice::Iter<'_, T> {
        self.0.iter()
    }

    /// Iterates over `(level, value)` pairs, from level 0 down.
    pub fn iter_levels(&self) -> impl Iterator<Item = (Level, &T)> {
        Level::all().zip(self.0.iter())
    }

    pub fn into_array(self) -> [T; NUM_LEVELS] {
        self.0
    }
}

impl<T> std::ops::Index<Level> for PerLevel<T> {
    type Output = T;

    fn index(&self, level: Level) -> &T {
        &self.0[level.as_usize()]
    }
}

impl<T> std::ops::IndexMut<Level> for PerLevel<T> {
    fn index_mut(&mut self, level: Level) -> &mut T {
        &mut self.0[level.as_usize()]
    }
}

/// Level-0 compaction is started when we hit this many files.
pub const L0_COMPACTION_TRIGGER: usize = 4;

/// Soft limit on number of level-0 files. We slow down writes at this point.
pub const L0_SLOWDOWN_WRITES_TRIGGER: usize = 8;

/// Maximum number of level-0 files. We stop writes at this point.
pub const L0_STOP_WRITES_TRIGGER: usize = 12;

/// The sequence number of a write: every entry of a database is tagged with one, and a
/// [`Snapshot`](crate::Snapshot) sees the entries up to its own.
///
/// A sequence number is at most 2<sup>56</sup> − 1, so that it fits into an entry's tag next to the
/// entry's type.
#[repr(transparent)]
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SequenceNumber(u64);

impl SequenceNumber {
    pub const ZERO: SequenceNumber = SequenceNumber(0);
    /// The largest sequence number, 2<sup>56</sup> − 1.
    pub const MAX: SequenceNumber = SequenceNumber((1 << 56) - 1);

    /// Returns `n` as a sequence number, or `None` if it is greater than [`SequenceNumber::MAX`].
    #[must_use]
    pub const fn new(n: u64) -> Option<SequenceNumber> {
        if n <= SequenceNumber::MAX.0 {
            Some(SequenceNumber(n))
        } else {
            None
        }
    }

    /// Unwraps `SequenceNumber::new(n)`; for tests that name sequence numbers by value.
    ///
    /// # Panics
    ///
    /// Panics if `n` is greater than [`SequenceNumber::MAX`].
    #[cfg(test)]
    #[must_use]
    pub fn of(n: u64) -> SequenceNumber {
        SequenceNumber::new(n).expect("sequence number out of range")
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns `self + n`, or `None` if that is greater than [`SequenceNumber::MAX`].
    #[must_use]
    pub const fn checked_add(self, n: u64) -> Option<SequenceNumber> {
        match self.0.checked_add(n) {
            Some(sum) => SequenceNumber::new(sum),
            None => None,
        }
    }
}

impl std::fmt::Display for SequenceNumber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::fmt::Debug for SequenceNumber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl From<SequenceNumber> for u64 {
    fn from(seq: SequenceNumber) -> u64 {
        seq.0
    }
}

/// A shared thingy with interior mutability.
///
/// `Arc<RwLock<T>>` rather than `Rc<RefCell<T>>` so that types containing `Shared<T>` are
/// `Send + Sync` when `T: Send + Sync`. `RwLock` is chosen over `Mutex` because many access sites
/// are read-only and `RwLock` allows concurrent readers, mirroring `RefCell`'s
/// multi-immutable-borrow semantics.
pub type Shared<T> = Arc<RwLock<T>>;

pub fn share<T>(t: T) -> Arc<RwLock<T>> {
    Arc::new(RwLock::new(t))
}

/// A cursor over a sorted sequence of entries, mirroring LevelDB's `Iterator`.
///
/// An iterator is in one of these states:
///
/// - *before the first entry*: when it is new or after `reset()`. `advance()` moves to the first
///   entry; `prev()` does nothing.
/// - *on an entry*: `valid()`, and `current_entry()` returns it.
/// - *exhausted*: after `advance()` ran past the last entry, `prev()` past the first, or a seek
///   found nothing. It stays invalid: `advance()` and `prev()` return false until a seek or
///   `reset()` repositions it.
/// - *stopped*: it could not read its source and stays invalid for good, with the error in
///   `status()`; seeks and `reset()` do not revive it.
///
/// `advance()` and `prev()` return what `valid()` returns afterwards.
/// `test_util::test_iterator_properties()` checks these properties.
pub(crate) trait LdbIterator {
    /// Moves to the next entry, or to the first one if the iterator is before the first entry.
    /// Returns whether the iterator is on an entry afterwards.
    fn advance(&mut self) -> bool;
    /// Returns the key and value of the current entry, or `None` if the iterator is not on one.
    fn current_entry(&self) -> Option<(&[u8], &[u8])>;
    /// Moves to the first entry at or after `key`; the iterator is exhausted if there is none.
    fn seek(&mut self, key: &[u8]);
    /// Moves the iterator before the first entry, unless it is stopped.
    fn reset(&mut self);
    /// Returns true if the iterator is on an entry, i.e. if `current_entry()` would succeed.
    fn valid(&self) -> bool;
    /// Moves to the previous entry; from the first entry, the iterator becomes exhausted. Does
    /// nothing unless the iterator is on an entry. Returns whether it is on an entry afterwards.
    /// This is inefficient for most iterator implementations.
    fn prev(&mut self) -> bool;

    /// Moves to the last entry; the iterator is exhausted if there is none. Mirrors LevelDB's
    /// `Iterator::SeekToLast`.
    ///
    /// There is no default: reaching the last entry takes back-links, a seek-to-last primitive of
    /// the source, or remembering the last position, none of which the other methods provide.
    fn seek_to_last(&mut self);

    // default implementations.

    /// Returns a copy of the current entry, or `None` if the iterator is not on one.
    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        self.current_entry()
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
    }

    /// Returns the key of the current entry, or `None` if the iterator is not on one.
    fn key(&self) -> Option<&[u8]> {
        self.current_entry().map(|(key, _)| key)
    }

    /// Returns the value of the current entry, or `None` if the iterator is not on one.
    fn value(&self) -> Option<&[u8]> {
        self.current_entry().map(|(_, value)| value)
    }

    /// Returns the error that stopped this iterator, if any. An iterator that cannot read its
    /// source (e.g. a corrupt block or an unreadable table) becomes `!valid()` at that point and
    /// stays stopped, reporting the error here, even across `reset()` and seeks, so that it cannot
    /// be reused as if nothing were missing. `!valid()` alone therefore does not mean the data is
    /// exhausted: callers must check `status()` to tell the end of the data apart from a failure.
    /// Mirrors LevelDB's `Iterator::status()`.
    ///
    /// The default is for iterators over in-memory data, which cannot fail.
    fn status(&self) -> Result<()> {
        Ok(())
    }

    /// `next` is like `Iterator::next()`. It's implemented here because Rust disallows implementing
    /// a foreign trait for any type, thus we can't do
    /// `impl<T: LdbIterator> Iterator<Item=Vec<u8>> for T {}`.
    ///
    /// `None` may also mean that the iterator stopped at an error; see `status()`.
    fn next(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        if !self.advance() {
            return None;
        }
        self.current()
    }

    /// Moves to the first entry; the iterator is exhausted if there is none.
    fn seek_to_first(&mut self) {
        self.reset();
        self.advance();
    }
}

impl LdbIterator for Box<dyn LdbIterator + Send> {
    fn advance(&mut self) -> bool {
        self.as_mut().advance()
    }
    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        self.as_ref().current_entry()
    }
    fn seek(&mut self, key: &[u8]) {
        self.as_mut().seek(key);
    }
    fn reset(&mut self) {
        self.as_mut().reset();
    }
    fn valid(&self) -> bool {
        self.as_ref().valid()
    }
    fn prev(&mut self) -> bool {
        self.as_mut().prev()
    }
    fn seek_to_last(&mut self) {
        self.as_mut().seek_to_last();
    }
    fn seek_to_first(&mut self) {
        self.as_mut().seek_to_first();
    }
    fn status(&self) -> Result<()> {
        self.as_ref().status()
    }
}

/// The unique (sequential) number of a database file: a table, WAL, MANIFEST or temporary file.
///
/// Numbers start at 1. Where there may be no file, e.g. no previous WAL, an `Option<FileNum>`
/// stands for it, and the MANIFEST records `None` as 0, as LevelDB does.
#[repr(transparent)]
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileNum(NonZeroU64);

impl FileNum {
    /// `n` as a file number, unless it is 0.
    pub const fn new(n: u64) -> Option<FileNum> {
        match NonZeroU64::new(n) {
            Some(n) => Some(FileNum(n)),
            None => None,
        }
    }

    /// Unwraps `FileNum::new(n)`; for tests that name files by number.
    #[cfg(test)]
    pub fn of(n: u64) -> FileNum {
        FileNum::new(n).expect("file number 0")
    }

    /// The number as the MANIFEST and file names spell it.
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// The number after this one. There is none after `u64::MAX`; a database never gets there,
    /// so that takes a corrupt MANIFEST or a foreign file, and fails with `Corruption`.
    pub fn next(self) -> Result<FileNum> {
        match self.0.checked_add(1) {
            Some(n) => Ok(FileNum(n)),
            None => err(StatusCode::Corruption, "file numbers exhausted"),
        }
    }
}

impl std::fmt::Display for FileNum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::fmt::Debug for FileNum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A table file as a `VersionEdit` records it in the MANIFEST, apart from its level.
#[derive(Clone, Debug, PartialEq)]
pub struct NewFile {
    pub num: FileNum,
    pub size: usize,
    pub smallest: InternalKeyBuf,
    pub largest: InternalKeyBuf,
}

/// Describes a table file of a Version.
///
/// `allowed_seeks` is an `AtomicUsize`: a seek can be charged against a file through a shared
/// `FileMetaHandle` during a lock-free concurrent read, so a lookup never needs a Version write
/// lock across its table-cache/disk I/O just to record a read sample.
#[derive(Debug)]
pub struct FileMetaData {
    /// The seeks left before the file becomes a seek-compaction candidate.
    pub allowed_seeks: AtomicUsize,
    pub num: FileNum,
    pub size: usize,
    pub smallest: InternalKeyBuf,
    pub largest: InternalKeyBuf,
}

impl FileMetaData {
    /// The MANIFEST record of this file.
    pub fn to_new_file(&self) -> NewFile {
        NewFile {
            num: self.num,
            size: self.size,
            smallest: self.smallest.clone(),
            largest: self.largest.clone(),
        }
    }
}

impl From<NewFile> for FileMetaData {
    fn from(f: NewFile) -> FileMetaData {
        // As in LevelDB: a seek costs about as much as compacting 40KB, so allow one seek per
        // 16KiB of data, and at least 100.
        let seeks = std::cmp::max(f.size / 16384, 100);
        FileMetaData {
            allowed_seeks: AtomicUsize::new(seeks),
            num: f.num,
            size: f.size,
            smallest: f.smallest,
            largest: f.largest,
        }
    }
}

/// A file of a database directory, as [`parse_file_name`] recognises it from its name.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ParsedName {
    /// A write-ahead log, `NNNNNN.log`.
    Log(FileNum),
    /// A table, `NNNNNN.ldb` or the legacy `NNNNNN.sst`.
    Table(FileNum),
    /// A temporary file, `NNNNNN.dbtmp`.
    Temp(FileNum),
    /// A MANIFEST, `MANIFEST-NNNNNN`.
    Descriptor(FileNum),
    /// `CURRENT`, naming the live MANIFEST.
    Current,
    /// `LOCK`.
    Lock,
    /// The informational log, `LOG` or `LOG.old`.
    InfoLog,
}

impl ParsedName {
    /// The file's number, if its name has one.
    pub fn number(self) -> Option<FileNum> {
        match self {
            ParsedName::Log(n)
            | ParsedName::Table(n)
            | ParsedName::Temp(n)
            | ParsedName::Descriptor(n) => Some(n),
            ParsedName::Current | ParsedName::Lock | ParsedName::InfoLog => None,
        }
    }
}

/// Parses a file number consisting solely of ASCII digits. Unlike `from_str_radix`, a leading
/// sign is rejected, so a foreign file like `+7.log` is not mistaken for a DB file. 0 is not a
/// file number, and neither is `u64::MAX`: a database never allocates a number it cannot
/// advance past.
fn parse_file_number(s: &str) -> Option<FileNum> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let num = FileNum::new(s.parse().ok()?)?;
    num.next().ok().map(|_| num)
}

pub fn parse_file_name<P: AsRef<Path>>(ff: P) -> Result<ParsedName> {
    let Some(f) = ff.as_ref().to_str() else {
        return err(StatusCode::InvalidArgument, "file name is not valid UTF-8");
    };
    if f == "CURRENT" {
        return Ok(ParsedName::Current);
    } else if f == "LOCK" {
        return Ok(ParsedName::Lock);
    } else if f == "LOG" || f == "LOG.old" {
        return Ok(ParsedName::InfoLog);
    } else if f.starts_with("MANIFEST-") {
        if let Some(ix) = f.find('-') {
            if let Some(num) = parse_file_number(&f[ix + 1..]) {
                return Ok(ParsedName::Descriptor(num));
            }
            return err(
                StatusCode::InvalidArgument,
                "manifest file number is invalid",
            );
        }
        return err(StatusCode::InvalidArgument, "manifest file has no dash");
    } else if let Some(ix) = f.find('.') {
        // 00012345.log 00123.sst ...
        if let Some(num) = parse_file_number(&f[0..ix]) {
            return match &f[ix + 1..] {
                "log" => Ok(ParsedName::Log(num)),
                "sst" | "ldb" => Ok(ParsedName::Table(num)),
                "dbtmp" => Ok(ParsedName::Temp(num)),
                _ => err(
                    StatusCode::InvalidArgument,
                    "unknown numbered file extension",
                ),
            };
        }
        return err(
            StatusCode::InvalidArgument,
            "invalid file number for table or temp file",
        );
    }
    err(StatusCode::InvalidArgument, "unknown file type")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_types_level_is_bounded() {
        assert_eq!(Some(6), Level::new(NUM_LEVELS - 1).map(Level::as_usize));
        assert_eq!(None, Level::new(NUM_LEVELS));
        assert_eq!(None, Level::new(9));
        assert_eq!(Some(Level::of(1)), Level::ZERO.next());
        assert_eq!(None, Level::of(NUM_LEVELS - 1).next());
        assert_eq!(NUM_LEVELS, Level::all().count());
        assert_eq!(
            vec![5, 6],
            Level::of(5)
                .and_below()
                .map(Level::as_usize)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_types_parse_file_name() {
        for c in &[
            ("CURRENT", ParsedName::Current),
            ("LOCK", ParsedName::Lock),
            ("LOG", ParsedName::InfoLog),
            ("LOG.old", ParsedName::InfoLog),
            ("MANIFEST-01234", ParsedName::Descriptor(FileNum::of(1234))),
            ("001122.sst", ParsedName::Table(FileNum::of(1122))),
            ("001122.ldb", ParsedName::Table(FileNum::of(1122))),
            ("001122.dbtmp", ParsedName::Temp(FileNum::of(1122))),
        ] {
            assert_eq!(parse_file_name(c.0).unwrap(), c.1);
        }
        assert!(parse_file_name("xyz.LOCK").is_err());
        assert!(parse_file_name("01a.sst").is_err());
        assert!(parse_file_name("0011.abc").is_err());
        assert!(parse_file_name("MANIFEST-trolol").is_err());
    }

    // Parses a range of well-formed file names, then checks that malformed variants are rejected.
    #[test]
    fn test_cpp_port_filename_parse() {
        // Successful parses.
        let cases: &[(&str, ParsedName)] = &[
            ("100.log", ParsedName::Log(FileNum::of(100))),
            ("CURRENT", ParsedName::Current),
            ("LOCK", ParsedName::Lock),
            ("MANIFEST-2", ParsedName::Descriptor(FileNum::of(2))),
            ("MANIFEST-7", ParsedName::Descriptor(FileNum::of(7))),
            ("LOG", ParsedName::InfoLog),
            ("LOG.old", ParsedName::InfoLog),
            (
                "18446744073709551614.log",
                ParsedName::Log(FileNum::of(u64::MAX - 1)),
            ),
        ];
        for (fname, parsed) in cases {
            let p = parse_file_name(fname).unwrap_or_else(|_| panic!("failed to parse {fname}"));
            assert_eq!(p, *parsed, "mismatch for {fname}");
        }

        // Errors.
        //
        //  - "" (empty) and "100" and "100." are rejected via the generic "unknown file type" /
        //    no-dot-found path.
        //  - "MANIFEST-" (empty number) and "MANIFEST-3x" (trailing garbage) are rejected because
        //    file numbers must be non-empty runs of ASCII digits.
        //  - "0.log" etc. are rejected because file numbers start at 1.
        //  - "18446744073709551615.log" (u64::MAX) is rejected because no number follows it, so a
        //    database never allocates it.
        //  - "18446744073709551616.log" (2^64, one past u64::MAX) and
        //    "184467440737095516150.log" (overflows even more) are rejected because
        //    they do not fit in a u64.
        let errors = [
            "",
            "foo",
            "foo-dx-100.log",
            ".log",
            "manifest",
            "CURREN",
            "CURRENTX",
            "MANIFES",
            "MANIFEST",
            "MANIFEST-",
            "XMANIFEST-3",
            "MANIFEST-3x",
            "LOC",
            "LOCKx",
            "LO",
            "LOGx",
            "18446744073709551615.log",
            "18446744073709551616.log",
            "184467440737095516150.log",
            "100",
            "100.",
            "100.lop",
            // 0 is not a file number.
            "0.log",
            "0.sst",
            "0.ldb",
            "MANIFEST-0",
        ];
        for f in errors {
            assert!(parse_file_name(f).is_err(), "expected error for {f:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_types_parse_file_name_non_utf8() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        assert!(parse_file_name(OsStr::from_bytes(b"caf\xe9.txt")).is_err());
        assert!(parse_file_name(OsStr::from_bytes(b"00012\xff.log")).is_err());
    }

    #[test]
    fn test_types_parse_file_name_rejects_signed_numbers() {
        for f in [
            "+7.log",
            "+5.ldb",
            "+5.sst",
            "+1.dbtmp",
            "MANIFEST-+3",
            "-1.log",
        ] {
            assert!(parse_file_name(f).is_err(), "expected error for {f:?}");
        }
    }
}
