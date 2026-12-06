use crate::util::error::{ErrorKind, Result, err};
use std::num::NonZeroU64;

/// The sequence number of a write. Every entry is tagged with one, and a
/// [`Snapshot`](crate::Snapshot) sees the entries up to its own.
///
/// A sequence number is at most 2<sup>56</sup> - 1.
#[repr(transparent)]
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SequenceNumber(u64);

impl SequenceNumber {
    /// The sequence number 0, before any write.
    pub const ZERO: SequenceNumber = SequenceNumber(0);
    /// The largest sequence number, 2<sup>56</sup> - 1.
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

    /// Unwraps `SequenceNumber::new(n)`.
    ///
    /// # Panics
    ///
    /// Panics if `n` is greater than [`SequenceNumber::MAX`].
    #[cfg(test)]
    #[must_use]
    pub fn of(n: u64) -> SequenceNumber {
        SequenceNumber::new(n).expect("sequence number out of range")
    }

    /// The number.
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

/// The unique number of a database file: a table, WAL, MANIFEST or temporary file.
///
/// Numbers start at 1. The MANIFEST records an absent `Option<FileNum>` as 0.
#[repr(transparent)]
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileNum(NonZeroU64);

impl FileNum {
    /// `n` as a file number, unless it is 0.
    #[must_use]
    pub const fn new(n: u64) -> Option<FileNum> {
        match NonZeroU64::new(n) {
            Some(n) => Some(FileNum(n)),
            None => None,
        }
    }

    /// Unwraps `FileNum::new(n)`.
    ///
    /// # Panics
    ///
    /// Panics if `n` is 0.
    #[cfg(test)]
    #[must_use]
    pub fn of(n: u64) -> FileNum {
        FileNum::new(n).expect("file number 0")
    }

    /// The number as the MANIFEST and file names spell it.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// The next file number.
    ///
    /// # Errors
    ///
    /// Fails with `Corruption` after `u64::MAX`.
    pub fn next(self) -> Result<FileNum> {
        match self.0.checked_add(1) {
            Some(n) => Ok(FileNum(n)),
            None => err(ErrorKind::Corruption, "file numbers exhausted"),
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
