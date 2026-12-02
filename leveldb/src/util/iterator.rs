use crate::util::error::Result;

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
    #[cfg(test)]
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
    #[cfg(test)]
    fn seek_to_first(&mut self) {
        self.as_mut().seek_to_first();
    }
    fn status(&self) -> Result<()> {
        self.as_ref().status()
    }
}
