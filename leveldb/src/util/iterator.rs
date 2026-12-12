use crate::util::error::Result;

/// A blocking cursor over sorted entries. The cursor starts before the first entry; `reset`
/// returns it there. `advance` and `prev` report whether the cursor landed on an entry, and a
/// failed read leaves it invalid with the error held in `status`.
pub(crate) trait LdbIterator {
    /// Moves to the next entry, or to the first one from the reset position.
    fn advance(&mut self) -> bool;
    /// Moves to the previous entry. Stepping back from the first entry invalidates the cursor.
    fn prev(&mut self) -> bool;
    /// Moves to the first entry at or after `key`.
    fn seek(&mut self, key: &[u8]);
    /// Moves to the last entry.
    fn seek_to_last(&mut self);
    /// Returns to the position before the first entry.
    fn reset(&mut self);
    /// Whether the cursor is on an entry.
    fn valid(&self) -> bool;
    /// The entry under the cursor.
    fn current_entry(&self) -> Option<(&[u8], &[u8])>;
    /// The first error hit so far, which stays set until the iterator is dropped.
    fn status(&self) -> Result<()> {
        Ok(())
    }

    fn key(&self) -> Option<&[u8]> {
        Some(self.current_entry()?.0)
    }

    fn value(&self) -> Option<&[u8]> {
        Some(self.current_entry()?.1)
    }

    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        let (key, value) = self.current_entry()?;
        Some((key.into(), value.into()))
    }

    fn next(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        if self.advance() { self.current() } else { None }
    }

    #[cfg(test)]
    fn seek_to_first(&mut self) {
        self.reset();
        self.advance();
    }
}
