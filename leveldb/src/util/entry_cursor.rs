use crate::util::error::Result;

/// The read side every cursor over sorted entries shares. A cursor starts before its first
/// entry, [`rewind`](EntryCursor::rewind) returns it there, and a failed read leaves it
/// invalid with the error held in [`failure`](EntryCursor::failure).
pub(crate) trait EntryCursor {
    /// Whether the cursor is on an entry.
    fn is_valid(&self) -> bool;
    /// The entry under the cursor.
    fn entry(&self) -> Option<(&[u8], &[u8])>;
    /// Returns to the position before the first entry.
    fn rewind(&mut self);
    /// The first error hit so far, which stays set until the cursor is dropped.
    fn failure(&self) -> Result<()> {
        Ok(())
    }

    fn key(&self) -> Option<&[u8]> {
        Some(self.entry()?.0)
    }

    fn value(&self) -> Option<&[u8]> {
        Some(self.entry()?.1)
    }

    #[cfg(test)]
    fn entry_to_vecs(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        let (key, value) = self.entry()?;
        Some((key.into(), value.into()))
    }
}

/// A cursor that moves in one call. Every [`PollCursor`](crate::util::poll_cursor::PollCursor)
/// is one by answering its own needs on the spot.
pub(crate) trait BlockingCursor: EntryCursor {
    /// Moves to the next entry, or to the first one from the rewound position.
    fn step_forward(&mut self) -> bool;
    /// Moves to the previous entry. Stepping back from the first entry invalidates the cursor.
    fn step_back(&mut self) -> bool;
    /// Moves to the first entry at or after `key`.
    fn seek_ge(&mut self, key: &[u8]);
    /// Moves to the last entry.
    fn seek_last(&mut self);

    #[cfg(test)]
    fn next_entry(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        if self.step_forward() {
            self.entry_to_vecs()
        } else {
            None
        }
    }

    #[cfg(test)]
    fn seek_first(&mut self) {
        self.rewind();
        self.step_forward();
    }
}
