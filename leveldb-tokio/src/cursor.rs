use crate::inner::Inner;
use crate::pending::Pending;
use leveldb::cursor::{Entry, IterReply, Page};
use leveldb::engine::{FromResponse, IterId, IterStep, Request};

use std::sync::Arc;

pub(crate) fn open_cursor(inner: &Arc<Inner>, request: Request) -> Pending<Cursor> {
    let owner = inner.clone();
    match inner.answer(request) {
        Ok(answer) => Pending::single(answer, move |response| {
            IterId::from_response(response).map(|id| Cursor { inner: owner, id })
        }),
        Err(e) => Pending::failed(e),
    }
}

/// A seekable cursor over the entries of a database, in key order.
///
/// Each movement resolves to the entry it lands on, or `None` if there is none. The cursor sees
/// the data as of its creation, or of its snapshot.
///
/// Each single-entry movement is a round trip. Use [`next_page`](Cursor::next_page) and
/// [`prev_page`](Cursor::prev_page) to move over many entries at once, or [`Db::range`](crate::Db::range),
/// [`Db::prefix`](crate::Db::prefix) and [`Db::iter`](crate::Db::iter) to stream.
///
/// After a movement fails, every later movement fails with the same error.
///
/// Movements run in the order they were started. A dropped movement still runs.
pub struct Cursor {
    inner: Arc<Inner>,
    id: IterId,
}

impl std::fmt::Debug for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cursor")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Cursor {
    /// The engine's id of the iterator.
    #[must_use]
    pub fn id(&self) -> IterId {
        self.id
    }

    /// Moves the iterator by `step` and returns the engine's answer: an entry for a seek, a page for
    /// [`IterStep::Next`] and [`IterStep::Prev`].
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn step(&self, step: IterStep) -> Pending<IterReply> {
        self.call(step)
    }

    fn call<T: FromResponse + 'static>(&self, step: IterStep) -> Pending<T> {
        self.inner.call(Request::step(self.id, step))
    }

    /// Moves to the first entry and returns it.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn seek_to_first(&self) -> Pending<Option<Entry>> {
        self.call(IterStep::SeekFirst)
    }

    /// Moves to the last entry and returns it.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn seek_to_last(&self) -> Pending<Option<Entry>> {
        self.call(IterStep::SeekLast)
    }

    /// Moves to the first entry at or after `key` and returns it.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn seek(&self, key: impl AsRef<[u8]>) -> Pending<Option<Entry>> {
        self.inner.call(Request::seek(self.id, key))
    }

    /// Moves to the next entry and returns it; `None` once past the last.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn advance(&self) -> Pending<Option<Entry>> {
        self.call(IterStep::Next1)
    }

    /// Moves forward over up to `max_entries` entries, or until their keys and values total
    /// `max_bytes`, and returns them. The cursor then points at the last one.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn next_page(&self, max_entries: usize, max_bytes: usize) -> Pending<Page> {
        self.call(IterStep::Next {
            max_entries,
            max_bytes,
        })
    }

    /// Moves to the previous entry and returns it; `None` once before the first.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn prev(&self) -> Pending<Option<Entry>> {
        self.call(IterStep::Prev1)
    }

    /// Moves backward over up to `max_entries` entries, or until their keys and values total
    /// `max_bytes`, and returns them. The cursor then points at the last one.
    ///
    /// # Errors
    ///
    /// Fails if a block the step needs cannot be read or is corrupt.
    pub fn prev_page(&self, max_entries: usize, max_bytes: usize) -> Pending<Page> {
        self.call(IterStep::Prev {
            max_entries,
            max_bytes,
        })
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        self.inner.fire(Request::CloseIterator(self.id));
    }
}
