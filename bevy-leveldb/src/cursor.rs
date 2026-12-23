use crate::db::LevelDb;
use crate::ticket::{Release, Releases, Ticket, TicketValue, sealed};
use leveldb::Result;
use leveldb::cursor::{Entry, IterReply, Page};
use leveldb::engine::{FromResponse, IterId, IterStep, Request, Response};

use std::fmt;

/// The identity of an iterator opened with [`LevelDb::cursor`](crate::LevelDb::cursor). Its methods
/// take the database, like [`Entries::poll`](crate::Entries::poll), and
/// [`LevelDb::close_iter`](crate::LevelDb::close_iter) releases it. Dropping it releases the iterator
/// the next time the database is driven.
///
/// An iterator takes one step at a time. Take the ticket of a step before making the next. Given
/// another database than the one that opened it, a method returns a ticket that fails with
/// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument).
#[must_use = "dropping the identity of an iterator closes it"]
pub struct Cursor {
    id: IterId,
    releases: Option<Releases>,
}

impl Cursor {
    /// The engine's id of the iterator.
    #[must_use]
    pub fn id(&self) -> IterId {
        self.id
    }

    /// Moves the iterator by `step` and returns the engine's answer: an entry for a seek, a page for
    /// [`IterStep::Next`] and [`IterStep::Prev`].
    pub fn step(&self, db: &mut LevelDb, step: IterStep) -> Ticket<IterReply> {
        self.request(db, Request::step(self.id, step))
    }

    /// Moves to the first entry and returns it.
    pub fn seek_to_first(&self, db: &mut LevelDb) -> Ticket<Option<Entry>> {
        self.request(db, Request::step(self.id, IterStep::SeekFirst))
    }

    /// Moves to the last entry and returns it.
    pub fn seek_to_last(&self, db: &mut LevelDb) -> Ticket<Option<Entry>> {
        self.request(db, Request::step(self.id, IterStep::SeekLast))
    }

    /// Moves to the first entry at or after `key` and returns it.
    pub fn seek(&self, db: &mut LevelDb, key: impl AsRef<[u8]>) -> Ticket<Option<Entry>> {
        self.request(db, Request::seek(self.id, key))
    }

    /// Moves to the next entry and returns it, or `None` past the last. Steps one entry at a time,
    /// where a [`Entries`](crate::Entries) fetches pages.
    pub fn advance(&self, db: &mut LevelDb) -> Ticket<Option<Entry>> {
        self.request(db, Request::step(self.id, IterStep::Next1))
    }

    /// Moves to the previous entry and returns it; `None` once before the first.
    pub fn prev(&self, db: &mut LevelDb) -> Ticket<Option<Entry>> {
        self.request(db, Request::step(self.id, IterStep::Prev1))
    }

    /// Moves forward over up to `max_entries` entries, or until their keys and values total
    /// `max_bytes`, and returns them. See [`IterStep::Next`].
    pub fn next_page(
        &self,
        db: &mut LevelDb,
        max_entries: usize,
        max_bytes: usize,
    ) -> Ticket<Page> {
        self.request(
            db,
            Request::step(
                self.id,
                IterStep::Next {
                    max_entries,
                    max_bytes,
                },
            ),
        )
    }

    /// Moves backward over up to `max_entries` entries, or until their keys and values total
    /// `max_bytes`, and returns them. See [`IterStep::Prev`].
    pub fn prev_page(
        &self,
        db: &mut LevelDb,
        max_entries: usize,
        max_bytes: usize,
    ) -> Ticket<Page> {
        self.request(
            db,
            Request::step(
                self.id,
                IterStep::Prev {
                    max_entries,
                    max_bytes,
                },
            ),
        )
    }

    fn request<T>(&self, db: &mut LevelDb, request: Request) -> Ticket<T> {
        if self.is_from(db.releases()) {
            db.request(request)
        } else {
            db.refuse("the cursor belongs to another database")
        }
    }

    pub(crate) fn is_from(&self, releases: &Releases) -> bool {
        self.releases.as_ref().is_some_and(|own| own.same(releases))
    }

    fn leased(id: IterId, releases: &Releases) -> Cursor {
        Cursor {
            id,
            releases: Some(releases.clone()),
        }
    }

    pub(crate) fn into_id(mut self) -> IterId {
        self.releases = None;
        self.id
    }
}

impl fmt::Debug for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Cursor").field(&self.id).finish()
    }
}

impl PartialEq for Cursor {
    fn eq(&self, other: &Cursor) -> bool {
        self.id == other.id
            && other
                .releases
                .as_ref()
                .is_some_and(|releases| self.is_from(releases))
    }
}

impl Eq for Cursor {}

impl std::hash::Hash for Cursor {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        if let Some(releases) = &self.releases {
            releases.push(Release::Request(Request::CloseIterator(self.id)));
        }
    }
}

impl sealed::Sealed for Cursor {}

impl TicketValue for Cursor {
    fn from_response(response: Response, releases: &Releases) -> Result<Self> {
        <IterId as FromResponse>::from_response(response).map(|id| Cursor::leased(id, releases))
    }
}
