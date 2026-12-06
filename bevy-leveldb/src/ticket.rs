use crate::db::LevelDb;
use crossbeam_queue::SegQueue;
use leveldb::cursor::{Entry, IterReply, Page};
use leveldb::engine::{FromResponse, IterId, IterStep, OpId, Request, Response};
use leveldb::{Result, SequenceNumber};

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

#[doc(hidden)]
pub enum Release {
    Op(OpId),
    Request(Request),
}

#[derive(Clone, Default)]
#[doc(hidden)]
pub struct Releases(Arc<SegQueue<Release>>);

impl fmt::Debug for Releases {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Releases")
            .field("queued", &self.0.len())
            .finish()
    }
}

impl Releases {
    pub(crate) fn push(&self, item: Release) {
        self.0.push(item);
    }

    pub(crate) fn pop(&self) -> Option<Release> {
        self.0.pop()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn same(&self, other: &Releases) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

mod sealed {
    pub trait Sealed {}
}

/// A type a request resolves to. It is implemented for the results of [`LevelDb`](crate::LevelDb)
/// requests only.
pub trait TicketValue: sealed::Sealed + Sized {
    #[doc(hidden)]
    fn from_response(response: Response, releases: &Releases) -> Result<Self>;

    #[doc(hidden)]
    fn from_responses(responses: Vec<Result<Response>>, releases: &Releases) -> Result<Self>;
}

impl<T: FromResponse> sealed::Sealed for T {}

impl<T: FromResponse> TicketValue for T {
    fn from_response(response: Response, _: &Releases) -> Result<Self> {
        <T as FromResponse>::from_response(response)
    }

    fn from_responses(responses: Vec<Result<Response>>, _: &Releases) -> Result<Self> {
        <T as FromResponse>::from_responses(responses)
    }
}

struct Lease {
    snapshot: leveldb::Snapshot,
    releases: Releases,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.releases
            .push(Release::Request(Request::ReleaseSnapshot(self.snapshot)));
    }
}

/// A snapshot of the database. It gives itself back to the [`LevelDb`](crate::LevelDb) when the
/// last clone is dropped, which submits [`Request::ReleaseSnapshot`](leveldb::engine::Request)
/// the next time the database is driven.
#[derive(Clone)]
pub struct Snapshot {
    lease: Arc<Lease>,
}

impl Snapshot {
    pub(crate) fn engine(&self) -> leveldb::Snapshot {
        self.lease.snapshot
    }

    /// The sequence number of the last write the snapshot sees.
    #[must_use]
    pub fn sequence(&self) -> SequenceNumber {
        self.lease.snapshot.sequence()
    }
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("sequence", &self.sequence())
            .finish()
    }
}

impl sealed::Sealed for Snapshot {}

impl TicketValue for Snapshot {
    fn from_response(response: Response, releases: &Releases) -> Result<Self> {
        <leveldb::Snapshot as FromResponse>::from_response(response)
            .map(|snapshot| Snapshot::leased(snapshot, releases))
    }

    fn from_responses(responses: Vec<Result<Response>>, releases: &Releases) -> Result<Self> {
        <leveldb::Snapshot as FromResponse>::from_responses(responses)
            .map(|snapshot| Snapshot::leased(snapshot, releases))
    }
}

impl Snapshot {
    fn leased(snapshot: leveldb::Snapshot, releases: &Releases) -> Snapshot {
        Snapshot {
            lease: Arc::new(Lease {
                snapshot,
                releases: releases.clone(),
            }),
        }
    }
}

/// The identity of an iterator opened with [`LevelDb::cursor`](crate::LevelDb::cursor). Move it
/// with its own methods, which take the database like [`PagedScan::poll`](crate::PagedScan::poll)
/// does, and release it with [`LevelDb::close_iter`](crate::LevelDb::close_iter).
///
/// An iterator takes one step at a time: take the ticket of a step before making the next.
///
/// Dropping it releases the iterator the next time the database is driven.
#[must_use = "dropping the identity of an iterator closes it"]
pub struct DbIterId {
    id: IterId,
    releases: Option<Releases>,
}

impl DbIterId {
    /// The engine's id of the iterator.
    #[must_use]
    pub fn id(&self) -> IterId {
        self.id
    }

    /// Moves the iterator by `step` and returns what the engine answers: an entry for a seek, a
    /// page for [`IterStep::Next`] and [`IterStep::Prev`].
    pub fn step(&self, db: &mut LevelDb, step: IterStep) -> Ticket<IterReply> {
        db.request(Request::step(self.id, step))
    }

    /// Moves to the first entry and returns it.
    pub fn seek_to_first(&self, db: &mut LevelDb) -> Ticket<Option<Entry>> {
        db.request(Request::step(self.id, IterStep::SeekFirst))
    }

    /// Moves to the last entry and returns it.
    pub fn seek_to_last(&self, db: &mut LevelDb) -> Ticket<Option<Entry>> {
        db.request(Request::step(self.id, IterStep::SeekLast))
    }

    /// Moves to the first entry at or after `key` and returns it.
    pub fn seek(&self, db: &mut LevelDb, key: &[u8]) -> Ticket<Option<Entry>> {
        db.request(Request::seek(self.id, key))
    }

    /// Moves to the next entry and returns it; `None` once past the last. This steps the engine
    /// one entry at a time: a [`PagedScan`](crate::PagedScan) fetches pages.
    pub fn advance(&self, db: &mut LevelDb) -> Ticket<Option<Entry>> {
        db.request(Request::step(self.id, IterStep::Next1))
    }

    /// Moves to the previous entry and returns it; `None` once before the first.
    pub fn prev(&self, db: &mut LevelDb) -> Ticket<Option<Entry>> {
        db.request(Request::step(self.id, IterStep::Prev1))
    }

    /// Moves forward over up to `max_entries` entries, or until their keys and values total
    /// `max_bytes`, and returns them. See [`IterStep::Next`].
    pub fn next_page(
        &self,
        db: &mut LevelDb,
        max_entries: usize,
        max_bytes: usize,
    ) -> Ticket<Page> {
        db.request(Request::step(
            self.id,
            IterStep::Next {
                max_entries,
                max_bytes,
            },
        ))
    }

    /// Moves backward over up to `max_entries` entries, or until their keys and values total
    /// `max_bytes`, and returns them. See [`IterStep::Prev`].
    pub fn prev_page(
        &self,
        db: &mut LevelDb,
        max_entries: usize,
        max_bytes: usize,
    ) -> Ticket<Page> {
        db.request(Request::step(
            self.id,
            IterStep::Prev {
                max_entries,
                max_bytes,
            },
        ))
    }

    fn leased(id: IterId, releases: &Releases) -> DbIterId {
        DbIterId {
            id,
            releases: Some(releases.clone()),
        }
    }

    pub(crate) fn into_id(mut self) -> IterId {
        self.releases = None;
        self.id
    }
}

impl fmt::Debug for DbIterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("DbIterId").field(&self.id).finish()
    }
}

impl PartialEq for DbIterId {
    fn eq(&self, other: &DbIterId) -> bool {
        self.id == other.id
    }
}

impl Eq for DbIterId {}

impl std::hash::Hash for DbIterId {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl Drop for DbIterId {
    fn drop(&mut self) {
        if let Some(releases) = &self.releases {
            releases.push(Release::Request(Request::CloseIterator(self.id)));
        }
    }
}

impl sealed::Sealed for DbIterId {}

impl TicketValue for DbIterId {
    fn from_response(response: Response, releases: &Releases) -> Result<Self> {
        <IterId as FromResponse>::from_response(response).map(|id| DbIterId::leased(id, releases))
    }

    fn from_responses(responses: Vec<Result<Response>>, releases: &Releases) -> Result<Self> {
        <IterId as FromResponse>::from_responses(responses).map(|id| DbIterId::leased(id, releases))
    }
}

pub(crate) enum Kind {
    One(OpId),
    Many(Box<[OpId]>),
}

/// The claim on the result of a request made on a [`LevelDb`](crate::LevelDb).
///
/// A write runs even if its ticket is dropped, but dropping the ticket gives up its result: the
/// result is released the next time the database is driven, and a read that is still waiting is
/// cancelled with [`Request::Cancel`](leveldb::engine::Request). An iterator or snapshot that a
/// dropped ticket would have opened is released.
#[must_use = "dropping a ticket gives up the result of a request and cancels a read that is still waiting"]
pub struct Ticket<T> {
    pub(crate) kind: Kind,
    releases: Releases,
    taken: bool,
    marker: PhantomData<fn() -> T>,
}

impl<T> Ticket<T> {
    pub(crate) fn new(kind: Kind, releases: &Releases) -> Ticket<T> {
        Ticket {
            kind,
            releases: releases.clone(),
            taken: false,
            marker: PhantomData,
        }
    }

    pub(crate) fn is_from(&self, releases: &Releases) -> bool {
        self.releases.same(releases)
    }

    pub(crate) fn mark_taken(&mut self) {
        self.taken = true;
    }
}

impl<T> Drop for Ticket<T> {
    fn drop(&mut self) {
        if self.taken {
            return;
        }
        match &self.kind {
            Kind::One(op) => self.releases.push(Release::Op(*op)),
            Kind::Many(ops) => {
                for op in ops {
                    self.releases.push(Release::Op(*op));
                }
            }
        }
    }
}

impl<T> fmt::Debug for Ticket<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            Kind::One(op) => f.debug_tuple("Ticket").field(&op.0).finish(),
            Kind::Many(ops) => f
                .debug_tuple("Ticket")
                .field(&ops.iter().map(|op| op.0).collect::<Vec<_>>())
                .finish(),
        }
    }
}
