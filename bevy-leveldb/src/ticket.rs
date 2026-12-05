use crossbeam_queue::SegQueue;
use leveldb::engine::{FromResponse, IterId, OpId, Request, Response};
use leveldb::{Result, SequenceNumber};

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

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
/// with the `iter_*` methods and release it with [`LevelDb::close_iter`](crate::LevelDb::close_iter).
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
    pub(crate) taken: AtomicBool,
    marker: PhantomData<fn() -> T>,
}

impl<T> Ticket<T> {
    pub(crate) fn new(kind: Kind, releases: &Releases) -> Ticket<T> {
        Ticket {
            kind,
            releases: releases.clone(),
            taken: AtomicBool::new(false),
            marker: PhantomData,
        }
    }

    pub(crate) fn is_from(&self, releases: &Releases) -> bool {
        self.releases.same(releases)
    }

    pub(crate) fn mark_taken(&self) {
        self.taken.store(true, Ordering::Relaxed);
    }
}

impl<T> Drop for Ticket<T> {
    fn drop(&mut self) {
        if self.taken.load(Ordering::Relaxed) {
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
