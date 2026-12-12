use crossbeam_queue::SegQueue;
use leveldb::Result;
use leveldb::engine::{FromResponse, OpId, Request, Response};

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

pub(crate) enum Release {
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

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// A type a request resolves to. Implemented for the results of [`LevelDb`](crate::LevelDb) requests
/// only.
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

pub(crate) enum Kind {
    One(OpId),
    Many(Box<[OpId]>),
}

/// The claim on the result of a request made on a [`LevelDb`](crate::LevelDb).
///
/// A write runs even if its ticket is dropped, but the result is released the next time the database
/// is driven. A read still waiting is cancelled with [`Request::Cancel`](leveldb::engine::Request).
/// An iterator or snapshot that the dropped ticket would have opened is released.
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
