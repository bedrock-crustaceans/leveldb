use crate::engine::{OpId, Request, Response};
use crate::util::error::Result;

use rustc_hash::FxHashMap;

impl Response {
    /// The request that releases what this answer holds: closing a new iterator or releasing a new
    /// snapshot.
    #[must_use]
    pub fn release(&self) -> Option<Request> {
        match self {
            Response::Iterator(id) => Some(Request::CloseIterator(*id)),
            Response::Snapshot(snapshot) => Some(Request::ReleaseSnapshot(*snapshot)),
            _ => None,
        }
    }
}

/// Where [`Ops::route`] sends an answer.
#[derive(Debug)]
pub enum Routed<P> {
    /// To the caller waiting with this payload.
    Deliver(P, Result<Response>),
    /// Nobody waits for it and it holds an iterator or snapshot. Submit this request to release it.
    Release(Request),
    /// Nobody waits for it and it holds nothing.
    Dropped,
}

struct Op<P> {
    waiter: Option<P>,
    cancellable: bool,
}

/// A host's table of submitted requests.
///
/// It numbers requests, keeps a payload (such as a reply channel) for each one a caller waits on,
/// and decides what happens to answers whose caller went away.
pub struct Ops<P> {
    pending: FxHashMap<OpId, Op<P>>,
    next: u64,
}

impl<P> std::fmt::Debug for Ops<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ops")
            .field("pending", &self.pending.len())
            .field("next", &self.next)
            .finish()
    }
}

impl<P> Default for Ops<P> {
    fn default() -> Ops<P> {
        Ops::new()
    }
}

impl<P> Ops<P> {
    /// An empty table whose first id is `OpId(0)`.
    #[must_use]
    pub fn new() -> Ops<P> {
        Ops {
            pending: FxHashMap::default(),
            next: 0,
        }
    }

    /// Numbers `request`, whose answer goes to `waiter`.
    pub fn track(&mut self, request: &Request, waiter: P) -> OpId {
        let op = self.untracked();
        self.pending.insert(
            op,
            Op {
                waiter: Some(waiter),
                cancellable: request.is_cancellable(),
            },
        );
        op
    }

    /// Registers `request` under the id `op` the caller picked, whose answer goes to `waiter`.
    /// Use it instead of [`track`](Ops::track) when ids come from somewhere shared, and keep
    /// them unique among pending requests.
    pub fn track_as(&mut self, op: OpId, request: &Request, waiter: P) {
        self.pending.insert(
            op,
            Op {
                waiter: Some(waiter),
                cancellable: request.is_cancellable(),
            },
        );
    }

    /// Numbers a request nobody waits for; its answer is [`Routed::Dropped`].
    pub fn untracked(&mut self) -> OpId {
        let op = OpId(self.next);
        self.next += 1;
        op
    }

    /// Forgets the waiter of `op`, whose caller went away. Returns its payload and, if the request
    /// is pending and cancellable, the [`Request::Cancel`] to submit. The answer is released
    /// instead of delivered.
    pub fn abandon(&mut self, op: OpId) -> (Option<P>, Option<Request>) {
        let Some(entry) = self.pending.get_mut(&op) else {
            return (None, None);
        };
        let waiter = entry.waiter.take();
        let cancel = (waiter.is_some() && entry.cancellable).then_some(Request::Cancel(op));
        (waiter, cancel)
    }

    /// Takes the answer to `op` out of the table.
    pub fn route(&mut self, op: OpId, result: Result<Response>) -> Routed<P> {
        match self.pending.remove(&op).and_then(|entry| entry.waiter) {
            Some(waiter) => Routed::Deliver(waiter, result),
            None => match result.as_ref().ok().and_then(Response::release) {
                Some(release) => Routed::Release(release),
                None => Routed::Dropped,
            },
        }
    }

    /// The requests that have no answer yet, in no particular order.
    ///
    /// An engine that panicked under [`handle_caught`](crate::engine::Engine::handle_caught)
    /// leaves its requests here once it has no more outputs and I/O.
    #[must_use]
    pub fn unanswered(&self) -> Vec<OpId> {
        self.pending.keys().copied().collect()
    }

    /// Whether no tracked request is pending.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
}

#[cfg(test)]
mod tests;
