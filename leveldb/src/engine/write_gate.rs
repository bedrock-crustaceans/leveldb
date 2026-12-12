use crate::engine::core::{OpId, Request};

use rustc_hash::FxHashMap;
use std::collections::VecDeque;

/// A request let through a [`WriteGate`], with the payload it was submitted with.
pub type Admitted<T> = (OpId, Request, T);

/// Holds writes back while too many bytes of writes are in flight, so a host can make callers wait
/// where the engine would answer [`ErrorKind::Busy`](crate::ErrorKind::Busy).
///
/// The gate counts the bytes of every admitted write until the host reports its answer with
/// [`complete`](WriteGate::complete). A write is admitted while the count is at most the limit,
/// the same rule the engine applies to its own queue, so the engine never refuses an admitted
/// write. Behind a held write every request is held too, keeping the order callers submitted in.
///
/// `T` is whatever the host keeps with a request, such as the channel to answer it on. The gate
/// does no IO and holds no locks; the host calls it from the one place that feeds the engine.
#[derive(Debug)]
pub struct WriteGate<T> {
    limit: usize,
    bytes: usize,
    writes: FxHashMap<OpId, usize>,
    held: VecDeque<Admitted<T>>,
}

impl<T> WriteGate<T> {
    /// A gate that admits writes while at most `limit` bytes of them are in flight. Pass
    /// [`Options::max_queued_write_bytes_limit`](crate::Options::max_queued_write_bytes_limit).
    #[must_use]
    pub fn new(limit: usize) -> WriteGate<T> {
        WriteGate {
            limit,
            bytes: 0,
            writes: FxHashMap::default(),
            held: VecDeque::new(),
        }
    }

    /// Changes the limit. Call [`release`](WriteGate::release) afterwards if it was raised.
    pub fn set_limit(&mut self, limit: usize) {
        self.limit = limit;
    }

    /// Offers a request. Returns it if the host may feed it to the engine now, or keeps it until a
    /// [`release`](WriteGate::release) hands it back.
    pub fn submit(&mut self, op: OpId, request: Request, payload: T) -> Option<Admitted<T>> {
        let over = matches!(request, Request::Write { .. }) && !self.admissible();
        if !self.held.is_empty() || over {
            self.held.push_back((op, request, payload));
            return None;
        }
        Some(self.admit(op, request, payload))
    }

    /// Reports that the engine answered `op`, freeing the bytes of a write.
    pub fn complete(&mut self, op: OpId) {
        if let Some(bytes) = self.writes.remove(&op) {
            self.bytes = self.bytes.saturating_sub(bytes);
        }
    }

    /// Takes the next held request that may go now, if any. Call it until it returns `None` after
    /// every [`complete`](WriteGate::complete).
    pub fn release(&mut self) -> Option<Admitted<T>> {
        let front = self.held.front()?;
        if matches!(front.1, Request::Write { .. }) && !self.admissible() {
            return None;
        }
        let (op, request, payload) = self.held.pop_front()?;
        Some(self.admit(op, request, payload))
    }

    /// Drops the held request `op`, if it is held. Returns whether it was.
    pub fn cancel(&mut self, op: OpId) -> bool {
        let before = self.held.len();
        self.held.retain(|(held, _, _)| *held != op);
        self.held.len() != before
    }

    /// Whether nothing is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    fn admissible(&self) -> bool {
        self.bytes <= self.limit
    }

    fn admit(&mut self, op: OpId, request: Request, payload: T) -> Admitted<T> {
        if let Request::Write { batch, .. } = &request {
            let bytes = batch.approximate_size();
            self.bytes = self.bytes.saturating_add(bytes);
            self.writes.insert(op, bytes);
        }
        (op, request, payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::write_batch::WriteBatch;

    fn write(size: usize) -> Request {
        let mut batch = WriteBatch::new();
        batch.put(b"k", &vec![0; size]);
        Request::Write { batch, sync: false }
    }

    fn get() -> Request {
        Request::get(b"k", None, crate::ReadOptions::default())
    }

    #[test]
    fn a_write_over_the_limit_waits_for_an_answer_and_keeps_requests_behind_it_in_order() {
        let mut gate = WriteGate::new(10);
        assert!(gate.submit(OpId(1), write(100), 'a').is_some());
        assert!(gate.submit(OpId(2), write(1), 'b').is_none());
        assert!(gate.submit(OpId(3), get(), 'c').is_none());
        assert!(gate.release().is_none());
        gate.complete(OpId(1));
        assert_eq!(
            gate.release().map(|(op, _, p)| (op, p)),
            Some((OpId(2), 'b'))
        );
        assert_eq!(
            gate.release().map(|(op, _, p)| (op, p)),
            Some((OpId(3), 'c'))
        );
        assert!(gate.release().is_none());
        assert!(gate.is_empty());
    }

    #[test]
    fn reads_pass_while_nothing_is_held() {
        let mut gate = WriteGate::new(0);
        assert!(gate.submit(OpId(1), write(1), ()).is_some());
        assert!(gate.submit(OpId(2), get(), ()).is_some());
    }

    #[test]
    fn a_held_request_can_be_cancelled_and_the_limit_raised() {
        let mut gate = WriteGate::new(0);
        assert!(gate.submit(OpId(1), write(5), ()).is_some());
        assert!(gate.submit(OpId(2), write(5), ()).is_none());
        assert!(gate.submit(OpId(3), write(5), ()).is_none());
        assert!(gate.cancel(OpId(2)));
        assert!(!gate.cancel(OpId(2)));
        gate.set_limit(usize::MAX);
        assert_eq!(gate.release().map(|(op, _, ())| op), Some(OpId(3)));
    }
}
