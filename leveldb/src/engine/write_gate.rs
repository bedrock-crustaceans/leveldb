use crate::engine::core::{OpId, Request};
use crate::engine::op_queue::OpQueue;
use crate::options::Options;

use rustc_hash::FxHashMap;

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
    enabled: bool,
    bytes: usize,
    writes: FxHashMap<OpId, usize>,
    held: OpQueue<(Request, T)>,
}

impl<T> WriteGate<T> {
    /// A gate with the limit of a database opened with `options`, set by
    /// [`Options::max_queued_write_bytes`].
    #[must_use]
    pub fn new(options: &Options) -> WriteGate<T> {
        WriteGate {
            limit: options.max_queued_write_bytes,
            enabled: true,
            bytes: 0,
            writes: FxHashMap::default(),
            held: OpQueue::default(),
        }
    }

    /// Turns holding on or off. While it is off a write is admitted even over the limit, except
    /// behind requests that are still held. Those are released within the limit as before.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// Offers a request. Returns it if the host may feed it to the engine now, or keeps it until a
    /// [`release`](WriteGate::release) hands it back.
    pub fn submit(&mut self, op: OpId, request: Request, payload: T) -> Option<Admitted<T>> {
        let over = matches!(request, Request::Write { .. }) && self.enabled && self.full();
        if !self.held.is_empty() || over {
            self.held.push(op, (request, payload));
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
        if !self.can_release() {
            return None;
        }
        let (op, (request, payload)) = self.held.pop()?;
        Some(self.admit(op, request, payload))
    }

    /// Takes the next held request without admitting it, for a host that stops and has to answer
    /// the held requests itself.
    pub fn take_held(&mut self) -> Option<Admitted<T>> {
        let (op, (request, payload)) = self.held.pop()?;
        Some((op, request, payload))
    }

    /// Whether [`release`](WriteGate::release) would hand a request back.
    #[must_use]
    pub fn can_release(&self) -> bool {
        self.held
            .front()
            .is_some_and(|(front, _)| !matches!(front, Request::Write { .. }) || !self.full())
    }

    /// Drops the held request `op`, if it is held. Returns whether it was.
    pub fn cancel(&mut self, op: OpId) -> bool {
        self.held.remove(op).is_some()
    }

    /// Whether nothing is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    fn full(&self) -> bool {
        self.bytes > self.limit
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
mod tests;
