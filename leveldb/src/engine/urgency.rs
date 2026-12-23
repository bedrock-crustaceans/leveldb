use crate::engine::core::Core;
#[cfg(doc)]
use crate::engine::machine::Status;
use crate::engine::machine::{Engine, State};

/// Why the database needs background work soon, from [`Engine::needs_progress`].
///
/// Variants run from most to least severe. The engine reports the first that holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Urgency {
    /// Level 0 holds as many files as it takes to stop writers until a compaction runs.
    LevelZeroStop,
    /// A frozen memtable waits to be written to a table, and the active one may fill meanwhile.
    MemtableWaiting,
    /// Writers are being delayed, waiting for the delay to elapse.
    WritersDelayed,
    /// Level 0 holds as many files as it takes to slow writers down.
    LevelZeroSlowdown,
    /// The writes queued and not yet applied hold more bytes than
    /// [`Options::max_queued_write_bytes`](crate::Options::max_queued_write_bytes).
    WriteQueueFull,
}

impl Core {
    pub(super) fn write_queue_full(&self) -> bool {
        self.write.queued_bytes > self.opt.max_queued_write_bytes
    }

    pub(super) fn urgency(&self) -> Option<Urgency> {
        if self.l0_stopped() {
            Some(Urgency::LevelZeroStop)
        } else if self.memtables.immutable().is_some() {
            Some(Urgency::MemtableWaiting)
        } else if self.write.delay_until.is_some() {
            Some(Urgency::WritersDelayed)
        } else if self.l0_slowed() {
            Some(Urgency::LevelZeroSlowdown)
        } else if self.write_queue_full() {
            Some(Urgency::WriteQueueFull)
        } else {
            None
        }
    }
}

impl Engine {
    /// Why the engine wants background work to run soon, or `None` if nothing is pressing. Call it
    /// after driving the engine to decide how much time to give the next slice.
    #[must_use]
    pub fn needs_progress(&self) -> Option<Urgency> {
        match &self.state {
            State::Ready(core) if core.failed.is_none() => core.urgency(),
            _ => None,
        }
    }

    /// Whether a [`Request::Write`](crate::engine::Request::Write) submitted now would be accepted
    /// instead of failing with [`ErrorKind::Busy`](crate::ErrorKind::Busy). Writes made while the
    /// database opens are queued up to the same limit.
    ///
    /// `false` passes once queued writes are applied, except on a [`Status::Degraded`] or
    /// [`Status::Failed`] engine and a closed one, which never accept a write again.
    #[must_use]
    pub fn can_write(&self) -> bool {
        match &self.state {
            State::Ready(core) => {
                core.failed.is_none() && !core.write_queue_full() && !self.backlog_full()
            }
            State::Opening(_) => !self.backlog_full(),
            State::Failed(_) | State::Closed => false,
        }
    }

    /// Whether the flush job should run ahead of everything else: writes are queued behind a full
    /// memtable while a frozen one waits to be written.
    #[must_use]
    pub fn flush_urgent(&self) -> bool {
        match &self.state {
            State::Ready(core) => {
                core.failed.is_none() && core.memtable_full() && !core.write.queue.is_empty()
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests;
