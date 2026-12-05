use crate::engine::core::{Core, Engine, State};
use crate::versions::level::Level;

/// Why the database needs its background work to progress soon, from [`Engine::needs_progress`].
/// Variants are listed from the most to the least severe, and the engine reports the first that
/// holds.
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
        let l0_files = self.versions.current().files[Level::ZERO].len();
        if l0_files >= self.opt.l0_stop_writes_trigger {
            Some(Urgency::LevelZeroStop)
        } else if self.memtables.immutable().is_some() {
            Some(Urgency::MemtableWaiting)
        } else if self.write.delay_until.is_some() {
            Some(Urgency::WritersDelayed)
        } else if l0_files >= self.opt.l0_slowdown_writes_trigger {
            Some(Urgency::LevelZeroSlowdown)
        } else if self.write_queue_full() {
            Some(Urgency::WriteQueueFull)
        } else {
            None
        }
    }
}

impl Engine {
    /// Why the engine wants background work to run soon, or `None` if nothing is pressing. Call
    /// it after driving the engine to decide how much time to give the next slice.
    #[must_use]
    pub fn needs_progress(&self) -> Option<Urgency> {
        match &self.state {
            State::Ready(core) if core.failed.is_none() => core.urgency(),
            _ => None,
        }
    }

    /// Whether a [`Request::Write`](crate::engine::Request::Write) submitted now would be accepted
    /// rather than fail with [`ErrorKind::Busy`](crate::ErrorKind::Busy). It is `true` while the
    /// engine is still opening, and `false` once it has failed or closed.
    #[must_use]
    pub fn can_write(&self) -> bool {
        match &self.state {
            State::Ready(core) => core.failed.is_none() && !core.write_queue_full(),
            State::Opening(_) => true,
            State::Failed(_) | State::Closed => false,
        }
    }

    /// Whether the flush job should run ahead of everything else: writes are queued behind a full
    /// memtable while a frozen one waits to be written.
    #[must_use]
    pub fn flush_urgent(&self) -> bool {
        match &self.state {
            State::Ready(core) => {
                core.failed.is_none()
                    && core.memtables.immutable().is_some()
                    && core.memtables.active.approx_mem_usage() >= core.buffer_size
                    && !core.write.queue.is_empty()
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests;
