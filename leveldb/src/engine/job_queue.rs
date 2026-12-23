use crate::engine::work::{Job, JobKind, WorkId};

use std::collections::VecDeque;

/// Which jobs a host is willing to run now, passed to [`JobQueue::next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum JobLane {
    /// Only what requests wait for: block decodes, and the flush while
    /// [`Engine::flush_urgent`](crate::engine::Engine::flush_urgent) says writers are stalled.
    Requests,
    /// Every job: decodes first, then flushes, then compactions.
    Everything,
    /// Flushes, then compactions, never decodes. For a host that runs these on other threads and
    /// keeps decodes close to where it answers requests.
    Background,
}

/// The jobs a host holds but is not running, ordered block decodes first, then flushes, then
/// compactions.
///
/// A host that steps jobs in slices takes one with [`JobQueue::next`], steps it, and returns it
/// with [`JobQueue::resume`] if it has more to do.
#[derive(Debug, Default)]
pub struct JobQueue {
    decodes: VecDeque<(WorkId, Job)>,
    flushes: VecDeque<(WorkId, Job)>,
    compactions: VecDeque<(WorkId, Job)>,
}

impl JobQueue {
    /// An empty queue.
    #[must_use]
    pub fn new() -> JobQueue {
        JobQueue::default()
    }

    /// Queues a job the engine handed out with [`Output::Work`](crate::engine::Output::Work)
    /// behind the others of its kind.
    pub fn push(&mut self, id: WorkId, job: Job) {
        self.queue(job.kind()).push_back((id, job));
    }

    /// Puts back a job taken with [`JobQueue::next`] that has more to do, ahead of the others of
    /// its kind.
    pub fn resume(&mut self, id: WorkId, job: Job) {
        self.queue(job.kind()).push_front((id, job));
    }

    /// Drops the queued job the engine abandoned with
    /// [`Output::Abandon`](crate::engine::Output::Abandon). Returns whether it was queued.
    pub fn abandon(&mut self, id: WorkId) -> bool {
        [&mut self.decodes, &mut self.flushes, &mut self.compactions]
            .into_iter()
            .any(|queue| {
                let before = queue.len();
                queue.retain(|(queued, _)| *queued != id);
                queue.len() != before
            })
    }

    /// Takes the job to step next in `lane`, or `None` if none may run. `flush_urgent` is
    /// [`Engine::flush_urgent`](crate::engine::Engine::flush_urgent).
    pub fn next(&mut self, lane: JobLane, flush_urgent: bool) -> Option<(WorkId, Job)> {
        let kind = self.next_kind(lane, flush_urgent)?;
        self.queue(kind).pop_front()
    }

    /// Whether [`JobQueue::next`] would return a job.
    #[must_use]
    pub fn has_next(&self, lane: JobLane, flush_urgent: bool) -> bool {
        self.next_kind(lane, flush_urgent).is_some()
    }

    /// How many jobs are queued.
    #[must_use]
    pub fn len(&self) -> usize {
        self.decodes.len() + self.flushes.len() + self.compactions.len()
    }

    /// Whether no job is queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Drops every queued job.
    pub fn clear(&mut self) {
        self.decodes.clear();
        self.flushes.clear();
        self.compactions.clear();
    }

    fn next_kind(&self, lane: JobLane, flush_urgent: bool) -> Option<JobKind> {
        if lane != JobLane::Background && !self.decodes.is_empty() {
            return Some(JobKind::Decode);
        }
        if lane == JobLane::Requests && !flush_urgent {
            return None;
        }
        if !self.flushes.is_empty() {
            return Some(JobKind::Flush);
        }
        if lane != JobLane::Requests && !self.compactions.is_empty() {
            return Some(JobKind::Compaction);
        }
        None
    }

    fn queue(&mut self, kind: JobKind) -> &mut VecDeque<(WorkId, Job)> {
        match kind {
            JobKind::Decode => &mut self.decodes,
            JobKind::Flush => &mut self.flushes,
            JobKind::Compaction => &mut self.compactions,
        }
    }
}

#[cfg(test)]
mod tests;
