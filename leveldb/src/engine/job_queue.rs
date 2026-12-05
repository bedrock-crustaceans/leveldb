use crate::engine::work::{Job, JobKind, WorkId};

use std::collections::VecDeque;

/// Which jobs a host is willing to run at the moment, given to [`JobQueue::next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobLane {
    /// Only what requests are waiting for: block decodes, and the flush while
    /// [`Engine::flush_urgent`](crate::engine::Engine::flush_urgent) says writers are about to
    /// stall.
    Requests,
    /// Every job: decodes first, then flushes, then compactions.
    Everything,
    /// The background work: flushes, then compactions, never a decode. For a host that hands
    /// these to other threads and keeps decodes, which requests wait for, where it answers them.
    Background,
}

/// The jobs a host holds but is not running, in the order it should step them: block decodes,
/// which requests are parked on, then flushes, which writers wait for, then compactions. A host
/// that steps jobs a slice at a time takes one with [`JobQueue::next`], steps it, and gives it
/// back with [`JobQueue::resume`] if it has more to do, so it stays at the front of its kind.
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
mod tests {
    use super::*;

    fn queue() -> JobQueue {
        let mut queue = JobQueue::new();
        queue.push(WorkId(1), Job::spent(JobKind::Compaction));
        queue.push(WorkId(2), Job::spent(JobKind::Flush));
        queue.push(WorkId(3), Job::spent(JobKind::Decode));
        queue.push(WorkId(4), Job::spent(JobKind::Decode));
        queue
    }

    fn drain(queue: &mut JobQueue, lane: JobLane, flush_urgent: bool) -> Vec<u64> {
        std::iter::from_fn(|| queue.next(lane, flush_urgent).map(|(id, _)| id.0)).collect()
    }

    #[test]
    fn test_everything_runs_decodes_then_flushes_then_compactions() {
        let mut queue = queue();
        assert_eq!(drain(&mut queue, JobLane::Everything, false), [3, 4, 2, 1]);
        assert!(queue.is_empty());
    }

    #[test]
    fn test_requests_lane_runs_the_flush_only_when_urgent_and_never_a_compaction() {
        let mut queue = queue();
        assert_eq!(drain(&mut queue, JobLane::Requests, false), [3, 4]);
        assert!(queue.has_next(JobLane::Requests, true));
        assert_eq!(drain(&mut queue, JobLane::Requests, true), [2]);
        assert!(!queue.has_next(JobLane::Requests, true));
        assert_eq!(queue.len(), 1);
    }

    #[test]
    fn test_background_lane_runs_flushes_then_compactions_and_never_a_decode() {
        let mut queue = queue();
        assert_eq!(drain(&mut queue, JobLane::Background, false), [2, 1]);
        assert!(!queue.has_next(JobLane::Background, true));
        assert_eq!(drain(&mut queue, JobLane::Requests, false), [3, 4]);
    }

    #[test]
    fn test_a_resumed_job_goes_ahead_of_its_kind() {
        let mut queue = queue();
        let (id, job) = queue.next(JobLane::Everything, false).expect("job");
        queue.resume(id, job);
        assert_eq!(drain(&mut queue, JobLane::Everything, false), [3, 4, 2, 1]);
    }

    #[test]
    fn test_abandon_drops_only_the_named_job() {
        let mut queue = queue();
        assert!(queue.abandon(WorkId(2)));
        assert!(!queue.abandon(WorkId(2)));
        assert_eq!(drain(&mut queue, JobLane::Everything, false), [3, 4, 1]);
    }
}
