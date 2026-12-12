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
fn everything_runs_decodes_then_flushes_then_compactions() {
    let mut queue = queue();
    assert_eq!(drain(&mut queue, JobLane::Everything, false), [3, 4, 2, 1]);
    assert!(queue.is_empty());
}

#[test]
fn requests_lane_runs_the_flush_only_when_urgent_and_never_a_compaction() {
    let mut queue = queue();
    assert_eq!(drain(&mut queue, JobLane::Requests, false), [3, 4]);
    assert!(queue.has_next(JobLane::Requests, true));
    assert_eq!(drain(&mut queue, JobLane::Requests, true), [2]);
    assert!(!queue.has_next(JobLane::Requests, true));
    assert_eq!(queue.len(), 1);
}

#[test]
fn background_lane_runs_flushes_then_compactions_and_never_a_decode() {
    let mut queue = queue();
    assert_eq!(drain(&mut queue, JobLane::Background, false), [2, 1]);
    assert!(!queue.has_next(JobLane::Background, true));
    assert_eq!(drain(&mut queue, JobLane::Requests, false), [3, 4]);
}

#[test]
fn a_resumed_job_goes_ahead_of_its_kind() {
    let mut queue = queue();
    let (id, job) = queue.next(JobLane::Everything, false).expect("job");
    queue.resume(id, job);
    assert_eq!(drain(&mut queue, JobLane::Everything, false), [3, 4, 2, 1]);
}

#[test]
fn abandon_drops_only_the_named_job() {
    let mut queue = queue();
    assert!(queue.abandon(WorkId(2)));
    assert!(!queue.abandon(WorkId(2)));
    assert_eq!(drain(&mut queue, JobLane::Everything, false), [3, 4, 1]);
}
