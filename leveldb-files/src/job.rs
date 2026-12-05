use leveldb::engine::{Job, JobReport, JobStep};

/// What one [`step_job`] did.
#[derive(Debug)]
pub enum Stepped {
    /// The job has more to do: step it again.
    More,
    /// The job waits for data from storage. Send the job itself to the engine as
    /// [`JobReport::Wait`] and stop stepping it.
    Wait,
    /// A report for the engine, as [`Input::Work`](leveldb::engine::Input::Work) under the id the
    /// job came with. A [`JobReport::Done`] ends the job.
    Report(JobReport),
}

/// Steps `job` once and sorts the outcome into what a host does next.
pub fn step_job(job: &mut Job) -> Stepped {
    match job.step() {
        JobStep::More => Stepped::More,
        JobStep::Wait => Stepped::Wait,
        JobStep::Output(table) => Stepped::Report(JobReport::Output(table)),
        JobStep::ReadAhead(ahead) => Stepped::Report(JobReport::ReadAhead(ahead)),
        JobStep::Done(output) => Stepped::Report(JobReport::Done(output)),
    }
}
