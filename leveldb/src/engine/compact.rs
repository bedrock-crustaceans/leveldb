use crate::engine::Time;
use crate::engine::core::{Background, Core, Outbox, Output, Waiting};
use crate::engine::io::{FileScript, IoDone, IoRequest, IoResult};
use crate::engine::manifest::Committer;
use crate::engine::needs::{Awaited, Waiter};
use crate::engine::sansio::{Need, Supplied, mismatch};
use crate::engine::work::{
    Job, JobData, JobOutput, JobRead, JobReport, ReadAhead, TableFile, TableOutput, UserKeyRange,
    WorkId,
};
use crate::options::{Options, ReadOptions};
use crate::util::cmp::Comparator;
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::key_types::{UserKey, UserKeyBuf};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::Staged;
use crate::versions::compaction::Compaction;
use crate::versions::edit::VersionEdit;
use crate::versions::filename::ParsedName;
use crate::versions::files::NewFile;
use crate::versions::level::Level;
use crate::versions::version::Version;

use rustc_hash::FxHashSet;
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Stage {
    Merging,
    Committing,
}

struct Part {
    work: Option<WorkId>,
    parked: Option<Job>,
    blocking: Option<JobRead>,
    inflight: Vec<JobRead>,
    arrived: Vec<(JobRead, crate::util::error::Result<JobData>)>,
    received: usize,
    done: bool,
}

impl Part {
    fn new(work: WorkId) -> Part {
        Part {
            work: Some(work),
            parked: None,
            blocking: None,
            inflight: Vec::new(),
            arrived: Vec::new(),
            received: 0,
            done: false,
        }
    }
}

pub(super) struct Compact {
    compaction: Option<Arc<Compaction>>,
    edit: VersionEdit,
    _pinned_version: Arc<Version>,
    smallest_seq: SequenceNumber,
    trivial: bool,
    stage: Stage,
    parts: Vec<Part>,
    pending: VecDeque<TableFile>,
    finished: Vec<NewFile>,
    writing: Option<FileScript>,
    inputs: Vec<FileNum>,
    began: Option<Time>,
    read_bytes: usize,
    written_bytes: usize,
    output_level: Option<Level>,
    output_span: Option<(Level, UserKeyBuf, UserKeyBuf)>,
}

impl Compact {
    fn new(
        mut compaction: Compaction,
        version: Arc<Version>,
        smallest_seq: SequenceNumber,
        started: Option<Time>,
        trivial: bool,
    ) -> Compact {
        let output_span = compaction
            .input_span()
            .map(|(smallest, largest)| (compaction.output_level(), smallest, largest));
        let edit = compaction.take_edit();
        Compact {
            compaction: Some(Arc::new(compaction)),
            edit,
            _pinned_version: version,
            smallest_seq,
            trivial,
            stage: if trivial {
                Stage::Committing
            } else {
                Stage::Merging
            },
            parts: Vec::new(),
            pending: VecDeque::new(),
            finished: Vec::new(),
            writing: None,
            inputs: Vec::new(),
            began: started,
            read_bytes: 0,
            written_bytes: 0,
            output_level: None,
            output_span,
        }
    }

    fn part(&mut self, id: WorkId) -> Option<&mut Part> {
        self.parts.iter_mut().find(|part| part.work == Some(id))
    }

    fn merged(&self) -> bool {
        !self.parts.is_empty() && self.parts.iter().all(|part| part.done)
    }

    pub(super) fn output_level_overlapping(
        &self,
        cmp: &Comparator,
        smallest: UserKey<'_>,
        largest: UserKey<'_>,
    ) -> Option<Level> {
        let (level, low, high) = self.output_span.as_ref()?;
        let overlaps = cmp.cmp(largest.as_bytes(), low.as_key().as_bytes()).is_ge()
            && cmp
                .cmp(smallest.as_bytes(), high.as_key().as_bytes())
                .is_le();
        overlaps.then_some(*level)
    }
}

fn part_ranges(opt: &Options, compaction: &Compaction) -> Vec<UserKeyRange> {
    let inputs = compaction.inputs();
    let files = || inputs.level.iter().chain(&inputs.next);
    let total: usize = files().map(|f| f.size).sum();
    let wanted = opt
        .compaction_parts
        .min(total / opt.max_file_size.max(1))
        .max(1);
    let mut starts: Vec<&[u8]> = files()
        .map(|f| f.smallest.as_key().user_key().as_bytes())
        .collect();
    starts.sort_unstable_by(|a, b| opt.cmp.cmp(a, b));
    starts.dedup_by(|a, b| opt.cmp.cmp(a, b) == Ordering::Equal);
    let inner = starts.get(1..).unwrap_or_default();
    let mut bounds: Vec<&[u8]> = (1..wanted)
        .filter_map(|k| inner.get(k * inner.len() / wanted).copied())
        .collect();
    bounds.dedup_by(|a, b| opt.cmp.cmp(a, b) == Ordering::Equal);
    let mut ranges = Vec::with_capacity(bounds.len() + 1);
    let mut start = None;
    for bound in bounds {
        ranges.push(UserKeyRange {
            start,
            end: Some(bound.to_vec()),
        });
        start = Some(bound.to_vec());
    }
    ranges.push(UserKeyRange { start, end: None });
    ranges
}

impl Background {
    pub(super) fn abandon_compaction_job(&mut self, ox: &mut Outbox) {
        let Some(c) = self.compaction.as_mut() else {
            return;
        };
        for id in c.parts.iter_mut().filter_map(|part| part.work.take()) {
            ox.out.push_back(Output::Abandon(id));
        }
    }

    fn runs_work(&self, id: WorkId) -> bool {
        self.compaction
            .as_ref()
            .is_some_and(|c| c.parts.iter().any(|part| part.work == Some(id)))
    }

    fn take_dead(&mut self, live: &FxHashSet<FileNum>) -> Vec<FileNum> {
        let dead: Vec<FileNum> = self
            .obsolete
            .iter()
            .filter(|number| !live.contains(number))
            .copied()
            .collect();
        for number in &dead {
            self.obsolete.remove(number);
        }
        self.removing += dead.len();
        dead
    }
}

impl Core {
    pub(super) fn abandon_compaction(&mut self, ox: &mut Outbox) {
        self.background.abandon_compaction_job(ox);
        let committing = self.closing.is_some_and(|closing| closing.flush)
            && self.commit.is_committing(Committer::Compaction);
        if !committing {
            self.background.compaction = None;
        }
    }

    fn knows_work(&self, id: WorkId) -> bool {
        self.reads.has_decode_job(id) || self.is_flush_work(id) || self.background.runs_work(id)
    }

    pub(super) fn work_report(&mut self, ox: &mut Outbox, id: WorkId, report: JobReport) {
        if !self.knows_work(id) {
            if self.closing.is_none() && self.failed.is_none() {
                tracing::warn!("Ignored a report for {id:?}, which is not a job the engine awaits");
            }
            return;
        }
        match report {
            JobReport::Done(output) => self.work_done(ox, id, output),
            JobReport::Output(table) => self.work_output(ox, id, table),
            JobReport::Wait(job) => self.work_wait(ox, id, job),
            JobReport::ReadAhead(ahead) => self.work_ahead(ox, id, ahead),
        }
    }

    pub(super) fn work_done(&mut self, ox: &mut Outbox, id: WorkId, output: JobOutput) {
        let Some(output) = self.decode_done(ox, id, output) else {
            return;
        };
        if self.ignores_background() {
            return;
        }
        if self.is_flush_work(id) {
            self.flush_built(ox, id, output);
            return;
        }
        let failed = self.failed.is_some();
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        let Some(part) = c.part(id) else {
            return;
        };
        part.work = None;
        if failed {
            return;
        }
        match output.into_merged() {
            Ok(merged) if part.received + merged.tables.len() != merged.produced => {
                self.latch_failure(
                    ox,
                    &Error::new(
                        ErrorKind::Corruption,
                        "the compaction job's output tables were not all reported",
                    ),
                );
            }
            Ok(merged) => {
                part.done = true;
                c.pending.extend(merged.tables);
                self.write_next_output(ox);
            }
            Err(e) => self.latch_failure(ox, &e),
        }
    }

    pub(super) fn work_output(&mut self, ox: &mut Outbox, id: WorkId, table: TableOutput) {
        self.accept_output(ox, id, table.into_file());
    }

    fn accept_output(&mut self, ox: &mut Outbox, id: WorkId, file: TableFile) {
        if self.failed.is_some() || self.closing.is_some() {
            return;
        }
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        let Some(part) = c.part(id) else {
            return;
        };
        part.received += 1;
        c.pending.push_back(file);
        self.write_next_output(ox);
    }

    pub(super) fn maybe_compact(&mut self, ox: &mut Outbox) {
        if self.failed.is_some()
            || self.closing.is_some()
            || self.background.compaction.is_some()
            || !self.versions.needs_compaction()
        {
            return;
        }
        let Some(compaction) = self.versions.pick_compaction() else {
            return;
        };
        self.start_compaction(ox, compaction);
    }

    pub(super) fn start_compaction(&mut self, ox: &mut Outbox, compaction: Compaction) {
        let version = self.versions.current().clone();
        if compaction.is_trivial_move() {
            self.background.compaction = Some(Compact::new(
                compaction,
                version,
                SequenceNumber::ZERO,
                Some(ox.now()),
                true,
            ));
            self.submit_compaction_manifest(ox);
            return;
        }
        let smallest = if self.snapshots.empty() {
            self.versions.last_sequence()
        } else {
            self.snapshots.oldest()
        };
        self.background.compaction = Some(Compact::new(
            compaction,
            version,
            smallest,
            Some(ox.now()),
            false,
        ));
        self.dispatch_merge(ox);
    }

    fn running_work(&mut self, id: WorkId) -> Option<&mut Part> {
        if self.failed.is_some() || self.ignores_background() {
            return None;
        }
        self.background.compaction.as_mut()?.part(id)
    }

    pub(super) fn work_wait(&mut self, ox: &mut Outbox, id: WorkId, mut job: Job) {
        for file in job.take_held() {
            self.accept_output(ox, id, file);
        }
        let wants = job.wants();
        let Some(c) = self.running_work(id) else {
            return;
        };
        c.parked = Some(job);
        c.blocking = wants.blocking;
        for read in wants.reads {
            self.work_start(ox, id, read);
        }
        self.work_resume(ox, id);
    }

    pub(super) fn work_ahead(&mut self, ox: &mut Outbox, id: WorkId, ahead: ReadAhead) {
        for read in ahead.into_reads() {
            self.work_start(ox, id, read);
        }
    }

    fn work_start(&mut self, ox: &mut Outbox, id: WorkId, read: JobRead) {
        let Some(c) = self.running_work(id) else {
            return;
        };
        if c.inflight.contains(&read) || c.arrived.iter().any(|(held, _)| *held == read) {
            return;
        }
        c.inflight.push(read);
        match read {
            JobRead::Table { file, size } => {
                let need = Need::Table { file, size };
                let waiter = Waiter::Work(id, file);
                match self.await_need(ox, waiter, &need, ReadOptions::default()) {
                    Ok(Awaited::Ready(Supplied::Table(table))) => {
                        self.work_arrived(ox, id, read, Ok(JobData::Table(table)));
                    }
                    Ok(Awaited::Ready(Supplied::Block(_))) => {
                        self.work_arrived(ox, id, read, Err(mismatch()));
                    }
                    Ok(Awaited::Parked) => {}
                    Err(e) => self.work_arrived(ox, id, read, Err(e)),
                }
            }
            JobRead::Range { file, request } => {
                self.reads.read_table(
                    ox,
                    Waiting::WorkRead(id, file, request.offset),
                    file,
                    request,
                    false,
                );
            }
        }
    }

    pub(super) fn work_read_done(
        &mut self,
        ox: &mut Outbox,
        id: WorkId,
        file: FileNum,
        offset: u64,
        result: IoResult,
    ) {
        let Some(c) = self.running_work(id) else {
            return;
        };
        let Some(read) = c.inflight.iter().copied().find(|read| {
            matches!(read, JobRead::Range { file: held, request }
                if *held == file && request.offset == offset)
        }) else {
            return;
        };
        let data = match result {
            Ok(IoDone::Data(bytes)) => Ok(JobData::Bytes(bytes)),
            Ok(_) => Err(mismatch()),
            Err(e) => Err(e),
        };
        self.work_arrived(ox, id, read, data);
    }

    pub(super) fn work_table_done(
        &mut self,
        ox: &mut Outbox,
        id: WorkId,
        file: FileNum,
        data: crate::util::error::Result<JobData>,
    ) {
        let Some(c) = self.running_work(id) else {
            return;
        };
        let Some(read) = c
            .inflight
            .iter()
            .copied()
            .find(|read| matches!(read, JobRead::Table { file: f, .. } if *f == file))
        else {
            return;
        };
        self.work_arrived(ox, id, read, data);
    }

    fn work_arrived(
        &mut self,
        ox: &mut Outbox,
        id: WorkId,
        read: JobRead,
        data: crate::util::error::Result<JobData>,
    ) {
        let Some(c) = self.running_work(id) else {
            return;
        };
        c.inflight.retain(|held| *held != read);
        c.arrived.push((read, data));
        self.work_resume(ox, id);
    }

    fn work_resume(&mut self, ox: &mut Outbox, id: WorkId) {
        let Some(c) = self.running_work(id) else {
            return;
        };
        if let Some(blocking) = c.blocking
            && !c.arrived.iter().any(|(held, _)| *held == blocking)
        {
            return;
        }
        let Some(mut job) = c.parked.take() else {
            return;
        };
        c.blocking = None;
        for (read, data) in c.arrived.drain(..) {
            job.supply(read, data);
        }
        ox.out.push_back(Output::Work(id, job));
    }

    fn dispatch_merge(&mut self, ox: &mut Outbox) {
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        let Some(compaction) = c.compaction.clone() else {
            let e = Error::new(ErrorKind::Internal, "a compaction is not running");
            self.latch_failure(ox, &e);
            return;
        };
        c.stage = Stage::Merging;
        for range in part_ranges(&self.opt, &compaction) {
            let id = WorkId(ox.next_work);
            ox.next_work += 1;
            c.parts.push(Part::new(id));
            let job = Job::compact(self.opt.clone(), compaction.clone(), c.smallest_seq, range);
            ox.out.push_back(Output::Work(id, job));
        }
    }

    fn write_next_output(&mut self, ox: &mut Outbox) {
        if self.failed.is_some() {
            return;
        }
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        if c.writing.is_some() {
            return;
        }
        let Some(table) = c.pending.pop_front() else {
            if c.merged() {
                self.submit_compaction_manifest(ox);
            }
            return;
        };
        let number = match self.versions.new_file_number() {
            Ok(number) => number,
            Err(e) => {
                self.latch_failure(ox, &e);
                return;
            }
        };
        c.finished.push(NewFile {
            num: number,
            size: table.bytes.len(),
            smallest: table.smallest,
            largest: table.largest,
        });
        c.writing = Some(FileScript::table(number, table.bytes, &self.opt));
        self.output_write_done(ox);
    }

    pub(super) fn compact_io_done(&mut self, ox: &mut Outbox, result: IoResult) {
        if self.background.compaction.is_none() {
            if let Err(e) = result {
                tracing::warn!("An abandoned compaction's write failed: {}", e);
            }
            return;
        }
        if let Err(e) = result {
            self.latch_failure(ox, &e);
            return;
        }
        let failed = self.failed.is_some();
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        match c.stage {
            Stage::Merging if !failed => self.output_write_done(ox),
            Stage::Merging | Stage::Committing => {}
        }
    }

    fn output_write_done(&mut self, ox: &mut Outbox) {
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        let Some(writing) = c.writing.as_mut() else {
            return;
        };
        if let Some(request) = writing.next_request() {
            ox.issue(Waiting::CompactWrite, request);
        } else {
            c.writing = None;
            self.write_next_output(ox);
        }
    }

    fn submit_compaction_manifest(&mut self, ox: &mut Outbox) {
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        c.stage = Stage::Committing;
        self.submit_manifest(ox, Committer::Compaction);
    }

    pub(super) fn compaction_edit(&mut self) -> Result<Option<VersionEdit>> {
        let Some(c) = self.background.compaction.as_mut() else {
            return Ok(None);
        };
        let trivial = c.trivial;
        let Some(compaction) = c.compaction.take() else {
            return err(ErrorKind::Internal, "a compaction is not running");
        };
        let mut edit = std::mem::take(&mut c.edit);
        let output_level = compaction.output_level();
        if trivial {
            let Some(file) = compaction.inputs().level.first().map(|f| f.to_new_file()) else {
                return err(ErrorKind::Internal, "a trivial move has no input file");
            };
            edit.delete_file(compaction.level(), file.num);
            edit.add_file(output_level, file);
        } else {
            compaction.add_input_deletions_to(&mut edit);
            c.written_bytes = c.finished.iter().map(|f| f.size).sum();
            for output in std::mem::take(&mut c.finished) {
                edit.add_file(output_level, output);
            }
        }
        c.read_bytes = if trivial {
            0
        } else {
            let inputs = compaction.inputs();
            inputs
                .level
                .iter()
                .chain(&inputs.next)
                .map(|f| f.size)
                .sum()
        };
        c.output_level = Some(output_level);
        c.inputs = {
            let inputs = compaction.inputs();
            inputs
                .level
                .iter()
                .chain(&inputs.next)
                .map(|f| f.num)
                .collect()
        };
        Ok(Some(edit))
    }

    pub(super) fn compaction_committed(&mut self, ox: &mut Outbox, staged: Staged) {
        let Some(mut c) = self.background.compaction.take() else {
            return;
        };
        if let Some(level) = c.output_level {
            let stats = &mut self.stats[level];
            stats.read += c.read_bytes;
            stats.written += c.written_bytes;
            if let (Some(start), Some(now)) = (c.began, Some(ox.now())) {
                stats.micros +=
                    u64::try_from(now.saturating_since(start).as_micros()).unwrap_or(u64::MAX);
            }
        }
        self.versions.install(staged);
        tracing::info!("Compaction installed");
        let live: rustc_hash::FxHashSet<FileNum> = self
            .versions
            .current()
            .files
            .iter()
            .flat_map(|level| level.iter().map(|f| f.num))
            .collect();
        for number in std::mem::take(&mut c.inputs) {
            if !live.contains(&number) {
                self.background.obsolete.insert(number);
            }
        }
        drop(c);
        self.collect_obsolete(ox);
        self.start_manifest(ox);
        self.advance_manual(ox);
        self.maybe_compact(ox);
        self.pump_writes(ox);
        self.release_idle_waiters(ox);
    }

    pub(super) fn collect_obsolete(&mut self, ox: &mut Outbox) {
        if self.background.obsolete.is_empty() {
            return;
        }
        let live = self.versions.live_files();
        let dead = self.background.take_dead(&live);
        for number in &dead {
            self.reads.forget_table(ox, *number);
        }
        for number in dead {
            ox.issue(
                Waiting::Obsolete,
                IoRequest::Remove(ParsedName::Table(number)),
            );
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod slowdown_tests {
    use crate::engine::Time;
    use crate::engine::core::{Engine, Input, OpId, Output, Request, Response};
    use crate::engine::driver::{MemHost, opts, put};
    use crate::engine::work::JobKind;

    fn drain(driver: &mut MemHost, engine: &mut Engine) -> (Vec<Output>, bool) {
        let mut finished = Vec::new();
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(id, request, _) => {
                    let result = driver.execute_for_test(request);
                    engine.handle(Time::ZERO, Input::Completed(id, result));
                }
                Output::Work(_, job) if job.kind() == JobKind::Compaction => {}
                Output::Work(id, job) => {
                    engine.handle(Time::ZERO, Input::Work(id, job.run()));
                }
                other => finished.push(other),
            }
        }
        (finished, engine.deadline().is_some())
    }

    #[test]
    fn test_writes_are_delayed_once_level_zero_is_crowded() {
        let mut driver = MemHost::new();
        let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
        let _ = drain(&mut driver, &mut engine);
        let mut id = 0_u64;
        let mut request = |engine: &mut Engine, driver: &mut MemHost, request: Request| {
            id += 1;
            engine.handle(Time::ZERO, Input::Request(OpId(id), request));
            drain(driver, engine)
        };
        for round in 0..30_u8 {
            for key in 0..4_u8 {
                request(&mut engine, &mut driver, put(&[key], &[round; 8]));
            }
            request(&mut engine, &mut driver, Request::Flush);
            if engine.level_file_counts()[0] >= 8 {
                break;
            }
        }
        assert!(
            engine.level_file_counts()[0] >= 8,
            "level 0 filled up without compaction"
        );

        let (done, delayed) = request(&mut engine, &mut driver, put(b"slow", b"1"));
        assert!(delayed, "the write is held back by a delay");
        assert!(
            done.is_empty(),
            "and is not answered before the delay is over"
        );
        let at = engine.deadline().unwrap();
        engine.handle(at, Input::Tick);
        let (done, delayed) = drain(&mut driver, &mut engine);
        assert!(!delayed, "a write is delayed once, not twice");
        assert!(matches!(
            done.first(),
            Some(Output::Done(_, Ok(response))) if *response == Response::Written
        ));
    }
}
