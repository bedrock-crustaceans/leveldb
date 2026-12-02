use crate::engine::core::{Background, Core, Outbox, Output, Waiting};
use crate::engine::io::{FileScript, IoDone, IoRequest, IoResult};
use crate::engine::manifest::Committer;
use crate::engine::needs::{Awaited, Waiter};
use crate::engine::sansio::{Need, Supplied, mismatch};
use crate::engine::work::{
    Job, JobData, JobOutput, JobRead, JobReport, ReadAhead, TableFile, TableOutput, WorkId,
};
use crate::options::ReadOptions;
use crate::util::error::{Error, ErrorKind};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::Staged;
use crate::versions::compaction::Compaction;
use crate::versions::edit::VersionEdit;
use crate::versions::filename::ParsedName;
use crate::versions::files::NewFile;
use crate::versions::level::Level;
use crate::versions::version::Version;

use rustc_hash::FxHashSet;
use std::collections::VecDeque;
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Stage {
    Merging,
    Committing,
}

pub(super) struct Compact {
    compaction: Option<Compaction>,
    _pinned_version: Arc<Version>,
    smallest_seq: SequenceNumber,
    trivial: bool,
    stage: Stage,
    work: Option<WorkId>,
    parked: Option<Job>,
    blocking: Option<JobRead>,
    inflight: Vec<JobRead>,
    arrived: Vec<(JobRead, crate::util::error::Result<JobData>)>,
    pending: VecDeque<TableFile>,
    finished: Vec<NewFile>,
    writing: Option<FileScript>,
    job_done: bool,
    received: usize,
    inputs: Vec<FileNum>,
    began: Option<std::time::Instant>,
    read_bytes: usize,
    written_bytes: usize,
    output_level: Option<Level>,
}

impl Compact {
    fn new(
        compaction: Compaction,
        version: Arc<Version>,
        smallest_seq: SequenceNumber,
        started: Option<std::time::Instant>,
        trivial: bool,
    ) -> Compact {
        Compact {
            compaction: Some(compaction),
            _pinned_version: version,
            smallest_seq,
            trivial,
            stage: if trivial {
                Stage::Committing
            } else {
                Stage::Merging
            },
            work: None,
            parked: None,
            blocking: None,
            inflight: Vec::new(),
            arrived: Vec::new(),
            pending: VecDeque::new(),
            finished: Vec::new(),
            writing: None,
            job_done: false,
            received: 0,
            inputs: Vec::new(),
            began: started,
            read_bytes: 0,
            written_bytes: 0,
            output_level: None,
        }
    }
}

impl Background {
    pub(super) fn abandon_compaction_job(&mut self, ox: &mut Outbox) {
        if let Some(id) = self.compaction.as_mut().and_then(|c| c.work.take()) {
            ox.out.push_back(Output::Abandon(id));
        }
    }

    fn runs_work(&self, id: WorkId) -> bool {
        self.compaction.as_ref().is_some_and(|c| c.work == Some(id))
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
            self.flush_built(ox, output);
            return;
        }
        let failed = self.failed.is_some();
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        if c.work != Some(id) {
            return;
        }
        c.work = None;
        if failed {
            return;
        }
        match output.into_merged() {
            Ok(merged) if c.received + merged.tables.len() != merged.produced => {
                self.latch_failure(
                    ox,
                    &Error::new(
                        ErrorKind::Corruption,
                        "the compaction job's output tables were not all reported",
                    ),
                );
            }
            Ok(merged) => {
                c.compaction = Some(merged.compaction);
                c.pending.extend(merged.tables);
                c.job_done = true;
                self.write_next_output(ox);
            }
            Err(e) => self.latch_failure(ox, &e),
        }
    }

    pub(super) fn work_output(&mut self, ox: &mut Outbox, id: WorkId, table: TableOutput) {
        if self.failed.is_some() || self.closing.is_some() {
            return;
        }
        let Some(c) = self.background.compaction.as_mut() else {
            return;
        };
        if c.work != Some(id) {
            return;
        }
        c.received += 1;
        c.pending.push_back(table.into_file());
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

    fn running_work(&mut self, id: WorkId) -> Option<&mut Compact> {
        if self.failed.is_some() || self.ignores_background() {
            return None;
        }
        self.background
            .compaction
            .as_mut()
            .filter(|c| c.work == Some(id))
    }

    pub(super) fn work_wait(&mut self, ox: &mut Outbox, id: WorkId, mut job: Job) {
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
                let waiter = Waiter::Work(id);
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
        data: crate::util::error::Result<JobData>,
    ) {
        let Some(c) = self.running_work(id) else {
            return;
        };
        let Some(read) = c
            .inflight
            .iter()
            .copied()
            .find(|read| matches!(read, JobRead::Table { .. }))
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
        let compaction = c.compaction.take().expect("a compaction is running");
        let id = WorkId(ox.next_work);
        ox.next_work += 1;
        c.work = Some(id);
        c.stage = Stage::Merging;
        let job = Job::compact(self.opt.clone(), compaction, c.smallest_seq);
        ox.out.push_back(Output::Work(id, job));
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
            if c.job_done {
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

    pub(super) fn compaction_edit(&mut self) -> Option<VersionEdit> {
        let c = self.background.compaction.as_mut()?;
        let trivial = c.trivial;
        let mut compaction = c.compaction.take().expect("a compaction is running");
        let output_level = compaction.output_level();
        if trivial {
            let file = compaction.inputs().level[0].to_new_file();
            let level = compaction.level();
            compaction.edit().delete_file(level, file.num);
            compaction.edit().add_file(output_level, file);
        } else {
            compaction.add_input_deletions();
            c.written_bytes = c.finished.iter().map(|f| f.size).sum();
            for output in std::mem::take(&mut c.finished) {
                compaction.edit().add_file(output_level, output);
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
        Some(compaction.into_edit())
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
                    u64::try_from(now.duration_since(start).as_micros()).unwrap_or(u64::MAX);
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
mod tests {
    use crate::engine::core::{Engine, Input, IterId, IterStep, OpId, Output, Request, Response};
    use crate::engine::driver::{MemHost, call, get, open, opts, put};
    use crate::engine::io::IoRequest;
    use crate::engine::work::{JobKind, JobReport, JobStep};
    use crate::engine::write_batch::WriteBatch;
    use crate::options::Options;
    use crate::table::table_builder::TableBuilder;
    use crate::util::error::{ErrorKind, Result};
    use crate::util::types::FileNum;
    use crate::versions::filename::ParsedName;
    use std::collections::{BTreeMap, BTreeSet};

    type Entries = Vec<(Vec<u8>, Vec<u8>)>;

    fn small_buffer() -> Options {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        opt.max_file_size = 8192;
        opt
    }

    fn key(i: usize) -> Vec<u8> {
        format!("key{i:05}").into_bytes()
    }

    fn churn(
        driver: &mut MemHost,
        engine: &mut Engine,
        rounds: u64,
        space: usize,
    ) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut model = BTreeMap::new();
        let mut state = 99_u32;
        for round in 0..rounds {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let i = usize::try_from((state >> 8) % u32::try_from(space).unwrap()).unwrap();
            let mut batch = WriteBatch::new();
            if (state >> 4).is_multiple_of(6) {
                batch.delete(&key(i));
                model.remove(&key(i));
            } else {
                let value = format!("v{round}-{}", "p".repeat(40)).into_bytes();
                batch.put(&key(i), &value);
                model.insert(key(i), value);
            }
            call(driver, engine, round, Request::Write { batch, sync: false }).unwrap();
        }
        model
    }

    fn table_files(driver: &MemHost) -> BTreeSet<FileNum> {
        driver
            .files
            .keys()
            .filter_map(|f| match f {
                ParsedName::Table(n) => Some(*n),
                _ => None,
            })
            .collect()
    }

    fn open_iter(driver: &mut MemHost, engine: &mut Engine) -> IterId {
        let request = Request::NewIterator {
            lower: None,
            upper: None,
            snapshot: None,
            options: crate::ReadOptions::default(),
        };
        match call(driver, engine, 1 << 40, request).unwrap() {
            Response::Iterator(id) => id,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn scan(driver: &mut MemHost, engine: &mut Engine) -> Entries {
        let id = open_iter(driver, engine);
        let mut out = Vec::new();
        let mut step = IterStep::SeekFirst;
        loop {
            let request = Request::Iter { id, step };
            let entry = match call(driver, engine, 1 << 41, request).unwrap() {
                Response::Entry(entry) => entry,
                Response::Entries(page) => page.into_entries().next(),
                other => panic!("unexpected {other:?}"),
            };
            let Some(entry) = entry else { break };
            out.push(entry);
            step = IterStep::Next {
                max_entries: 1,
                max_bytes: 1,
            };
        }
        call(driver, engine, 1 << 42, Request::CloseIterator(id)).unwrap();
        out
    }

    #[test]
    fn test_compaction_pushes_data_down_and_preserves_every_entry() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = churn(&mut driver, &mut engine, 3000, 400);
        let counts = engine.level_file_counts();
        assert!(counts[0] < 4, "level 0 was compacted: {counts:?}");
        assert!(
            counts[1..].iter().any(|n| *n > 0),
            "data moved down: {counts:?}"
        );
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.clone().into_iter().collect::<Entries>()
        );
        for i in 0..400 {
            let expected = model.get(&key(i)).cloned();
            assert_eq!(
                call(&mut driver, &mut engine, 5, get(&key(i))).unwrap(),
                Response::Value(expected),
                "key {i}"
            );
        }
    }

    #[test]
    fn test_compaction_reads_its_inputs_in_ranges_through_table_handles() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = churn(&mut driver, &mut engine, 3000, 400);
        assert!(engine.level_file_counts()[1..].iter().any(|n| *n > 0));
        let is_table = |file: &ParsedName| matches!(file, ParsedName::Table(_));
        assert!(!driver.read_alls.iter().any(is_table));
        assert!(driver.reads.iter().any(|(file, _)| is_table(file)));
        assert!(driver.reads.iter().all(|(_, len)| *len <= 256 * 1024));
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.into_iter().collect::<Entries>()
        );
    }

    #[test]
    fn test_a_compaction_whose_inputs_cannot_be_read_fails_and_commits_nothing() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let _ = hold_a_compaction(&mut driver, &mut engine);
        let before = engine.version_files();
        let saved: Vec<(ParsedName, Vec<u8>)> = before
            .iter()
            .map(|n| ParsedName::Table(*n))
            .map(|file| (file, driver.files.remove(&file).unwrap()))
            .collect();
        driver.release_jobs(&mut engine);
        assert_eq!(engine.version_files(), before);
        assert!(call(&mut driver, &mut engine, 9999, put(b"late", b"x")).is_err());
        driver.files.extend(saved);
    }

    fn large_tables() -> Options {
        let mut opt = opts();
        opt.write_buffer_size = 1 << 20;
        opt.max_file_size = 2 << 20;
        opt
    }

    #[test]
    fn test_a_compaction_over_large_tables_reads_ahead_within_a_bounded_number_of_windows() {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        driver.slice = 64;
        let mut engine = open(&mut driver, large_tables());
        let mut model = BTreeMap::new();
        let mut state = 7_u32;
        let mut round = 0_u64;
        while driver.held.is_empty() {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let i = usize::try_from((state >> 8) % 3000).unwrap();
            let value: Vec<u8> = (0..1000)
                .map(|_| {
                    state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                    u8::try_from(state >> 24).unwrap()
                })
                .collect();
            call(&mut driver, &mut engine, round, put(&key(i), &value)).unwrap();
            model.insert(key(i), value);
            round += 1;
            assert!(round < 40_000, "no compaction was scheduled");
        }
        driver.hold = None;
        driver.reads.clear();
        driver.release_jobs(&mut engine);
        assert!(driver.ahead_reports > 0, "the job never read ahead");
        assert!(driver.max_input_ranges > 1);
        assert!(driver.max_input_ranges <= crate::engine::work::WINDOWS + 1);
        assert!(driver.reads.iter().all(|(_, len)| *len <= 256 * 1024));
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.into_iter().collect::<Entries>()
        );
    }

    #[test]
    fn test_compaction_in_small_slices_preserves_every_entry() {
        let mut driver = MemHost::new();
        driver.slice = 5;
        let mut engine = open(&mut driver, small_buffer());
        let model = churn(&mut driver, &mut engine, 2000, 300);
        assert!(engine.level_file_counts()[1..].iter().any(|n| *n > 0));
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.into_iter().collect::<Entries>()
        );
    }

    #[test]
    fn test_writes_and_reads_carry_on_while_a_compaction_job_is_pending() {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        let mut engine = open(&mut driver, small_buffer());
        let mut model = BTreeMap::new();
        let mut round = 0_u64;
        while driver.held.is_empty() {
            let mut batch = WriteBatch::new();
            let k = key(usize::try_from(round % 300).unwrap());
            batch.put(&k, b"before");
            model.insert(k, b"before".to_vec());
            call(
                &mut driver,
                &mut engine,
                round,
                Request::Write { batch, sync: false },
            )
            .unwrap();
            round += 1;
        }
        for _ in 0..300 {
            let mut batch = WriteBatch::new();
            let k = key(usize::try_from(round % 300).unwrap());
            batch.put(&k, b"during");
            model.insert(k, b"during".to_vec());
            call(
                &mut driver,
                &mut engine,
                round,
                Request::Write { batch, sync: false },
            )
            .unwrap();
            round += 1;
        }
        assert_eq!(driver.held.len(), 1);
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.clone().into_iter().collect::<Entries>()
        );
        driver.release_jobs(&mut engine);
        assert_eq!(table_files(&driver), engine.version_files());
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.into_iter().collect::<Entries>()
        );
    }

    fn hold_a_compaction(driver: &mut MemHost, engine: &mut Engine) -> BTreeMap<Vec<u8>, Vec<u8>> {
        driver.hold = Some(JobKind::Compaction);
        let mut model = BTreeMap::new();
        let mut round = 0_u64;
        while driver.held.is_empty() {
            let mut batch = WriteBatch::new();
            let k = key(usize::try_from(round % 300).unwrap());
            let value = format!("v{round}-{}", "p".repeat(40)).into_bytes();
            batch.put(&k, &value);
            model.insert(k, value);
            call(driver, engine, round, Request::Write { batch, sync: false }).unwrap();
            round += 1;
        }
        driver.hold = None;
        model
    }

    struct Streamed {
        outputs: usize,
        created_before_done: bool,
        files_before_done: BTreeSet<FileNum>,
    }

    fn stream_held_compaction(
        driver: &mut MemHost,
        engine: &mut Engine,
        fail_after_first: bool,
    ) -> Streamed {
        let (id, job) = driver.held.pop().expect("a compaction is held");
        let mut job = Some(job);
        let mut streamed = Streamed {
            outputs: 0,
            created_before_done: false,
            files_before_done: engine.version_files(),
        };
        loop {
            let mut running = job.take().expect("the job is with the test");
            match running.step_entries(8) {
                JobStep::More => job = Some(running),
                JobStep::Wait => {
                    engine.handle(
                        std::time::Instant::now(),
                        Input::Work(id, JobReport::Wait(running)),
                    );
                    while job.is_none() {
                        match engine.poll().expect("the engine reads for the job") {
                            Output::Io(io, request) => {
                                let result = driver.execute_for_test(request);
                                engine.handle(
                                    std::time::Instant::now(),
                                    Input::Completed(io, result),
                                );
                            }
                            Output::Work(back, returned) if back == id => job = Some(returned),
                            other => panic!("unexpected {other:?}"),
                        }
                    }
                }
                JobStep::ReadAhead(ahead) => {
                    job = Some(running);
                    engine.handle(
                        std::time::Instant::now(),
                        Input::Work(id, JobReport::ReadAhead(ahead)),
                    );
                    while let Some(output) = engine.poll() {
                        if let Output::Io(io, request) = output {
                            let result = driver.execute_for_test(request);
                            engine.handle(std::time::Instant::now(), Input::Completed(io, result));
                        }
                    }
                }
                JobStep::Output(table) => {
                    job = Some(running);
                    engine.handle(
                        std::time::Instant::now(),
                        Input::Work(id, JobReport::Output(table)),
                    );
                    streamed.outputs += 1;
                    while let Some(output) = engine.poll() {
                        if let Output::Io(io, request) = output {
                            streamed.created_before_done |=
                                matches!(request, IoRequest::Create(ParsedName::Table(_)));
                            let result = driver.execute_for_test(request);
                            engine.handle(std::time::Instant::now(), Input::Completed(io, result));
                        }
                    }
                    if fail_after_first && streamed.outputs == 1 {
                        driver.fail_appends_matching =
                            Some(|file| matches!(file, ParsedName::Table(_)));
                    }
                    streamed.files_before_done = engine.version_files();
                }
                JobStep::Done(output) => {
                    engine.handle(
                        std::time::Instant::now(),
                        Input::Work(id, JobReport::Done(output)),
                    );
                    driver.run(engine);
                    return streamed;
                }
            }
        }
    }

    fn io_trace_of_a_flush_compaction_and_obsolete_removal() -> Vec<String> {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        for i in 0..400 {
            call(
                &mut driver,
                &mut engine,
                i as u64,
                put(&key(i), &[b'v'; 64]),
            )
            .unwrap();
        }
        call(&mut driver, &mut engine, 1000, Request::Flush).unwrap();
        call(
            &mut driver,
            &mut engine,
            1001,
            Request::CompactRange {
                from: None,
                to: None,
            },
        )
        .unwrap();
        let ranges = vec![(key(10), key(300)), (key(50), key(60))];
        call(
            &mut driver,
            &mut engine,
            1002,
            Request::ApproximateSizes(ranges),
        )
        .unwrap();
        call(
            &mut driver,
            &mut engine,
            1003,
            Request::Close { flush: true },
        )
        .unwrap();
        driver.trace
    }

    #[test]
    fn test_two_identical_runs_emit_identical_io_request_sequences() {
        let first = io_trace_of_a_flush_compaction_and_obsolete_removal();
        let second = io_trace_of_a_flush_compaction_and_obsolete_removal();
        assert!(first.iter().any(|request| request.contains("Remove(")));
        assert_eq!(first, second);
    }

    #[test]
    fn test_compaction_outputs_are_written_while_the_job_keeps_merging() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = hold_a_compaction(&mut driver, &mut engine);
        let before = engine.version_files();
        let streamed = stream_held_compaction(&mut driver, &mut engine, false);
        assert!(streamed.outputs >= 2, "{} outputs", streamed.outputs);
        assert!(streamed.created_before_done);
        assert_eq!(streamed.files_before_done, before);
        assert_ne!(engine.version_files(), before);
        assert_eq!(table_files(&driver), engine.version_files());
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.into_iter().collect::<Entries>()
        );
    }

    #[test]
    fn test_a_compaction_failing_midway_commits_nothing_and_the_database_reopens() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = hold_a_compaction(&mut driver, &mut engine);
        let before = engine.version_files();
        let streamed = stream_held_compaction(&mut driver, &mut engine, true);
        assert!(streamed.outputs >= 2);
        assert_eq!(engine.version_files(), before);
        assert!(call(&mut driver, &mut engine, 9999, put(b"late", b"x")).is_err());
        drop(engine);
        driver.fail_appends_matching = None;
        driver.locked = false;
        let mut engine = open(&mut driver, small_buffer());
        assert_eq!(table_files(&driver), engine.version_files());
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.into_iter().collect::<Entries>()
        );
    }

    #[test]
    fn test_compaction_removes_the_tables_it_replaced() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        churn(&mut driver, &mut engine, 3000, 400);
        assert_eq!(table_files(&driver), engine.version_files());
    }

    #[test]
    fn test_a_compacted_database_reopens_with_the_same_contents() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let model = churn(&mut driver, &mut engine, 3000, 400);
        drop(engine);
        driver.locked = false;
        let mut engine = open(&mut driver, small_buffer());
        assert_eq!(
            scan(&mut driver, &mut engine),
            model.into_iter().collect::<Entries>()
        );
    }

    #[test]
    fn test_a_live_iterator_keeps_replaced_tables_until_it_is_closed() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        churn(&mut driver, &mut engine, 800, 300);
        let id = open_iter(&mut driver, &mut engine);
        let pinned = engine.version_files();
        churn(&mut driver, &mut engine, 4000, 300);
        let replaced = pinned.difference(&engine.version_files()).count();
        assert!(
            replaced > 0,
            "compaction replaced some of the pinned tables"
        );
        for number in &pinned {
            assert!(
                driver.files.contains_key(&ParsedName::Table(*number)),
                "the iterator keeps table {number}"
            );
        }
        call(&mut driver, &mut engine, 2, Request::CloseIterator(id)).unwrap();
        assert_eq!(table_files(&driver), engine.version_files());
    }

    #[test]
    fn test_a_snapshot_keeps_overwritten_values_readable_through_compaction() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let mut batch = WriteBatch::new();
        batch.put(&key(7), b"original");
        call(
            &mut driver,
            &mut engine,
            1,
            Request::Write { batch, sync: false },
        )
        .unwrap();
        let snapshot = match call(
            &mut driver,
            &mut engine,
            2,
            Request::GetSnapshot {
                options: crate::ReadOptions::default(),
            },
        )
        .unwrap()
        {
            Response::Snapshot(snapshot) => snapshot,
            other => panic!("unexpected {other:?}"),
        };
        churn(&mut driver, &mut engine, 3000, 300);
        let mut batch = WriteBatch::new();
        batch.put(&key(7), b"replacement");
        call(
            &mut driver,
            &mut engine,
            3,
            Request::Write { batch, sync: false },
        )
        .unwrap();
        churn(&mut driver, &mut engine, 3000, 300);
        let request = Request::Get {
            key: key(7),
            snapshot: Some(snapshot),
            options: crate::ReadOptions::default(),
        };
        assert_eq!(
            call(&mut driver, &mut engine, 4, request).unwrap(),
            Response::Value(Some(b"original".to_vec()))
        );
    }

    #[test]
    fn test_a_snapshot_pins_old_versions_until_it_is_released() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        let mut batch = WriteBatch::new();
        batch.put(&key(7), b"original");
        call(
            &mut driver,
            &mut engine,
            1,
            Request::Write { batch, sync: false },
        )
        .unwrap();
        let Response::Snapshot(snapshot) = call(
            &mut driver,
            &mut engine,
            2,
            Request::GetSnapshot {
                options: crate::ReadOptions::default(),
            },
        )
        .unwrap() else {
            panic!("a snapshot was asked for");
        };
        let mut batch = WriteBatch::new();
        batch.put(&key(7), b"replacement");
        call(
            &mut driver,
            &mut engine,
            3,
            Request::Write { batch, sync: false },
        )
        .unwrap();
        let compact_all = |driver: &mut MemHost, engine: &mut Engine, id| {
            call(
                driver,
                engine,
                id,
                Request::CompactRange {
                    from: None,
                    to: None,
                },
            )
            .unwrap();
        };
        let read_at_snapshot = |driver: &mut MemHost, engine: &mut Engine, id| {
            let request = Request::Get {
                key: key(7),
                snapshot: Some(snapshot),
                options: crate::ReadOptions::default(),
            };
            call(driver, engine, id, request).unwrap()
        };
        churn(&mut driver, &mut engine, 1500, 300);
        compact_all(&mut driver, &mut engine, 10);
        assert!(engine.has_snapshots());
        assert_eq!(
            read_at_snapshot(&mut driver, &mut engine, 11),
            Response::Value(Some(b"original".to_vec()))
        );
        assert_eq!(
            call(
                &mut driver,
                &mut engine,
                12,
                Request::ReleaseSnapshot(snapshot)
            )
            .unwrap(),
            Response::Released
        );
        assert!(!engine.has_snapshots());
        churn(&mut driver, &mut engine, 1500, 300);
        compact_all(&mut driver, &mut engine, 13);
        assert_ne!(
            read_at_snapshot(&mut driver, &mut engine, 14),
            Response::Value(Some(b"original".to_vec()))
        );
    }

    #[test]
    fn test_trivial_moves_are_not_counted_as_compaction_reads() {
        let mut opt = opts();
        opt.max_file_size = 1 << 20;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt);
        let value = vec![b'x'; 100 << 10];
        for flush in 0..8 {
            let mut batch = WriteBatch::new();
            batch.put(b"zzz", b"anchor");
            if flush > 0 {
                for i in 0..40 {
                    batch.put(&key(i * 10 + flush), &value);
                }
            }
            call(
                &mut driver,
                &mut engine,
                flush as u64,
                Request::Write { batch, sync: false },
            )
            .unwrap();
            call(&mut driver, &mut engine, 100 + flush as u64, Request::Flush).unwrap();
        }
        call(&mut driver, &mut engine, 1 << 40, Request::WaitIdle).unwrap();
        let (read, written) = engine.compaction_totals();
        assert!(
            engine.level_file_counts()[2] > 0,
            "tables were moved down a level"
        );
        assert!(read <= written / 2, "read {read} written {written}");
    }
    fn with_a_short_key_in_a_table(paranoid: bool) -> Result<Response> {
        let mut opt = opts();
        opt.paranoid_checks = paranoid;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt.clone());
        for round in 0..2 {
            let mut batch = WriteBatch::new();
            batch.put(b"key", &[b'v'; 300]);
            let op = 2 * round;
            call(
                &mut driver,
                &mut engine,
                op,
                Request::Write { batch, sync: false },
            )
            .unwrap();
            call(&mut driver, &mut engine, op + 1, Request::Flush).unwrap();
        }
        let files = table_files(&driver);
        let size = driver.files[&ParsedName::Table(*files.iter().next().unwrap())].len();
        let bytes = (0..size)
            .map(|padding| {
                let mut bytes = Vec::new();
                let mut builder = TableBuilder::new(opt.clone(), &mut bytes);
                builder.add(b"abc", b"junk").unwrap();
                let mut valid = b"key".to_vec();
                valid.extend_from_slice(&((1_u64 << 8) | 1).to_le_bytes());
                builder.add(&valid, &vec![b'v'; padding]).unwrap();
                builder.finish().unwrap();
                bytes
            })
            .find(|bytes| bytes.len() == size)
            .expect("a table of the same size");
        for file in files {
            driver.files.insert(ParsedName::Table(file), bytes.clone());
        }
        let request = Request::CompactRange {
            from: None,
            to: None,
        };
        call(&mut driver, &mut engine, 3, request)
    }

    #[test]
    fn test_compaction_rejects_a_key_shorter_than_a_tag_under_paranoid_checks() {
        let error = with_a_short_key_in_a_table(true).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Corruption);
    }

    #[test]
    fn test_compaction_drops_a_key_shorter_than_a_tag_without_paranoid_checks() {
        assert!(with_a_short_key_in_a_table(false).is_ok());
    }

    #[test]
    fn test_wait_idle_waits_for_the_obsolete_files_to_be_removed() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        for round in 0..2u8 {
            for i in 0..50u8 {
                call(
                    &mut driver,
                    &mut engine,
                    u64::from(round) * 100 + u64::from(i) + 1,
                    put(&[i], &[round; 100]),
                )
                .unwrap();
            }
            call(
                &mut driver,
                &mut engine,
                1000 + u64::from(round),
                Request::Flush,
            )
            .unwrap();
        }
        driver.defer = true;
        let now = std::time::Instant::now();
        engine.handle(
            now,
            Input::Request(
                OpId(2000),
                Request::CompactRange {
                    from: None,
                    to: None,
                },
            ),
        );
        engine.handle(now, Input::Request(OpId(2001), Request::WaitIdle));
        let mut done = driver.run(&mut engine);
        loop {
            let next = driver
                .deferred
                .iter()
                .position(|(_, request)| !matches!(request, IoRequest::Remove(_)));
            match next {
                Some(index) => done.extend(driver.complete_deferred(&mut engine, index)),
                None => break,
            }
        }
        let idle = |outputs: &[Output]| {
            outputs
                .iter()
                .any(|output| matches!(output, Output::Done(OpId(2001), Ok(Response::Idle))))
        };
        assert!(
            driver
                .deferred
                .iter()
                .any(|(_, request)| matches!(request, IoRequest::Remove(_)))
        );
        assert!(!idle(&done));
        done.extend(driver.complete_all_deferred(&mut engine));
        assert!(idle(&done));
    }
}

#[cfg(test)]
mod slowdown_tests {
    use crate::engine::core::{Engine, Input, OpId, Output, Request, Response};
    use crate::engine::driver::{MemHost, opts, put};
    use crate::engine::work::JobKind;

    fn drain(driver: &mut MemHost, engine: &mut Engine) -> (Vec<Output>, bool) {
        let mut finished = Vec::new();
        while let Some(output) = engine.poll() {
            match output {
                Output::Io(id, request) => {
                    let result = driver.execute_for_test(request);
                    engine.handle(std::time::Instant::now(), Input::Completed(id, result));
                }
                Output::Work(_, job) if job.kind() == JobKind::Compaction => {}
                Output::Work(id, job) => {
                    engine.handle(std::time::Instant::now(), Input::Work(id, job.run()));
                }
                other => finished.push(other),
            }
        }
        (finished, engine.deadline().is_some())
    }

    #[test]
    fn test_writes_are_delayed_once_level_zero_is_crowded() {
        let mut driver = MemHost::new();
        let mut engine = Engine::open(opts(), std::time::Instant::now()).unwrap();
        let _ = drain(&mut driver, &mut engine);
        let mut id = 0_u64;
        let mut request = |engine: &mut Engine, driver: &mut MemHost, request: Request| {
            id += 1;
            engine.handle(std::time::Instant::now(), Input::Request(OpId(id), request));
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
