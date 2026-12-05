use crate::engine::Time;
use crate::engine::core::{Core, Outbox, Output, Waiting};
use crate::engine::io::{FileScript, IoRequest, IoResult};
use crate::engine::manifest::Committer;
use crate::engine::memtable::MemTable;
use crate::engine::work::{Job, JobOutput, WorkId};
use crate::table::table_builder::Run;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::types::FileNum;
use crate::versions::Staged;
use crate::versions::edit::VersionEdit;
use crate::versions::filename::ParsedName;
use crate::versions::files::NewFile;
use crate::versions::level::Level;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    CreateLog,
    Building,
    WritingTable,
    Committing,
}

struct TableOut {
    write: FileScript,
    meta: NewFile,
}

pub(super) struct Flush {
    step: Step,
    new_wal: FileNum,
    old_wal: FileNum,
    work: Option<WorkId>,
    parts: Vec<(WorkId, Option<Run>)>,
    table: Option<TableOut>,
    started: Option<Time>,
    output: Option<(Level, usize)>,
}

impl Flush {
    pub(super) fn is_switching(&self) -> bool {
        self.step == Step::CreateLog
    }
}

impl Core {
    pub(super) fn maybe_freeze(&mut self, ox: &mut Outbox) {
        if self.failed.is_some()
            || self.closing.is_some_and(|closing| !closing.flush)
            || self.flush.active.is_some()
            || self.write.group.is_some()
            || self.memtables.immutable().is_some()
            || self.memtables.active.len() == 0
            || (self.memtables.active.approx_mem_usage() < self.buffer_size
                && !self.flush.force_flush)
        {
            return;
        }
        self.flush.force_flush = false;
        let new_wal = match self.versions.new_file_number() {
            Ok(number) => number,
            Err(e) => {
                self.latch_failure(ox, &e);
                return;
            }
        };
        self.flush.active = Some(Flush {
            step: Step::CreateLog,
            new_wal,
            old_wal: self.write.wal_number,
            work: None,
            parts: Vec::new(),
            table: None,
            started: Some(ox.now()),
            output: None,
        });
        ox.issue(Waiting::Flush, IoRequest::Create(ParsedName::Log(new_wal)));
    }

    fn release_flush_waiters(&mut self, ox: &mut Outbox) {
        let flushed = self.flush.flushed;
        let (done, waiting): (Vec<_>, Vec<_>) = self
            .flush
            .flush_waiters
            .drain(..)
            .partition(|(_, target)| *target <= flushed);
        self.flush.flush_waiters = waiting;
        for (op, _) in done {
            ox.out.push_back(crate::engine::core::Output::Done(
                op,
                Ok(crate::engine::core::Response::Flushed),
            ));
        }
        self.advance_manual(ox);
    }

    pub(super) fn flush_progress(&mut self, ox: &mut Outbox, result: IoResult) {
        if let Err(e) = result {
            self.latch_failure(ox, &e);
            return;
        }
        if self.failed.is_none() {
            self.advance_flush(ox);
        }
    }

    fn advance_flush(&mut self, ox: &mut Outbox) {
        let Some(flush) = self.flush.active.as_mut() else {
            return;
        };
        match flush.step {
            Step::CreateLog => {
                self.flush.frozen += 1;
                self.flush.force_flush = false;
                self.write.old_wal =
                    std::mem::take(&mut self.write.wal_dirty).then_some(flush.old_wal);
                self.write.wal_dir_synced = false;
                self.write.wal = crate::log::LogWriter::new();
                self.write.wal_number = flush.new_wal;
                let frozen = self.memtables.freeze(MemTable::new(self.opt.cmp.clone()));
                flush.step = Step::Building;
                if self.opt.flush_parts > 1 {
                    for job in Job::flush_parts(&self.opt, &frozen, self.opt.flush_parts) {
                        let id = WorkId(ox.next_work);
                        ox.next_work += 1;
                        flush.parts.push((id, None));
                        ox.out.push_back(Output::Work(id, job));
                    }
                } else {
                    let id = WorkId(ox.next_work);
                    ox.next_work += 1;
                    flush.work = Some(id);
                    ox.out
                        .push_back(Output::Work(id, Job::flush(self.opt.clone(), frozen)));
                }
                self.pump_writes(ox);
            }
            Step::WritingTable => {
                let Some(out) = flush.table.as_mut() else {
                    let e = Error::new(ErrorKind::Internal, "a table is not being built");
                    self.latch_failure(ox, &e);
                    return;
                };
                if let Some(request) = out.write.next_request() {
                    ox.issue(Waiting::Flush, request);
                } else {
                    self.submit_flush_manifest(ox);
                }
            }
            Step::Building | Step::Committing => {}
        }
    }

    pub(super) fn flush_committed(&mut self, ox: &mut Outbox, staged: Staged) {
        let Some(flush) = self.flush.active.take() else {
            return;
        };
        if let Some((level, written)) = flush.output {
            let stats = &mut self.stats[level];
            stats.written += written;
            if let (Some(start), Some(now)) = (flush.started, Some(ox.now())) {
                stats.micros +=
                    u64::try_from(now.saturating_since(start).as_micros()).unwrap_or(u64::MAX);
            }
        }
        self.memtables.retire();
        self.flush.flushed += 1;
        self.versions.install(staged);
        tracing::info!("Flushed a memtable, log {}", flush.old_wal);
        self.write.old_wal = None;
        self.write.wal_dir_synced |= self.opt.durability == crate::options::Durability::Full;
        if self
            .write
            .group
            .as_ref()
            .is_some_and(|group| group.syncs(flush.old_wal))
        {
            self.write.retired_wal = Some(flush.old_wal);
        } else {
            self.retire_wal(ox, flush.old_wal);
        }
        self.release_flush_waiters(ox);
        self.start_manifest(ox);
        self.maybe_compact(ox);
        self.maybe_freeze(ox);
        self.pump_writes(ox);
        self.release_idle_waiters(ox);
    }

    fn retire_wal(&mut self, ox: &mut Outbox, wal: FileNum) {
        self.background.removing += 1;
        ox.issue(Waiting::Ignore, IoRequest::Close(ParsedName::Log(wal)));
        ox.issue(Waiting::Obsolete, IoRequest::Remove(ParsedName::Log(wal)));
    }

    pub(super) fn retire_wal_after_group(&mut self, ox: &mut Outbox) {
        if let Some(wal) = self.write.retired_wal.take() {
            self.retire_wal(ox, wal);
        }
    }

    pub(super) fn abandon_flush_job(&mut self, ox: &mut Outbox) {
        let Some(flush) = self.flush.active.as_mut() else {
            return;
        };
        if let Some(id) = flush.work.take() {
            ox.out.push_back(Output::Abandon(id));
        }
        for (id, run) in std::mem::take(&mut flush.parts) {
            if run.is_none() {
                ox.out.push_back(Output::Abandon(id));
            }
        }
    }

    pub(super) fn flush_built(&mut self, ox: &mut Outbox, id: WorkId, output: JobOutput) {
        let is_part = self
            .flush
            .active
            .as_ref()
            .is_some_and(|flush| flush.parts.iter().any(|(part, _)| *part == id));
        let result = if is_part {
            self.flush_part_built(ox, id, output)
        } else {
            if let Some(flush) = self.flush.active.as_mut() {
                flush.work = None;
            }
            self.flush_table_ready(ox, output)
        };
        if let Err(e) = result {
            self.abandon_flush_job(ox);
            self.latch_failure(ox, &e);
        }
    }

    fn flush_part_built(&mut self, ox: &mut Outbox, id: WorkId, output: JobOutput) -> Result<()> {
        let run = output.into_flush_part()?;
        let Some(flush) = self.flush.active.as_mut() else {
            return Ok(());
        };
        if let Some((_, slot)) = flush.parts.iter_mut().find(|(part, _)| *part == id) {
            *slot = Some(run);
        }
        if flush.parts.iter().any(|(_, run)| run.is_none()) {
            return Ok(());
        }
        let runs = std::mem::take(&mut flush.parts)
            .into_iter()
            .filter_map(|(_, run)| run)
            .collect();
        let id = WorkId(ox.next_work);
        ox.next_work += 1;
        flush.work = Some(id);
        ox.out
            .push_back(Output::Work(id, Job::assemble(self.opt.clone(), runs)));
        Ok(())
    }

    fn flush_table_ready(&mut self, ox: &mut Outbox, output: JobOutput) -> Result<()> {
        let built = output.into_flush()?;
        let Some(flush) = self.flush.active.as_mut() else {
            return Ok(());
        };
        flush.work = None;
        let Some(table) = built else {
            self.submit_flush_manifest(ox);
            return Ok(());
        };
        let number = self.versions.new_file_number()?;
        let meta = NewFile {
            num: number,
            size: table.bytes.len(),
            smallest: table.smallest,
            largest: table.largest,
        };
        flush.table = Some(TableOut {
            write: FileScript::table(number, table.bytes, &self.opt),
            meta,
        });
        flush.step = Step::WritingTable;
        self.advance_flush(ox);
        Ok(())
    }

    pub(super) fn is_flush_work(&self, id: WorkId) -> bool {
        self.flush.active.as_ref().is_some_and(|flush| {
            flush.work == Some(id) || flush.parts.iter().any(|(part, _)| *part == id)
        })
    }

    fn submit_flush_manifest(&mut self, ox: &mut Outbox) {
        let Some(flush) = self.flush.active.as_mut() else {
            return;
        };
        flush.step = Step::Committing;
        self.submit_manifest(ox, Committer::Flush);
    }

    pub(super) fn flush_edit(&mut self) -> Option<VersionEdit> {
        let flush = self.flush.active.as_mut()?;
        let mut edit = VersionEdit::new();
        edit.set_log_num(Some(flush.new_wal));
        edit.set_prev_log_num(None);
        if let Some(out) = &flush.table {
            let smallest = out.meta.smallest.as_key().user_key();
            let largest = out.meta.largest.as_key().user_key();
            let busy = self.background.compaction.as_ref().and_then(|compaction| {
                compaction.output_level_overlapping(&self.opt.cmp, smallest, largest)
            });
            let level = self
                .versions
                .current()
                .pick_memtable_output_level(smallest, largest, busy);
            flush.output = Some((level, out.meta.size));
            edit.add_file(level, out.meta.clone());
        }
        Some(edit)
    }
}

#[cfg(test)]
mod tests;
