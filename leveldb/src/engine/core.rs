use crate::engine::close::{Closing, closed_status};
use crate::engine::compact::Compact;
use crate::engine::flush::Flush;
use crate::engine::io::IoResult;
use crate::engine::manifest::ManifestCommit;
use crate::engine::manual::Manual;
use crate::engine::memtable::LookupResult;
use crate::engine::memtables::Memtables;
use crate::engine::needs::Reads;
use crate::engine::op_queue::OpQueue;
use crate::engine::outbox::{Outbox, Waiting};
use crate::engine::snapshot::{Snapshot, SnapshotList};
use crate::options::{Options, ReadOptions};
use crate::table::table_options::TableOptions;
use crate::util::error::{Error, ErrorKind};
use crate::util::key_types::LookupKey;
use crate::util::types::FileNum;
use crate::versions::Versions;
use crate::versions::level::{Level, PerLevel};

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

pub use crate::engine::protocol::{
    Input, IterId, IterStep, MAX_STEP_ENTRIES, OpId, Output, Request, Response,
};
use crate::engine::write::WRITE_SLOWDOWN;
pub(super) use crate::engine::write::WriteState;

/// Lengths and block offsets are 32-bit in the format. This leaves room for the rest of the block
/// that the largest entry ends up in.
const MAX_BATCH_BYTES: usize = 3 << 30;

#[derive(Clone, Copy, Default)]
pub(super) struct LevelStats {
    pub(super) micros: u64,
    pub(super) read: usize,
    pub(super) written: usize,
}

pub(super) type ManualRequest = (OpId, Option<Vec<u8>>, Option<Vec<u8>>);

#[derive(Default)]
pub(super) struct FlushState {
    pub(super) active: Option<Flush>,
    pub(super) frozen: u64,
    pub(super) flushed: u64,
    pub(super) force_flush: bool,
    pub(super) flush_waiters: Vec<(OpId, u64)>,
}

#[derive(Default)]
pub(super) struct Background {
    pub(super) compaction: Option<Compact>,
    pub(super) manual: Option<Manual>,
    pub(super) manual_queue: VecDeque<ManualRequest>,
    pub(super) automatic_turn: bool,
    pub(super) obsolete: BTreeSet<FileNum>,
    pub(super) removing: usize,
}

pub(super) struct Parked {
    pub(super) request: Request,
    after: u64,
}

pub(super) struct Core {
    pub(super) opt: Arc<Options>,
    pub(super) stats: PerLevel<LevelStats>,
    pub(super) idle_waiters: Vec<OpId>,
    pub(super) versions: Versions,
    pub(super) memtables: Memtables,
    pub(super) commit: ManifestCommit,
    pub(super) write: WriteState,
    pub(super) flush: FlushState,
    pub(super) background: Background,
    pub(super) parked: OpQueue<Parked>,
    pub(super) failed: Option<Error>,
    pub(super) closing: Option<Closing>,
    pub(super) reads: Reads,
    pub(super) snapshots: SnapshotList,
}

impl Core {
    pub(super) fn new(
        opt: &Arc<Options>,
        table_opt: &Arc<TableOptions>,
        versions: Versions,
        memtables: Memtables,
        write: WriteState,
        commit: ManifestCommit,
    ) -> Core {
        Core {
            opt: opt.clone(),
            stats: PerLevel::default(),
            idle_waiters: Vec::new(),
            versions,
            memtables,
            commit,
            write,
            flush: FlushState::default(),
            background: Background::default(),
            parked: OpQueue::default(),
            failed: None,
            closing: None,
            reads: Reads::new(opt, table_opt.clone()),
            snapshots: SnapshotList::new(opt.instance_tag),
        }
    }

    pub(super) fn l0_files(&self) -> usize {
        self.versions.current().files[Level::ZERO].len()
    }

    pub(super) fn l0_stopped(&self) -> bool {
        self.l0_files() >= self.opt.l0_stop_writes_trigger
    }

    pub(super) fn l0_slowed(&self) -> bool {
        self.l0_files() >= self.opt.l0_slowdown_writes_trigger
    }

    pub(super) fn active_full(&self) -> bool {
        self.memtables.active.approx_mem_usage() >= self.opt.write_buffer_size
    }

    pub(super) fn memtable_full(&self) -> bool {
        self.memtables.immutable().is_some() && self.active_full()
    }

    pub(super) fn switching_log(&self) -> bool {
        self.flush.active.as_ref().is_some_and(Flush::is_switching)
    }

    pub(super) fn writes_blocked(&self) -> bool {
        self.switching_log()
            || self.memtable_full()
            || self.l0_stopped()
            || self.write.delay_until.is_some()
    }

    pub(super) fn completed(&mut self, ox: &mut Outbox, waiting: Waiting, result: IoResult) {
        match waiting {
            Waiting::Write => self.write_progress(ox, result),
            Waiting::Flush if !self.ignores_background() => self.flush_progress(ox, result),
            Waiting::Manifest if !self.ignores_background() => self.manifest_io_done(ox, result),
            Waiting::WorkRead(id, file, offset) => {
                self.work_read_done(ox, id, file, offset, result);
            }
            Waiting::CompactWrite if !self.ignores_background() => {
                self.compact_io_done(ox, result);
            }
            Waiting::Obsolete => {
                if let Err(e) = result {
                    tracing::warn!("Could not remove an obsolete file: {}", e);
                }
                self.background.removing -= 1;
            }
            Waiting::TableOpen(file) => {
                if let Err(e) = result {
                    self.open_failed(ox, file, &e);
                }
            }
            Waiting::TableRead(file) if self.closing.is_none() => {
                self.table_read_done(ox, file, result);
            }
            Waiting::BlockRead(file, offset) if self.closing.is_none() => {
                self.block_read_done(ox, file, offset, result);
            }
            Waiting::Ignore
            | Waiting::Flush
            | Waiting::Manifest
            | Waiting::CompactWrite
            | Waiting::TableRead(_)
            | Waiting::BlockRead(..) => {}
            Waiting::Open | Waiting::Cleanup | Waiting::Close(_) => {
                tracing::warn!("Ignored a completion that nothing is waiting for: {waiting:?}");
            }
        }
    }

    pub(super) fn tick(&mut self, ox: &mut Outbox) {
        if self
            .write
            .delay_until
            .is_some_and(|at| ox.now().ends_wait(at, WRITE_SLOWDOWN))
        {
            self.write.delay_until = None;
        }
    }

    pub(super) fn settle(&mut self, ox: &mut Outbox) {
        self.maybe_freeze(ox);
        self.pump_writes(ox);
        self.release_parked(ox, false);
        self.collect_obsolete(ox);
        self.release_idle_waiters(ox);
    }

    pub(super) fn serve_get(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        key: &[u8],
        snapshot: Option<&Snapshot>,
        read: ReadOptions,
    ) {
        let seq = match snapshot {
            Some(snapshot) => match self.snapshots.check_live(snapshot) {
                Ok(()) => snapshot.sequence(),
                Err(e) => {
                    ox.respond(op, Err(e));
                    return;
                }
            },
            None => self.versions.last_sequence(),
        };
        let lookup = LookupKey::new(key, seq);
        let found = match self.memtables.active.get(&lookup) {
            LookupResult::NotFound => self
                .memtables
                .immutable()
                .map_or(LookupResult::NotFound, |imm| imm.get(&lookup)),
            other => other,
        };
        let has_tables = self
            .versions
            .current()
            .files
            .iter()
            .any(|level| !level.is_empty());
        if matches!(found, LookupResult::NotFound) && has_tables {
            self.begin_table_get(ox, op, lookup, read);
            return;
        }
        let result = match found {
            LookupResult::Value(value) => Ok(Response::Value(Some(value))),
            LookupResult::Deleted | LookupResult::NotFound => Ok(Response::Value(None)),
        };
        ox.respond(op, result);
    }

    pub(super) fn serve(&mut self, ox: &mut Outbox, op: OpId, request: Request) {
        if self.closing.is_some() {
            ox.respond(op, Err(closed_status()));
            return;
        }
        let waits = request.waits_for_writes();
        let cancellable = request.is_cancellable();
        if cancellable && (self.parked.contains(op) || self.reads.is_live(op)) {
            let in_use = Error::new(ErrorKind::InvalidArgument, "the op id is in use");
            ox.respond(op, Err(in_use));
            return;
        }
        if waits && self.write.accepted_writes > self.write.applied_writes {
            let after = self.write.accepted_writes;
            self.parked.push(op, Parked { request, after });
            return;
        }
        self.serve_now(ox, op, request);
    }

    pub(super) fn drop_iterator(&mut self, ox: &mut Outbox, id: IterId, step_error: &Error) {
        if let Some(iter) = self.reads.iters.remove(&id) {
            for &id in iter.pinned() {
                self.memtables.unpin(id);
            }
            let queued = iter.queued.into_iter().map(|(op, _)| op);
            for step_op in iter.in_flight.into_iter().chain(queued) {
                ox.respond(step_op, Err(step_error.clone()));
            }
        }
    }

    pub(super) fn flush_target(&mut self) -> u64 {
        if self.memtables.active.len() > 0 {
            self.flush.force_flush = true;
            self.flush.frozen + 1
        } else {
            self.flush.frozen
        }
    }

    fn cancel(&mut self, ox: &mut Outbox, target: OpId) {
        let cancelled = Error::new(ErrorKind::Cancelled, "the operation was cancelled");
        if self.parked.remove(target).is_some()
            || self.reads.gets.remove(&target).is_some()
            || self.reads.sizes.remove(&target).is_some()
        {
            ox.respond(target, Err(cancelled));
        }
    }

    pub(super) fn release_parked(&mut self, ox: &mut Outbox, all: bool) {
        let all = all || (self.failed.is_some() && self.write.group.is_none());
        while let Some(parked) = self.parked.front() {
            if !all && parked.after > self.write.applied_writes {
                return;
            }
            let Some((op, Parked { request, .. })) = self.parked.pop() else {
                return;
            };
            self.serve_now(ox, op, request);
        }
    }

    fn serve_now(&mut self, ox: &mut Outbox, op: OpId, request: Request) {
        match request {
            Request::Get {
                key,
                snapshot,
                options,
            } => {
                self.serve_get(ox, op, &key, snapshot.as_ref(), options);
            }
            Request::GetSnapshot { .. } => {
                if self.snapshots.len() >= self.opt.max_snapshots {
                    let busy = Error::new(ErrorKind::Busy, "too many snapshots are live");
                    ox.respond(op, Err(busy));
                    return;
                }
                let snapshot = self.snapshots.new_snapshot(self.versions.last_sequence());
                ox.respond(op, Ok(Response::Snapshot(snapshot)));
            }
            Request::NewIterator {
                snapshot,
                bounds,
                options,
            } => self.new_iterator(ox, op, snapshot, bounds, options),
            Request::Iter { id, step } => {
                self.begin_iter_step(ox, op, id, step);
            }
            Request::Flush => {
                if let Some(e) = self.failed.clone() {
                    ox.respond(op, Err(e));
                    return;
                }
                let target = self.flush_target();
                if self.flush.flushed >= target {
                    ox.respond(op, Ok(Response::Flushed));
                } else {
                    self.flush.flush_waiters.push((op, target));
                    self.maybe_freeze(ox);
                }
            }
            Request::CompactRange { from, to } => self.begin_manual(ox, op, from, to),
            Request::ApproximateSizes(ranges) => self.begin_sizes(ox, op, ranges),
            Request::WaitIdle => {
                if let Some(e) = self.failed.clone() {
                    ox.respond(op, Err(e));
                    return;
                }
                self.idle_waiters.push(op);
                self.maybe_compact(ox);
            }
            Request::Property(property) => {
                let value = property.and_then(|property| self.property(property));
                ox.respond(op, Ok(Response::Property(value)));
            }
            Request::Close { flush } => self.begin_close(ox, op, flush),
            Request::CloseIterator(id) => {
                let closed = Error::new(ErrorKind::InvalidArgument, "iterator closed");
                self.drop_iterator(ox, id, &closed);
                ox.respond(op, Ok(Response::Closed));
            }
            Request::ReleaseSnapshot(snapshot) => {
                self.snapshots.release(snapshot);
                ox.respond(op, Ok(Response::Released));
            }
            Request::Cancel(target) => {
                self.cancel(ox, target);
                ox.respond(op, Ok(Response::Cancelled));
            }
            Request::Write { batch, sync } => {
                if let Some(e) = &self.failed {
                    let e = e.clone();
                    ox.respond(op, Err(e));
                    return;
                }
                let refused = if batch.count() == u32::MAX {
                    Some("the batch has too many entries")
                } else if batch.approximate_size() > MAX_BATCH_BYTES {
                    Some("the batch is larger than 3 GiB")
                } else {
                    None
                };
                if let Some(why) = refused {
                    let e = Error::new(ErrorKind::InvalidArgument, why);
                    ox.respond(op, Err(e));
                    return;
                }
                if self.write_queue_full() {
                    let busy = Error::new(ErrorKind::Busy, "too many writes are queued");
                    ox.respond(op, Err(busy));
                    return;
                }
                self.write.queued_bytes += batch.approximate_size();
                self.write.accepted_writes += 1;
                self.write.queue.push_back((op, batch, sync));
                self.pump_writes(ox);
            }
        }
    }

    fn release_idle_waiters(&mut self, ox: &mut Outbox) {
        let idle = self.flush.active.is_none()
            && self.memtables.immutable().is_none()
            && self.background.compaction.is_none()
            && self.background.manual.is_none()
            && self.background.manual_queue.is_empty()
            && self.background.removing == 0
            && self.write.retired_wal.is_none()
            && !self.versions.needs_compaction()
            && !self.writes_blocked();
        if !idle {
            return;
        }
        for op in std::mem::take(&mut self.idle_waiters) {
            ox.respond(op, Ok(Response::Idle));
        }
    }

    pub(super) fn latch_failure(&mut self, ox: &mut Outbox, e: &Error) {
        if self.failed.is_none() {
            tracing::error!("The database refuses writes from now on: {e}");
        }
        let e = self.failed.get_or_insert_with(|| e.clone()).clone();
        self.write.delay_until = None;
        self.abandon_flush_job(ox);
        self.background.abandon_compaction_job(ox);
        self.flush.active = None;
        self.background.compaction = None;
        let in_flight = self.write.group.as_ref().map_or(0, |group| group.ops.len());
        self.write.queued_bytes = self.write.group.as_ref().map_or(0, |group| {
            group
                .ops
                .iter()
                .map(|(_, batch, _)| batch.approximate_size())
                .sum()
        });
        let unresolved = (in_flight + self.write.queue.len()) as u64;
        self.write.applied_writes = self.write.accepted_writes - unresolved;
        self.release_parked(ox, false);
        let mut ops: Vec<OpId> = Vec::new();
        ops.extend(self.write.queue.drain(..).map(|(op, ..)| op));
        ops.extend(self.flush.flush_waiters.drain(..).map(|(op, _)| op));
        ops.append(&mut self.idle_waiters);
        if let Some(manual) = self.background.manual.take() {
            ops.push(manual.op());
        }
        ops.extend(self.background.manual_queue.drain(..).map(|(op, ..)| op));
        for op in ops {
            ox.respond(op, Err(e.clone()));
        }
    }
}

#[cfg(test)]
mod tests;
