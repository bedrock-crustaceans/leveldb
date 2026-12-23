use crate::engine::Time;
use crate::engine::core::{Core, OpId, Response};
use crate::engine::io::FileId;
use crate::engine::io::{BufferPool, FileScript, IoRequest, IoResult, Syncs};
use crate::engine::outbox::{Outbox, Waiting};
use crate::engine::write_batch::WriteBatch;
use crate::log::LogWriter;
use crate::options::Durability;
use crate::util::error::{Error, ErrorKind};
use crate::util::types::{FileNum, SequenceNumber};

use std::collections::VecDeque;
use std::time::Duration;

pub(super) const WRITE_SLOWDOWN: Duration = Duration::from_millis(1);
const MAX_GROUP_BYTES: usize = 1 << 20;
const SMALL_LEADER_BYTES: usize = 128 << 10;
const MAX_GROUP_RECORDS: u64 = 4096;

pub(super) struct Group {
    pub(super) ops: Vec<(OpId, WriteBatch, SequenceNumber)>,
    pub(super) write: FileScript,
    pub(super) durable: bool,
    pub(super) syncs_dir: bool,
    pub(super) syncs_old: Option<FileNum>,
}

impl Group {
    pub(super) fn syncs(&self, old: FileNum) -> bool {
        self.syncs_old == Some(old)
    }
}

pub(super) struct WriteState {
    pub(super) wal: LogWriter,
    pub(super) wal_number: FileNum,
    pub(super) buffers: BufferPool,
    pub(super) queue: VecDeque<(OpId, WriteBatch, bool)>,
    pub(super) queued_bytes: usize,
    pub(super) accepted_writes: u64,
    pub(super) applied_writes: u64,
    pub(super) group: Option<Group>,
    pub(super) spare_ops: Vec<(OpId, WriteBatch, SequenceNumber)>,
    pub(super) delay_until: Option<Time>,
    pub(super) head_slowed: bool,
    pub(super) wal_dirty: bool,
    pub(super) wal_dir_synced: bool,
    pub(super) old_wal: Option<FileNum>,
    pub(super) retired_wal: Option<FileNum>,
}

impl WriteState {
    pub(super) fn new(wal: LogWriter, wal_number: FileNum) -> WriteState {
        WriteState {
            wal,
            wal_number,
            buffers: BufferPool::default(),
            queue: VecDeque::new(),
            queued_bytes: 0,
            accepted_writes: 0,
            applied_writes: 0,
            group: None,
            spare_ops: Vec::new(),
            delay_until: None,
            head_slowed: false,
            wal_dirty: false,
            wal_dir_synced: true,
            old_wal: None,
            retired_wal: None,
        }
    }
}

impl Core {
    pub(super) fn pump_writes(&mut self, ox: &mut Outbox) {
        if self.write.group.is_some() || self.write.queue.is_empty() || self.writes_blocked() {
            return;
        }
        if self.l0_slowed() && !self.write.head_slowed && self.closing.is_none() {
            self.write.head_slowed = true;
            self.write.delay_until = Some(ox.now().saturating_add(WRITE_SLOWDOWN));
            return;
        }
        self.write.head_slowed = false;
        let mut seq = self.versions.last_sequence();
        let mut ops = std::mem::take(&mut self.write.spare_ops);
        let mut sync = false;
        let mut failure = None;
        let mut leader: Option<(bool, usize)> = None;
        let mut group_bytes = 0_usize;
        let mut group_records = 0_u64;
        while let Some((_, batch, wants_sync)) = self.write.queue.front() {
            let size = batch.as_bytes().len();
            let records = u64::from(batch.count());
            match leader {
                None => {
                    let limit = if size <= SMALL_LEADER_BYTES {
                        size + SMALL_LEADER_BYTES
                    } else {
                        MAX_GROUP_BYTES
                    };
                    leader = Some((*wants_sync, limit));
                }
                Some((leader_sync, limit)) => {
                    if (*wants_sync && !leader_sync)
                        || group_bytes + size > limit
                        || group_records + records > MAX_GROUP_RECORDS
                    {
                        break;
                    }
                }
            }
            group_bytes += size;
            group_records += records;
            let Some((op, mut batch, wants_sync)) = self.write.queue.pop_front() else {
                break;
            };
            let range = seq.checked_add(1).and_then(|first| {
                let last = match u64::from(batch.count()).checked_sub(1) {
                    Some(extra) => first.checked_add(extra),
                    None => Some(seq),
                };
                last.map(|last| (first, last))
            });
            let Some((first, last)) = range else {
                failure = Some((
                    op,
                    Error::new(ErrorKind::InvalidArgument, "sequence numbers exhausted"),
                ));
                break;
            };
            batch.set_sequence(first);
            self.write.wal.add_record(batch.as_bytes());
            seq = last;
            sync |= wants_sync;
            ops.push((op, batch, first));
        }
        if let Some((op, e)) = failure {
            ox.respond(op, Err(e.clone()));
            for (op, ..) in ops {
                ox.respond(op, Err(e.clone()));
            }
            self.latch_failure(ox, &e);
            return;
        }
        let spare = self.write.buffers.take();
        let bytes = self.write.wal.swap_buffer(spare);
        let file = FileId::Log(self.write.wal_number);
        let durable = sync && self.opt.durability == Durability::Full;
        let mut write = FileScript::new(file, bytes).syncing(Syncs::at_end(durable));
        let syncs_dir = durable && !self.write.wal_dir_synced;
        if syncs_dir {
            write = write.preceded_by(IoRequest::SyncDir);
        }
        let syncs_old = self
            .write
            .old_wal
            .filter(|_| self.opt.durability == Durability::Full);
        if let Some(old) = syncs_old {
            write = write.preceded_by(IoRequest::Sync(FileId::Log(old)));
        }
        if let Some(request) = write.next_request() {
            ox.issue(Waiting::Write, request);
        }
        self.write.group = Some(Group {
            ops,
            write,
            durable,
            syncs_dir,
            syncs_old,
        });
    }

    pub(super) fn write_progress(&mut self, ox: &mut Outbox, result: IoResult) {
        let Some(group) = self.write.group.as_mut() else {
            if self.failed.is_none() {
                tracing::warn!("Ignored a log append completion with no write group in flight");
            }
            return;
        };
        if let Err(e) = self.write.buffers.absorb(result) {
            let failed = self.write.group.take();
            self.retire_wal_after_group(ox);
            self.latch_failure(ox, &e);
            let first = self.failed.clone().unwrap_or(e);
            for (op, ..) in failed.into_iter().flat_map(|group| group.ops) {
                ox.respond(op, Err(first.clone()));
            }
            return;
        }
        if let Some(request) = group.write.next_request() {
            ox.issue(Waiting::Write, request);
            return;
        }
        let Some(mut group) = self.write.group.take() else {
            return;
        };
        self.write.wal_dirty = !group.durable;
        self.write.wal_dir_synced |= group.syncs_dir;
        if group.syncs_old.is_some() && group.syncs_old == self.write.old_wal {
            self.write.old_wal = None;
        }
        self.retire_wal_after_group(ox);
        let mut total = 0_u64;
        for (op, batch, first) in group.ops.drain(..) {
            self.write.queued_bytes = self
                .write
                .queued_bytes
                .saturating_sub(batch.approximate_size());
            self.write.applied_writes += 1;
            let applied = batch.insert_into_memtable(first, &mut self.memtables.active);
            total += u64::from(batch.count());
            let response = applied.map(|_| Response::Written);
            ox.respond(op, response);
        }
        self.write.spare_ops = group.ops;
        if let Err(e) = self.versions.advance_last_sequence(total) {
            self.latch_failure(ox, &e);
        }
    }
}
