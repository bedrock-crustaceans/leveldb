use crate::engine::core::{Core, OpId, Outbox, Output, Request, Waiting};
use crate::engine::flush::Flush;
use crate::engine::io::IoRequest;
use crate::util::error::{Error, ErrorKind};
use crate::versions::level::Level;

#[derive(Clone, Copy)]
pub(super) struct Closing {
    pub(super) op: OpId,
    pub(super) flush: bool,
    pub(super) unlocking: bool,
}

pub(super) fn closed_status() -> Error {
    Error::new(ErrorKind::Closed, "the engine is closed")
}

impl Core {
    fn hard_stalled(&self) -> bool {
        let Some(closing) = self.closing else {
            return false;
        };
        let l0_full =
            self.versions.current().files[Level::ZERO].len() >= self.opt.l0_stop_writes_trigger;
        let switching = self.flush.active.as_ref().is_some_and(Flush::is_switching);
        let memtable_full = self.memtables.immutable().is_some()
            && self.memtables.active.approx_mem_usage() >= self.buffer_size;
        l0_full || (!closing.flush && (switching || memtable_full))
    }

    pub(super) fn ignores_background(&self) -> bool {
        self.closing
            .is_some_and(|closing| !closing.flush || self.failed.is_some())
    }
}

impl Core {
    pub(super) fn begin_close(&mut self, ox: &mut Outbox, op: OpId, flush: bool) {
        self.closing = Some(Closing {
            op,
            flush,
            unlocking: false,
        });
        self.write.delay_until = None;
        let mut ops: Vec<OpId> = std::mem::take(&mut self.idle_waiters);
        for parked in self.parked.take() {
            if flush && self.failed.is_none() && matches!(parked.request, Request::Flush) {
                self.flush.flush_waiters.push((parked.op, u64::MAX));
            } else {
                ops.push(parked.op);
            }
        }
        if let Some(manual) = self.background.manual.take() {
            ops.push(manual.op());
        }
        ops.extend(self.background.manual_queue.drain(..).map(|(op, ..)| op));
        if !flush {
            ops.extend(self.flush.flush_waiters.drain(..).map(|(op, _)| op));
        }
        for op in ops {
            ox.out.push_back(Output::Done(op, Err(closed_status())));
        }
        if !flush {
            self.abandon_flush_job(ox);
        }
        self.abandon_compaction(ox);
        self.fail_reads(ox, &closed_status());
        self.pump_writes(ox);
        if flush {
            self.flush.force_flush = true;
            if self.write.group.is_none() {
                self.maybe_freeze(ox);
            }
        }
        self.advance_close(ox);
    }

    pub(super) fn advance_close(&mut self, ox: &mut Outbox) {
        if self.closing.is_none() {
            return;
        }
        if !self.write.queue.is_empty() && self.hard_stalled() {
            self.write.queued_bytes = self.write.queued_bytes.saturating_sub(
                self.write
                    .queue
                    .iter()
                    .map(|(_, batch, _)| batch.approximate_size())
                    .sum(),
            );
            for (op, ..) in self.write.queue.drain(..) {
                ox.out.push_back(Output::Done(op, Err(closed_status())));
            }
        }
        let Some(closing) = self.closing.as_mut() else {
            return;
        };
        let flushing = closing.flush
            && self.failed.is_none()
            && (self.flush.active.is_some()
                || self.memtables.immutable().is_some()
                || self.memtables.active.len() > 0);
        if flushing
            && self.flush.active.is_none()
            && self.memtables.immutable().is_none()
            && self.write.queue.is_empty()
            && self.write.group.is_none()
        {
            self.flush.force_flush = true;
            self.maybe_freeze(ox);
            return;
        }
        if closing.unlocking
            || flushing
            || !self.write.queue.is_empty()
            || self.write.group.is_some()
            || ox.gate.pending() > 0
        {
            return;
        }
        closing.unlocking = true;
        let op = closing.op;
        for (waiter, _) in self.flush.flush_waiters.drain(..) {
            let flushed = match &self.failed {
                Some(e) => Err(e.clone()),
                None => Ok(crate::engine::core::Response::Flushed),
            };
            ox.out.push_back(Output::Done(waiter, flushed));
        }
        ox.close_open_handles();
        ox.issue(Waiting::Close(op), IoRequest::Unlock);
    }
}

#[cfg(test)]
mod tests;
