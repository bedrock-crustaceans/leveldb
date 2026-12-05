use crate::engine::core::{Core, IterId, IterStep, OpId, Outbox, Response};
use crate::engine::iter::{EngineIter, Stepped};
use crate::engine::needs::{Awaited, Waiter};
use crate::engine::sansio::{Poll, Supplied};
use crate::engine::snapshot::Snapshot;
use crate::options::ReadOptions;
use crate::util::error::{Error, ErrorKind, Result};

impl Core {
    pub(super) fn new_iterator(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        snapshot: Option<Snapshot>,
        bounds: (Option<Vec<u8>>, Option<Vec<u8>>),
        read: ReadOptions,
    ) {
        let seq = match &snapshot {
            Some(snapshot) => match self.snapshots.check_owned(snapshot) {
                Ok(()) => snapshot.sequence(),
                Err(e) => {
                    ox.respond(op, Err(e));
                    return;
                }
            },
            None => self.versions.last_sequence(),
        };
        let id = IterId(self.reads.next_iter);
        self.reads.next_iter += 1;
        let mem = (self.memtables.active.len() > 0).then_some(self.memtables.active_id());
        let imm = self
            .memtables
            .immutable()
            .filter(|imm| imm.len() > 0)
            .and(self.memtables.immutable_id());
        let iter = EngineIter::new(
            &self.opt,
            [mem, imm],
            self.versions.current().clone(),
            seq,
            id.0.wrapping_mul(0x9E37_79B9_7F4A_7C15),
            bounds,
            read,
        );
        for &pinned in iter.pinned() {
            self.memtables.pin(pinned);
        }
        self.reads.iters.insert(id, iter);
        ox.respond(op, Ok(Response::Iterator(id)));
    }

    pub(super) fn begin_iter_step(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        id: IterId,
        step: IterStep,
    ) {
        let Some(iter) = self.reads.iters.get_mut(&id) else {
            let e = Error::new(ErrorKind::InvalidArgument, "no such iterator");
            ox.respond(op, Err(e));
            return;
        };
        if iter.in_flight.is_some() {
            let e = Error::new(
                ErrorKind::InvalidArgument,
                "the iterator has a step in flight",
            );
            ox.respond(op, Err(e));
            return;
        }
        let polled = match step {
            IterStep::SeekFirst => iter.poll_seek_first(&self.memtables),
            IterStep::SeekLast => iter.poll_seek_last(&self.memtables),
            IterStep::Seek(key) => iter.poll_seek(&key, &self.memtables),
            IterStep::Next {
                max_entries,
                max_bytes,
            } => iter.begin_batch(max_entries, max_bytes, true, &self.memtables),
            IterStep::Prev {
                max_entries,
                max_bytes,
            } => iter.begin_batch(max_entries, max_bytes, false, &self.memtables),
        };
        iter.in_flight = Some(op);
        self.drive_iter(ox, id, polled);
    }

    fn drive_iter(&mut self, ox: &mut Outbox, id: IterId, mut poll: Poll) {
        loop {
            match poll {
                Ok(()) => match self.finish_iter_step(ox, id) {
                    Some(next) => poll = next,
                    None => return,
                },
                Err(need) => {
                    let Some(read) = self.reads.iters.get(&id).map(|iter| iter.read) else {
                        return;
                    };
                    match self.await_need(ox, Waiter::Iter(id), &need, read) {
                        Ok(Awaited::Ready(supplied)) => {
                            let Some(iter) = self.reads.iters.get_mut(&id) else {
                                return;
                            };
                            poll = iter.supply(Ok(supplied), &self.memtables);
                        }
                        Ok(Awaited::Parked) => return,
                        Err(e) => {
                            self.fail_iter_step(ox, id, &e);
                            return;
                        }
                    }
                }
            }
        }
    }

    pub(super) fn resume_iter(&mut self, ox: &mut Outbox, id: IterId, supplied: Result<Supplied>) {
        let Some(iter) = self.reads.iters.get_mut(&id) else {
            return;
        };
        let poll = iter.supply(supplied, &self.memtables);
        self.drive_iter(ox, id, poll);
    }

    fn finish_iter_step(&mut self, ox: &mut Outbox, id: IterId) -> Option<Poll> {
        let iter = self.reads.iters.get_mut(&id)?;
        let op = iter.in_flight?;
        let samples = iter.take_samples();
        let stepped = iter.stepped(&self.memtables);
        let candidates: Vec<_> = if samples.is_empty() {
            Vec::new()
        } else {
            let version = self.versions.current();
            samples
                .iter()
                .filter_map(|key| version.sample_read(key.as_key()))
                .collect()
        };
        let more = match stepped {
            Stepped::More(poll) => Some(poll),
            Stepped::Done(result) => {
                if let Some(iter) = self.reads.iters.get_mut(&id) {
                    iter.in_flight = None;
                }
                ox.respond(op, result);
                None
            }
        };
        for candidate in candidates {
            self.note_seek(ox, Some(candidate));
        }
        more
    }

    pub(super) fn fail_iter_step(&mut self, ox: &mut Outbox, id: IterId, e: &Error) {
        if let Some(op) = self.reads.iters.get_mut(&id).and_then(|iter| {
            iter.stop_with(e.clone());
            iter.in_flight.take()
        }) {
            ox.respond(op, Err(e.clone()));
        }
    }
}
