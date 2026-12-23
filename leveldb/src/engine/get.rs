use crate::engine::core::{Core, OpId, Response};
use crate::engine::needs::{Awaited, PendingGet, ReadId, Waiter};
use crate::engine::outbox::Outbox;
use crate::options::ReadOptions;
use crate::util::error::Result;
use crate::util::key_types::LookupKey;
use crate::util::poll_cursor::Supplied;
use crate::versions::files::FileMetaHandle;
use crate::versions::get::{GetOp, GetStep};
use crate::versions::level::Level;

impl Core {
    pub(super) fn begin_table_get(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        lookup_key: LookupKey,
        read: ReadOptions,
    ) {
        let version = self.versions.current().clone();
        let mut get = GetOp::start(lookup_key, self.versions.l0_ordered_from());
        let step = Ok(get.poll(&version));
        let id = self.reads.next_read_id();
        let pending = PendingGet {
            id,
            get,
            version,
            read,
        };
        self.drive_get(ox, op, pending, step);
    }

    pub(super) fn note_seek(
        &mut self,
        ox: &mut Outbox,
        candidate: Option<(FileMetaHandle, Level)>,
    ) {
        if let Some((file, level)) = candidate {
            self.versions.charge_seek(&file, level);
            self.maybe_compact(ox);
        }
    }

    fn drive_get(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        mut pending: PendingGet,
        mut step: Result<GetStep>,
    ) {
        loop {
            match step {
                Err(e) => {
                    ox.respond(op, Err(e));
                    return;
                }
                Ok(GetStep::Done(value, stats)) => {
                    ox.respond(op, Ok(Response::Value(value)));
                    self.note_seek(ox, stats.file);
                    return;
                }
                Ok(GetStep::Need(need)) => {
                    let waiter = Waiter::Get(op, pending.id);
                    match self.await_need(ox, waiter, &need, pending.read) {
                        Ok(Awaited::Ready(supplied)) => {
                            step = pending.get.supply(Ok(supplied), &pending.version);
                        }
                        Ok(Awaited::Parked) => {
                            self.reads.gets.insert(op, pending);
                            return;
                        }
                        Err(e) => {
                            ox.respond(op, Err(e));
                            return;
                        }
                    }
                }
            }
        }
    }

    pub(super) fn resume_get(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        id: ReadId,
        supplied: Result<Supplied>,
    ) {
        let Some(mut pending) = self.reads.take_get(op, id) else {
            return;
        };
        let step = pending.get.supply(supplied, &pending.version);
        self.drive_get(ox, op, pending, step);
    }
}
