use crate::engine::core::{Core, OpId, Outbox, Response};
use crate::engine::needs::{Awaited, Waiter};
use crate::engine::sansio::Supplied;
use crate::options::ReadOptions;
use crate::util::error::Result;
use crate::util::key_types::LookupKey;
use crate::versions::files::FileMetaHandle;
use crate::versions::get::{GetOp, GetStep};
use crate::versions::level::Level;
use crate::versions::version::Version;

use std::sync::Arc;

impl Core {
    pub(super) fn begin_table_get(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        lookup_key: LookupKey,
        read: ReadOptions,
    ) {
        let version = self.versions.current().clone();
        let mut get = GetOp::start(lookup_key);
        let step = Ok(get.poll(&version));
        self.drive_get(ox, op, (get, version, read), step);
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
        id: OpId,
        (mut get, version, read): (GetOp, Arc<Version>, ReadOptions),
        mut step: Result<GetStep>,
    ) {
        loop {
            match step {
                Err(e) => {
                    ox.respond(id, Err(e));
                    return;
                }
                Ok(GetStep::Done(value, stats)) => {
                    ox.respond(id, Ok(Response::Value(value)));
                    self.note_seek(ox, stats.file);
                    return;
                }
                Ok(GetStep::Need(need)) => {
                    match self.await_need(ox, Waiter::Get(id), &need, read) {
                        Ok(Awaited::Ready(supplied)) => {
                            step = get.supply(Ok(supplied), &version);
                        }
                        Ok(Awaited::Parked) => {
                            self.reads.gets.insert(id, (get, version, read));
                            return;
                        }
                        Err(e) => {
                            ox.respond(id, Err(e));
                            return;
                        }
                    }
                }
            }
        }
    }

    pub(super) fn resume_get(&mut self, ox: &mut Outbox, id: OpId, supplied: Result<Supplied>) {
        let Some((mut get, version, read)) = self.reads.gets.remove(&id) else {
            return;
        };
        let step = get.supply(supplied, &version);
        self.drive_get(ox, id, (get, version, read), step);
    }
}
