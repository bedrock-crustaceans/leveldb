use crate::engine::core::{Core, OpId, Response};
use crate::engine::outbox::Outbox;
use crate::util::error::{Error, ErrorKind};
use crate::util::key_types::{InternalKeyBuf, UserKey, ValueType};
use crate::util::types::SequenceNumber;
use crate::versions::level::Level;

pub(super) struct Manual {
    op: OpId,
    from: Option<InternalKeyBuf>,
    to: Option<InternalKeyBuf>,
    last_level: Level,
    level: Level,
    flush_target: u64,
}

impl Manual {
    pub(super) fn op(&self) -> OpId {
        self.op
    }
}

impl Core {
    pub(super) fn begin_manual(
        &mut self,
        ox: &mut Outbox,
        op: OpId,
        from: Option<Vec<u8>>,
        to: Option<Vec<u8>>,
    ) {
        if let Some(e) = self.failed.clone() {
            ox.respond(op, Err(e));
            return;
        }
        self.background.manual_queue.push_back((op, from, to));
        self.advance_manual(ox);
    }

    pub(super) fn advance_manual(&mut self, ox: &mut Outbox) {
        loop {
            if self.failed.is_some() {
                return;
            }
            if self.background.manual.is_none() {
                let Some((op, from, to)) = self.background.manual_queue.pop_front() else {
                    return;
                };
                let mut last_level = Level::ZERO;
                {
                    let version = self.versions.current();
                    for (above, level) in Level::all().zip(Level::all().skip(1)) {
                        if version.overlap_in_level(
                            level,
                            from.as_deref().map(UserKey::from_bytes),
                            to.as_deref().map(UserKey::from_bytes),
                        ) {
                            last_level = above;
                        }
                    }
                }
                let from =
                    from.map(|k| InternalKeyBuf::new(&k, SequenceNumber::MAX, ValueType::Value));
                let to =
                    to.map(|k| InternalKeyBuf::new(&k, SequenceNumber::ZERO, ValueType::Deletion));
                let flush_target = self.flush_target();
                self.background.manual = Some(Manual {
                    op,
                    from,
                    to,
                    last_level,
                    level: Level::ZERO,
                    flush_target,
                });
                self.maybe_freeze(ox);
                continue;
            }
            let Some(manual) = self.background.manual.as_mut() else {
                let e = Error::new(ErrorKind::Internal, "a manual compaction is not running");
                self.latch_failure(ox, &e);
                return;
            };
            if self.flush.flushed < manual.flush_target || self.background.compaction.is_some() {
                return;
            }
            let mut piece = None;
            while manual.level <= manual.last_level {
                piece = self.versions.compact_range(
                    manual.level,
                    manual.from.as_ref().map(InternalKeyBuf::as_key),
                    manual.to.as_ref().map(InternalKeyBuf::as_key),
                );
                if piece.is_some() {
                    break;
                }
                match manual.level.next() {
                    Some(next) => manual.level = next,
                    None => break,
                }
            }
            if let Some(compaction) = piece {
                self.start_compaction(ox, compaction);
                return;
            }
            let op = manual.op;
            self.background.manual = None;
            ox.respond(op, Ok(Response::Compacted));
        }
    }
}

#[cfg(test)]
mod tests;
