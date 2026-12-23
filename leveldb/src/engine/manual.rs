use crate::engine::core::{Core, OpId, Response};
use crate::engine::outbox::Outbox;
use crate::util::cmp::KeyOrder;
use crate::util::key_types::{InternalKeyBuf, ValueType};
use crate::util::types::SequenceNumber;
use crate::versions::Versions;
use crate::versions::compaction::{Compaction, Stretch};
use crate::versions::files::total_size;
use crate::versions::level::Level;
use crate::versions::version::Version;

const PIECES_PER_FULL_PIECE: usize = 2;

struct LevelSweep {
    from: Option<InternalKeyBuf>,
    to: InternalKeyBuf,
    pieces: usize,
}

/// The way of a manual compaction down the levels. The levels it empties are fixed when it starts,
/// and the last key and number of pieces of each level when it gets there, so writes that arrive
/// meanwhile cannot keep it going.
struct Sweep {
    level: Level,
    last_level: Level,
    in_level: Option<LevelSweep>,
}

pub(super) struct Manual {
    op: OpId,
    from: Option<InternalKeyBuf>,
    to: Option<InternalKeyBuf>,
    flush_target: u64,
    sweep: Option<Sweep>,
}

impl Manual {
    pub(super) fn op(&self) -> OpId {
        self.op
    }

    fn plan(&self, version: &Version) -> Sweep {
        let from = self.from.as_ref().map(|key| key.as_key().user_key());
        let to = self.to.as_ref().map(|key| key.as_key().user_key());
        let last_level = Level::all()
            .zip(Level::all().skip(1))
            .filter(|(_, level)| version.overlap_in_level(*level, from, to))
            .last()
            .map_or(Level::ZERO, |(above, _)| above);
        Sweep {
            level: Level::ZERO,
            last_level,
            in_level: None,
        }
    }

    fn enter_level(
        &self,
        cmp: &KeyOrder,
        max_file_size: usize,
        version: &Version,
        level: Level,
    ) -> Option<LevelSweep> {
        let files = version.overlapping_inputs(
            level,
            self.from.as_ref().map(InternalKeyBuf::as_key),
            self.to.as_ref().map(InternalKeyBuf::as_key),
        );
        let largest = &files.last()?.largest;
        let to = match &self.to {
            Some(to) if !ends_before(cmp, largest, to) => to,
            _ => largest,
        };
        let full_pieces = total_size(&files).div_ceil(max_file_size.max(1));
        Some(LevelSweep {
            from: self.from.clone(),
            to: to.clone(),
            pieces: full_pieces.saturating_mul(PIECES_PER_FULL_PIECE),
        })
    }

    fn next_piece(
        &mut self,
        cmp: &KeyOrder,
        max_file_size: usize,
        versions: &mut Versions,
    ) -> Option<Compaction> {
        let mut sweep = match self.sweep.take() {
            Some(sweep) => sweep,
            None => self.plan(versions.current()),
        };
        let mut piece = None;
        while piece.is_none() && sweep.level <= sweep.last_level {
            if sweep.level == Level::ZERO {
                let everything = Stretch {
                    from: self.from.as_ref().map(InternalKeyBuf::as_key),
                    to: self.to.as_ref().map(InternalKeyBuf::as_key),
                    pieces: 1,
                };
                piece = versions.compact_range(Level::ZERO, everything);
            } else {
                if sweep.in_level.is_none() {
                    sweep.in_level =
                        self.enter_level(cmp, max_file_size, versions.current(), sweep.level);
                }
                if let Some(rest) = &mut sweep.in_level {
                    piece = rest.next_piece(sweep.level, versions);
                    if rest.is_done(cmp) {
                        sweep.in_level = None;
                    }
                }
            }
            if sweep.in_level.is_none() {
                match sweep.level.next() {
                    Some(next) => sweep.level = next,
                    None => break,
                }
            }
        }
        self.sweep = Some(sweep);
        piece
    }
}

impl LevelSweep {
    fn next_piece(&mut self, level: Level, versions: &mut Versions) -> Option<Compaction> {
        let rest = Stretch {
            from: self.from.as_ref().map(InternalKeyBuf::as_key),
            to: Some(self.to.as_key()),
            pieces: self.pieces,
        };
        let piece = versions.compact_range(level, rest);
        self.pieces = self.pieces.saturating_sub(1);
        match piece.as_ref().and_then(|piece| piece.inputs().level.last()) {
            Some(last) => self.from = Some(last.largest.clone()),
            None => self.pieces = 0,
        }
        piece
    }

    fn is_done(&self, cmp: &KeyOrder) -> bool {
        self.pieces == 0
            || self
                .from
                .as_ref()
                .is_some_and(|from| !ends_before(cmp, from, &self.to))
    }
}

fn ends_before(cmp: &KeyOrder, key: &InternalKeyBuf, end: &InternalKeyBuf) -> bool {
    let (key, end) = (key.as_key().user_key(), end.as_key().user_key());
    cmp.compare(key.as_bytes(), end.as_bytes()).is_lt()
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
        while self.failed.is_none() {
            let Some(manual) = &self.background.manual else {
                let Some((op, from, to)) = self.background.manual_queue.pop_front() else {
                    return;
                };
                let flush_target = self.flush_target();
                self.background.manual = Some(Manual {
                    op,
                    from: from
                        .map(|k| InternalKeyBuf::new(&k, SequenceNumber::MAX, ValueType::Value)),
                    to: to.map(|k| {
                        InternalKeyBuf::new(&k, SequenceNumber::ZERO, ValueType::Deletion)
                    }),
                    flush_target,
                    sweep: None,
                });
                self.maybe_freeze(ox);
                continue;
            };
            if self.flush.flushed < manual.flush_target || !self.may_choose_compaction() {
                return;
            }
            if std::mem::take(&mut self.background.automatic_turn)
                && let Some(compaction) = self.automatic_between_pieces()
            {
                self.start_compaction(ox, compaction);
                return;
            }
            let Some(mut manual) = self.background.manual.take() else {
                return;
            };
            let piece =
                manual.next_piece(&self.opt.cmp, self.opt.max_file_size, &mut self.versions);
            let Some(piece) = piece else {
                ox.respond(manual.op, Ok(Response::Compacted));
                continue;
            };
            self.background.manual = Some(manual);
            self.background.automatic_turn = true;
            self.start_compaction(ox, piece);
            return;
        }
    }

    fn automatic_between_pieces(&mut self) -> Option<Compaction> {
        let sweep = self.background.manual.as_ref()?.sweep.as_ref();
        match sweep.map(|sweep| sweep.last_level) {
            Some(last_level) => self.versions.pick_compaction_down_to(last_level),
            None => self.versions.pick_compaction(),
        }
    }
}

#[cfg(test)]
mod tests;
