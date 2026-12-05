use crate::engine::core::{Core, OpId, Outbox, Output, Response};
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
            ox.out.push_back(Output::Done(op, Err(e)));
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
                let from = from
                    .map(|k| InternalKeyBuf::new(&k, SequenceNumber::MAX, ValueType::TypeValue));
                let to = to.map(|k| {
                    InternalKeyBuf::new(&k, SequenceNumber::ZERO, ValueType::TypeDeletion)
                });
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
                if manual.level > manual.last_level {
                    break;
                }
            }
            if let Some(compaction) = piece {
                self.start_compaction(ox, compaction);
                return;
            }
            let op = manual.op;
            self.background.manual = None;
            ox.out.push_back(Output::Done(op, Ok(Response::Compacted)));
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::Time;
    use crate::engine::core::{Engine, Input, OpId, Output, Request, Response};
    use crate::engine::driver::{MemHost, call, get, open, opts};
    use crate::engine::write_batch::WriteBatch;
    use crate::options::Options;

    fn small_buffer() -> Options {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        opt
    }

    fn key(i: usize) -> Vec<u8> {
        format!("key{i:05}").into_bytes()
    }

    fn put_many(driver: &mut MemHost, engine: &mut Engine, op: u64, keys: std::ops::Range<usize>) {
        let mut batch = WriteBatch::new();
        for i in keys {
            batch.put(&key(i), &[b'v'; 100]);
        }
        call(driver, engine, op, Request::Write { batch, sync: false }).unwrap();
    }

    fn compact(
        driver: &mut MemHost,
        engine: &mut Engine,
        op: u64,
        from: Option<usize>,
        to: Option<usize>,
    ) {
        let request = Request::CompactRange {
            from: from.map(key),
            to: to.map(key),
        };
        assert_eq!(
            call(driver, engine, op, request).unwrap(),
            Response::Compacted
        );
    }

    fn assert_all_readable(
        driver: &mut MemHost,
        engine: &mut Engine,
        keys: std::ops::Range<usize>,
    ) {
        for i in keys {
            assert_eq!(
                call(driver, engine, 1 << 30, get(&key(i))).unwrap(),
                Response::Value(Some(vec![b'v'; 100])),
                "key {i}"
            );
        }
    }

    #[test]
    fn test_compacting_an_empty_database_answers_at_once() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        compact(&mut driver, &mut engine, 1, None, None);
        assert_eq!(engine.level_file_count(), 0);
    }

    #[test]
    fn test_a_manual_compaction_flushes_the_memtable_first() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        put_many(&mut driver, &mut engine, 1, 0..50);
        assert_eq!(engine.level_file_count(), 0);
        compact(&mut driver, &mut engine, 2, None, None);
        assert!(engine.level_file_count() > 0);
        assert_all_readable(&mut driver, &mut engine, 0..50);
    }

    #[test]
    fn test_a_full_manual_compaction_empties_level_zero_and_keeps_every_key() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, small_buffer());
        for round in 0..6 {
            put_many(&mut driver, &mut engine, round, 0..300);
            call(&mut driver, &mut engine, 100 + round, Request::Flush).unwrap();
        }
        compact(&mut driver, &mut engine, 200, None, None);
        let counts = engine.level_file_counts();
        assert_eq!(counts[0], 0, "{counts:?}");
        assert!(counts[1..].iter().any(|n| *n > 0), "{counts:?}");
        assert_all_readable(&mut driver, &mut engine, 0..300);
    }

    #[test]
    fn test_a_bounded_manual_compaction_leaves_tables_outside_the_range_alone() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        for (round, keys) in [(0, 0..100), (1, 0..100), (2, 5000..5100)] {
            put_many(&mut driver, &mut engine, round, keys);
            call(&mut driver, &mut engine, 10 + round, Request::Flush).unwrap();
        }
        let before = engine.version_files();
        let untouched = before.iter().copied().max().unwrap();
        compact(&mut driver, &mut engine, 5, Some(0), Some(99));
        let after = engine.version_files();
        assert!(after.contains(&untouched), "{before:?} {after:?}");
        assert_ne!(after, before);
        assert_eq!(engine.level_file_counts()[0], 0);
        assert_all_readable(&mut driver, &mut engine, 0..100);
        assert_all_readable(&mut driver, &mut engine, 5000..5100);
    }

    #[test]
    fn test_queued_manual_compactions_are_all_answered_in_order() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        put_many(&mut driver, &mut engine, 1, 0..50);
        for op in [10, 11, 12] {
            let request = Request::CompactRange {
                from: None,
                to: None,
            };
            engine.handle(Time::ZERO, Input::Request(OpId(op), request));
        }
        let outputs = driver.run(&mut engine);
        let answered: Vec<u64> = outputs
            .iter()
            .filter_map(|output| match output {
                Output::Done(OpId(op), Ok(Response::Compacted)) => Some(*op),
                _ => None,
            })
            .collect();
        assert_eq!(answered, [10, 11, 12]);
    }

    #[test]
    fn test_a_manual_compaction_over_a_range_with_no_data_does_nothing() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        put_many(&mut driver, &mut engine, 1, 0..50);
        call(&mut driver, &mut engine, 2, Request::Flush).unwrap();
        let before = engine.version_files();
        compact(&mut driver, &mut engine, 3, Some(9000), Some(9100));
        assert_eq!(engine.version_files(), before);
    }
}
