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
        for parked in std::mem::take(&mut self.parked) {
            if flush && matches!(parked.request, Request::Flush) {
                self.flush
                    .flush_waiters
                    .push((parked.op, self.flush.frozen + 1));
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
            ox.out.push_back(Output::Done(
                waiter,
                Ok(crate::engine::core::Response::Flushed),
            ));
        }
        ox.close_open_handles();
        ox.issue(Waiting::Close(op), IoRequest::Unlock);
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::core::{Engine, Input, IterId, IterStep, OpId, Output, Request, Response};
    use crate::engine::driver::{MemHost, call, get, open, opts, put};
    use crate::engine::work::JobKind;
    use crate::engine::write_batch::WriteBatch;
    use crate::options::Options;
    use crate::util::error::{ErrorKind, Result};
    use crate::versions::filename::ParsedName;
    use std::collections::BTreeMap;

    fn submit(engine: &mut Engine, id: u64, request: Request) {
        engine.handle(std::time::Instant::now(), Input::Request(OpId(id), request));
    }

    fn answer(outputs: &[Output], id: u64) -> Option<&Result<Response>> {
        outputs.iter().find_map(|output| match output {
            Output::Done(op, result) if *op == OpId(id) => Some(result),
            _ => None,
        })
    }

    fn is_closed_error(result: Option<&Result<Response>>) -> bool {
        matches!(result, Some(Err(e)) if e.kind() == ErrorKind::Closed)
    }

    fn is_closed(result: Option<&Result<Response>>) -> bool {
        matches!(result, Some(Ok(Response::Closed)))
    }

    fn is_written(result: Option<&Result<Response>>) -> bool {
        matches!(result, Some(Ok(Response::Written)))
    }

    fn is_flushed(result: Option<&Result<Response>>) -> bool {
        matches!(result, Some(Ok(Response::Flushed)))
    }

    fn assert_released(driver: &MemHost) {
        assert!(!driver.locked, "the lock was not released");
        assert!(
            driver.io_after_unlock.is_empty(),
            "I/O after unlock: {:?}",
            driver.io_after_unlock
        );
        assert!(driver.deferred.is_empty());
    }

    fn table_count(driver: &MemHost) -> usize {
        driver
            .files
            .keys()
            .filter(|file| matches!(file, ParsedName::Table(_)))
            .count()
    }

    fn reopened_values(driver: &mut MemHost, keys: &[&[u8]]) -> Vec<Option<Vec<u8>>> {
        driver.defer = false;
        driver.hold = None;
        driver.held.clear();
        let mut engine = open(driver, opts());
        keys.iter()
            .zip(1000_u64..)
            .map(
                |(key, id)| match call(driver, &mut engine, id, get(key)).unwrap() {
                    Response::Value(value) => value,
                    other => panic!("unexpected {other:?}"),
                },
            )
            .collect()
    }

    #[test]
    fn test_close_after_a_write_and_a_flush_back_to_back_answers_all_before_unlocking() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        submit(&mut engine, 1, put(b"a", b"1"));
        submit(&mut engine, 2, Request::Flush);
        submit(&mut engine, 3, Request::Close { flush: true });
        let outputs = driver.run(&mut engine);
        assert!(is_written(answer(&outputs, 1)));
        assert!(is_flushed(answer(&outputs, 2)));
        assert!(is_closed(answer(&outputs, 3)));
        assert_released(&driver);
        assert_eq!(table_count(&driver), 1);
        assert_eq!(reopened_values(&mut driver, &[b"a"]), [Some(b"1".to_vec())]);
    }

    #[test]
    fn test_close_flushes_for_a_flush_waiter_that_arrived_before_it() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        driver.defer = true;
        submit(&mut engine, 2, Request::Flush);
        let mut outputs = driver.run(&mut engine);
        submit(&mut engine, 3, Request::Close { flush: true });
        outputs.extend(driver.run(&mut engine));
        outputs.extend(driver.complete_all_deferred(&mut engine));
        assert!(is_flushed(answer(&outputs, 2)));
        assert!(is_closed(answer(&outputs, 3)));
        assert_released(&driver);
        assert_eq!(reopened_values(&mut driver, &[b"a"]), [Some(b"1".to_vec())]);
    }

    #[test]
    fn test_close_answers_a_parked_flush_when_the_pending_write_adds_nothing() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        driver.defer = true;
        submit(
            &mut engine,
            1,
            Request::Write {
                batch: WriteBatch::new(),
                sync: false,
            },
        );
        let mut outputs = driver.run(&mut engine);
        submit(&mut engine, 2, Request::Flush);
        outputs.extend(driver.run(&mut engine));
        submit(&mut engine, 3, Request::Close { flush: true });
        outputs.extend(driver.run(&mut engine));
        outputs.extend(driver.complete_all_deferred(&mut engine));
        assert!(answer(&outputs, 2).is_some());
        assert!(is_closed(answer(&outputs, 3)));
    }

    #[test]
    fn test_close_without_flush_fails_a_flush_waiter_and_leaves_the_data_in_the_log() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        driver.defer = true;
        submit(&mut engine, 2, Request::Flush);
        let mut outputs = driver.run(&mut engine);
        submit(&mut engine, 3, Request::Close { flush: false });
        outputs.extend(driver.run(&mut engine));
        assert!(is_closed_error(answer(&outputs, 2)));
        assert!(answer(&outputs, 3).is_none());
        outputs.extend(driver.complete_all_deferred(&mut engine));
        assert!(is_closed(answer(&outputs, 3)));
        assert_released(&driver);
        assert_eq!(table_count(&driver), 0);
        assert_eq!(reopened_values(&mut driver, &[b"a"]), [Some(b"1".to_vec())]);
    }

    #[test]
    fn test_close_completes_the_write_in_flight_and_the_queued_ones() {
        for flush in [true, false] {
            let mut driver = MemHost::new();
            let mut engine = open(&mut driver, opts());
            driver.defer = true;
            submit(&mut engine, 1, put(b"a", b"1"));
            let mut outputs = driver.run(&mut engine);
            submit(&mut engine, 2, put(b"b", b"2"));
            submit(&mut engine, 3, put(b"c", b"3"));
            outputs.extend(driver.run(&mut engine));
            submit(&mut engine, 4, Request::Close { flush });
            outputs.extend(driver.run(&mut engine));
            assert!(answer(&outputs, 1).is_none());
            assert!(answer(&outputs, 4).is_none());
            outputs.extend(driver.complete_all_deferred(&mut engine));
            for id in 1..=3 {
                assert!(is_written(answer(&outputs, id)), "write {id}");
            }
            assert!(is_closed(answer(&outputs, 4)));
            assert_released(&driver);
            assert_eq!(table_count(&driver) > 0, flush);
            assert_eq!(
                reopened_values(&mut driver, &[b"a", b"b", b"c"]),
                [
                    Some(b"1".to_vec()),
                    Some(b"2".to_vec()),
                    Some(b"3".to_vec())
                ]
            );
        }
    }

    #[test]
    fn test_close_fails_queued_writes_stalled_on_a_full_level_zero() {
        for flush in [true, false] {
            let mut driver = MemHost::new();
            driver.hold = Some(JobKind::Compaction);
            let mut engine = open(&mut driver, small_buffer());
            let write = |round: u64| {
                let mut batch = WriteBatch::new();
                batch.put(
                    format!("key{:05}", round % 50).as_bytes(),
                    format!("v{round}-{}", "p".repeat(200)).as_bytes(),
                );
                Request::Write { batch, sync: false }
            };
            let mut round = 0_u64;
            loop {
                submit(&mut engine, round, write(round));
                let outputs = driver.run(&mut engine);
                if answer(&outputs, round).is_none() {
                    break;
                }
                round += 1;
                assert!(round < 100_000, "level zero never filled");
            }
            let blocked = round;
            submit(&mut engine, blocked + 1, write(blocked + 1));
            let mut outputs = driver.run(&mut engine);
            submit(&mut engine, 1_000_000, Request::Close { flush });
            outputs.extend(driver.run(&mut engine));
            assert!(is_closed_error(answer(&outputs, blocked)));
            assert!(is_closed_error(answer(&outputs, blocked + 1)));
            assert!(is_closed(answer(&outputs, 1_000_000)));
            assert!(driver.release_jobs(&mut engine).is_empty());
            assert_released(&driver);
            let keys: Vec<String> = (0..blocked.min(50)).map(|i| format!("key{i:05}")).collect();
            let refs: Vec<&[u8]> = keys.iter().map(String::as_bytes).collect();
            assert!(
                reopened_values(&mut driver, &refs)
                    .iter()
                    .all(Option::is_some)
            );
        }
    }

    #[test]
    fn test_close_fails_idle_waiters_manual_compactions_and_later_requests() {
        for flush in [true, false] {
            let mut driver = MemHost::new();
            let mut engine = open(&mut driver, opts());
            call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
            driver.defer = true;
            let range = || Request::CompactRange {
                from: None,
                to: None,
            };
            submit(&mut engine, 2, range());
            submit(&mut engine, 3, range());
            submit(&mut engine, 4, Request::WaitIdle);
            let mut outputs = driver.run(&mut engine);
            submit(&mut engine, 5, Request::Close { flush });
            submit(&mut engine, 6, get(b"a"));
            submit(&mut engine, 7, Request::Close { flush });
            outputs.extend(driver.run(&mut engine));
            for id in [2, 3, 4, 6, 7] {
                assert!(is_closed_error(answer(&outputs, id)), "op {id}");
            }
            assert!(answer(&outputs, 5).is_none());
            outputs.extend(driver.complete_all_deferred(&mut engine));
            assert!(is_closed(answer(&outputs, 5)));
            submit(&mut engine, 8, get(b"a"));
            outputs.extend(driver.run(&mut engine));
            assert!(is_closed_error(answer(&outputs, 8)));
            assert_released(&driver);
            assert_eq!(reopened_values(&mut driver, &[b"a"]), [Some(b"1".to_vec())]);
        }
    }

    #[test]
    fn test_close_fails_an_iterator_step_in_flight_and_waits_for_its_read() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        call(&mut driver, &mut engine, 2, Request::Close { flush: true }).unwrap();
        let mut engine = open(&mut driver, opts());
        let new = Request::NewIterator {
            lower: None,
            upper: None,
            snapshot: None,
            options: crate::ReadOptions::default(),
        };
        let Response::Iterator(id) = call(&mut driver, &mut engine, 3, new).unwrap() else {
            panic!("expected an iterator");
        };
        driver.defer = true;
        let step = Request::Iter {
            id: IterId(id.0),
            step: IterStep::SeekFirst,
        };
        submit(&mut engine, 4, step);
        let mut outputs = driver.run(&mut engine);
        assert!(!driver.deferred.is_empty(), "the step needed a read");
        submit(&mut engine, 5, Request::Close { flush: false });
        outputs.extend(driver.run(&mut engine));
        assert!(is_closed_error(answer(&outputs, 4)));
        assert!(answer(&outputs, 5).is_none());
        outputs.extend(driver.complete_all_deferred(&mut engine));
        assert!(is_closed(answer(&outputs, 5)));
        assert_released(&driver);
    }

    #[test]
    fn test_a_close_without_flush_abandons_the_flush_job_and_a_late_report_is_ignored() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        driver.hold = Some(JobKind::Flush);
        submit(&mut engine, 2, Request::Flush);
        driver.run(&mut engine);
        let (id, job) = driver.held.remove(0);
        let report = job.run();
        submit(&mut engine, 3, Request::Close { flush: false });
        let outputs = driver.run(&mut engine);
        assert_eq!(driver.abandoned, vec![id]);
        assert!(is_closed(answer(&outputs, 3)));
        engine.handle(std::time::Instant::now(), Input::Work(id, report));
        assert!(driver.run(&mut engine).is_empty());
        assert_released(&driver);
    }

    #[test]
    fn test_close_waits_for_a_flush_job_only_when_it_flushes() {
        for flush in [true, false] {
            let mut driver = MemHost::new();
            let mut engine = open(&mut driver, opts());
            call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
            driver.hold = Some(JobKind::Flush);
            submit(&mut engine, 2, Request::Flush);
            let mut outputs = driver.run(&mut engine);
            assert_eq!(driver.held.len(), 1);
            let job = driver.held[0].0;
            submit(&mut engine, 3, Request::Close { flush });
            outputs.extend(driver.run(&mut engine));
            assert_eq!(driver.abandoned, if flush { vec![] } else { vec![job] });
            assert_eq!(answer(&outputs, 3).is_some(), !flush);
            outputs.extend(driver.release_jobs(&mut engine));
            assert!(is_closed(answer(&outputs, 3)));
            assert_eq!(is_flushed(answer(&outputs, 2)), flush);
            assert_released(&driver);
            assert_eq!(table_count(&driver) == 1, flush);
            assert_eq!(reopened_values(&mut driver, &[b"a"]), [Some(b"1".to_vec())]);
        }
    }

    fn small_buffer() -> Options {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        opt.max_file_size = 8192;
        opt
    }

    #[test]
    fn test_close_does_not_wait_for_a_running_compaction_job() {
        for flush in [true, false] {
            let mut driver = MemHost::new();
            driver.hold = Some(JobKind::Compaction);
            let mut engine = open(&mut driver, small_buffer());
            let mut acknowledged = BTreeMap::new();
            let mut round = 0_u64;
            while driver.held.is_empty() {
                let key = format!("key{:05}", round % 300);
                let text = format!("v{round}-{}", "p".repeat(40));
                let mut batch = WriteBatch::new();
                batch.put(key.as_bytes(), text.as_bytes());
                let request = Request::Write { batch, sync: false };
                call(&mut driver, &mut engine, round, request).unwrap();
                acknowledged.insert(key, text);
                round += 1;
            }
            let job = driver.held[0].0;
            submit(&mut engine, 1_000_000, Request::Close { flush });
            let outputs = driver.run(&mut engine);
            assert_eq!(driver.abandoned, vec![job]);
            assert!(driver.held.is_empty());
            assert!(is_closed(answer(&outputs, 1_000_000)));
            let late = driver.release_jobs(&mut engine);
            assert!(late.is_empty());
            assert_released(&driver);
            let keys: Vec<&[u8]> = acknowledged.keys().map(String::as_bytes).collect();
            let expected: Vec<_> = acknowledged
                .values()
                .map(|text| Some(text.clone().into_bytes()))
                .collect();
            assert_eq!(reopened_values(&mut driver, &keys), expected);
        }
    }

    #[test]
    fn test_close_completes_one_storage_request_at_a_time_in_any_order() {
        for from_the_back in [false, true] {
            let mut driver = MemHost::new();
            let mut engine = open(&mut driver, opts());
            driver.defer = true;
            submit(&mut engine, 1, put(b"a", b"1"));
            let mut outputs = driver.run(&mut engine);
            submit(&mut engine, 2, Request::Close { flush: true });
            outputs.extend(driver.run(&mut engine));
            while !driver.deferred.is_empty() {
                assert!(answer(&outputs, 2).is_none(), "closed with I/O in flight");
                let index = if from_the_back {
                    driver.deferred.len() - 1
                } else {
                    0
                };
                outputs.extend(driver.complete_deferred(&mut engine, index));
            }
            assert!(is_written(answer(&outputs, 1)));
            assert!(is_closed(answer(&outputs, 2)));
            assert_released(&driver);
            assert_eq!(reopened_values(&mut driver, &[b"a"]), [Some(b"1".to_vec())]);
        }
    }

    #[test]
    fn test_close_with_a_failing_flush_unlocks_and_reports_the_error() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        driver.fail_appends_matching = Some(|file| matches!(file, ParsedName::Table(_)));
        submit(&mut engine, 2, Request::Close { flush: true });
        let outputs = driver.run(&mut engine);
        assert!(matches!(answer(&outputs, 2), Some(Err(e)) if e.kind() == ErrorKind::Io));
        assert_released(&driver);
        driver.fail_appends_matching = None;
        assert_eq!(reopened_values(&mut driver, &[b"a"]), [Some(b"1".to_vec())]);
    }

    #[test]
    fn test_a_failed_open_needs_no_close_and_keeps_its_error() {
        let mut driver = MemHost::new();
        let mut engine = Engine::open(Options::default(), std::time::Instant::now()).unwrap();
        driver.run(&mut engine);
        assert!(!engine.is_opening() && !engine.is_ready() && !engine.is_closed());
        assert!(!engine.needs_close());
        let error = engine.open_error().cloned().unwrap();
        submit(&mut engine, 1, Request::Flush);
        assert!(matches!(answer(&driver.run(&mut engine), 1), Some(Err(e)) if *e == error));
    }

    fn assert_open_aborted(outputs: &[Output], close: u64) {
        assert!(outputs.iter().any(
            |output| matches!(output, Output::Ready(Err(e)) if e.kind() == ErrorKind::Closed)
        ));
        assert!(is_closed(answer(outputs, close)));
    }

    #[test]
    fn test_a_close_made_while_opening_aborts_the_open_and_fails_what_was_queued() {
        let mut driver = MemHost::new();
        let mut engine = Engine::open(opts(), std::time::Instant::now()).unwrap();
        submit(&mut engine, 1, put(b"a", b"1"));
        assert!(engine.is_opening() && engine.needs_close());
        submit(&mut engine, 2, Request::Close { flush: false });
        assert!(engine.is_opening() && !engine.needs_close());
        submit(&mut engine, 3, Request::Flush);
        let outputs = driver.run(&mut engine);
        assert_open_aborted(&outputs, 2);
        assert!(is_closed_error(answer(&outputs, 1)));
        assert!(is_closed_error(answer(&outputs, 3)));
        assert!(engine.is_closed() && !engine.is_ready() && engine.open_error().is_none());
        assert!(driver.files.is_empty());
        submit(&mut engine, 4, Request::Flush);
        assert!(is_closed_error(answer(&driver.run(&mut engine), 4)));
        assert_released(&driver);
    }

    #[test]
    fn test_a_close_made_mid_recovery_stops_at_the_next_completion_and_unlocks() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        drop(engine);
        driver.locked = false;
        let before = driver.files.clone();

        driver.defer = true;
        let mut engine = Engine::open(opts(), std::time::Instant::now()).unwrap();
        driver.run(&mut engine);
        driver.complete_deferred(&mut engine, 0);
        submit(&mut engine, 2, put(b"b", b"2"));
        submit(&mut engine, 3, Request::Close { flush: true });
        assert!(engine.is_opening());
        let mut outputs = driver.complete_deferred(&mut engine, 0);
        outputs.extend(driver.complete_all_deferred(&mut engine));
        assert_open_aborted(&outputs, 3);
        assert!(is_closed_error(answer(&outputs, 2)));
        assert!(engine.is_closed());
        assert_eq!(driver.files, before);
        assert_released(&driver);
    }

    #[test]
    fn test_a_close_made_while_recovery_builds_a_table_abandons_the_job() {
        use crate::engine::work::JobKind;
        let mut big = opts();
        big.write_buffer_size = 64 << 20;
        let value = vec![5u8; 10 * 1024];
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, big.clone());
        for i in 0..40_u64 {
            let key = format!("key{i:03}");
            call(&mut driver, &mut engine, i, put(key.as_bytes(), &value)).unwrap();
        }
        drop(engine);
        driver.locked = false;
        let before = driver.files.clone();

        let mut small = big;
        small.write_buffer_size = 64 * 1024;
        driver.hold = Some(JobKind::Flush);
        let mut engine = Engine::open(small, std::time::Instant::now()).unwrap();
        assert!(driver.run(&mut engine).is_empty());
        assert_eq!(driver.held.len(), 1);
        submit(&mut engine, 500, Request::Close { flush: false });
        let outputs = driver.run(&mut engine);
        assert_open_aborted(&outputs, 500);
        assert!(driver.held.is_empty());
        assert_eq!(driver.abandoned.len(), 1);
        assert!(engine.is_closed());
        assert_eq!(driver.files, before);
        assert_released(&driver);
    }

    #[test]
    fn test_a_close_made_while_waiting_to_retry_the_lock_ends_without_unlocking() {
        let mut driver = MemHost::new();
        driver.locked = true;
        let start = std::time::Instant::now();
        let options = opts().lock_retry(std::time::Duration::from_secs(5));
        let mut engine = Engine::open(options, start).unwrap();
        while let Some(output) = engine.poll() {
            if let Output::Io(id, request) = output {
                let result = driver.execute_for_test(request);
                engine.handle(start, Input::Completed(id, result));
            }
        }
        assert!(engine.deadline().is_some());
        submit(&mut engine, 1, Request::Close { flush: false });
        let outputs: Vec<Output> = std::iter::from_fn(|| engine.poll()).collect();
        assert_open_aborted(&outputs, 1);
        assert!(engine.is_closed() && engine.deadline().is_none());
        assert!(driver.locked);
    }
}
