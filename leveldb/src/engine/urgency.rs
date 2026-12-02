use crate::engine::core::{Core, Engine, State};
use crate::versions::level::Level;

/// Why the database needs its background work to progress soon, from [`Engine::needs_progress`].
/// Variants are listed from the most to the least severe, and the engine reports the first that
/// holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Urgency {
    /// Level 0 holds as many files as it takes to stop writers until a compaction runs.
    LevelZeroStop,
    /// A frozen memtable waits to be written to a table, and the active one may fill meanwhile.
    MemtableWaiting,
    /// Writers are being delayed, waiting for the delay to elapse.
    WritersDelayed,
    /// Level 0 holds as many files as it takes to slow writers down.
    LevelZeroSlowdown,
    /// The writes queued and not yet applied hold more bytes than
    /// [`Options::max_queued_write_bytes`](crate::Options::max_queued_write_bytes).
    WriteQueueFull,
}

impl Core {
    pub(super) fn write_queue_full(&self) -> bool {
        self.write.queued_bytes > self.opt.max_queued_write_bytes
    }

    pub(super) fn urgency(&self) -> Option<Urgency> {
        let l0_files = self.versions.current().files[Level::ZERO].len();
        if l0_files >= self.opt.l0_stop_writes_trigger {
            Some(Urgency::LevelZeroStop)
        } else if self.memtables.immutable().is_some() {
            Some(Urgency::MemtableWaiting)
        } else if self.write.delay_until.is_some() {
            Some(Urgency::WritersDelayed)
        } else if l0_files >= self.opt.l0_slowdown_writes_trigger {
            Some(Urgency::LevelZeroSlowdown)
        } else if self.write_queue_full() {
            Some(Urgency::WriteQueueFull)
        } else {
            None
        }
    }
}

impl Engine {
    /// Why the engine wants background work to run soon, or `None` if nothing is pressing. Call
    /// it after driving the engine to decide how much time to give the next slice.
    #[must_use]
    pub fn needs_progress(&self) -> Option<Urgency> {
        match &self.state {
            State::Ready(core) => core.urgency(),
            _ => None,
        }
    }

    /// Whether a [`Request::Write`](crate::engine::Request::Write) submitted now would be accepted
    /// rather than fail with [`ErrorKind::Busy`](crate::ErrorKind::Busy). It is `true` while the
    /// engine is still opening, and `false` once it has failed or closed.
    #[must_use]
    pub fn can_write(&self) -> bool {
        match &self.state {
            State::Ready(core) => !core.write_queue_full(),
            State::Opening(_) => true,
            State::Failed(_) | State::Closed => false,
        }
    }

    /// Whether the flush job should run ahead of everything else: a frozen memtable is waiting,
    /// so writers stall as soon as the active one fills.
    #[must_use]
    pub fn flush_urgent(&self) -> bool {
        match &self.state {
            State::Ready(core) => core.memtables.immutable().is_some(),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::core::{Input, OpId, Output, Request};
    use crate::engine::driver::{MemHost, call, open, opts, put};
    use crate::engine::work::JobKind;
    use crate::options::Options;

    fn small_buffer() -> Options {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        opt.max_file_size = 8192;
        opt
    }

    fn value(round: u64) -> Vec<u8> {
        format!("v{round}-{}", "p".repeat(200)).into_bytes()
    }

    fn write(round: u64) -> Request {
        put(format!("key{:05}", round % 50).as_bytes(), &value(round))
    }

    fn l0_files(engine: &Engine) -> usize {
        engine.level_file_counts()[0]
    }

    fn fill_level_zero(driver: &mut MemHost, engine: &mut Engine, files: usize) -> u64 {
        let mut round = 0;
        while l0_files(engine) < files {
            engine.handle(
                std::time::Instant::now(),
                Input::Request(OpId(round), write(round)),
            );
            driver.run(engine);
            round += 1;
            assert!(round < 100_000, "level zero never filled");
        }
        round
    }

    #[test]
    fn test_an_idle_engine_needs_no_progress() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        assert_eq!(engine.needs_progress(), None);
        assert!(!engine.flush_urgent());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        assert_eq!(engine.needs_progress(), None);
    }

    #[test]
    fn test_a_waiting_memtable_is_urgent_until_its_flush_commits() {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Flush);
        let mut engine = open(&mut driver, small_buffer());
        let mut round = 0;
        while driver.held.is_empty() {
            engine.handle(
                std::time::Instant::now(),
                Input::Request(OpId(round), write(round)),
            );
            driver.run(&mut engine);
            round += 1;
        }
        assert_eq!(engine.needs_progress(), Some(Urgency::MemtableWaiting));
        assert!(engine.flush_urgent());
        driver.release_jobs(&mut engine);
        assert_eq!(engine.needs_progress(), None);
        assert!(!engine.flush_urgent());
    }

    #[test]
    fn test_level_zero_at_the_slowdown_trigger_is_urgent() {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        let mut engine = open(&mut driver, small_buffer());
        fill_level_zero(
            &mut driver,
            &mut engine,
            small_buffer().l0_slowdown_writes_trigger,
        );
        assert_eq!(engine.needs_progress(), Some(Urgency::LevelZeroSlowdown));
    }

    #[test]
    fn test_level_zero_at_the_stop_trigger_is_urgent() {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        let mut engine = open(&mut driver, small_buffer());
        fill_level_zero(
            &mut driver,
            &mut engine,
            small_buffer().l0_stop_writes_trigger,
        );
        assert_eq!(engine.needs_progress(), Some(Urgency::LevelZeroStop));
    }

    fn compaction_jobs_held(driver: &MemHost) -> usize {
        driver
            .held
            .iter()
            .filter(|(_, job)| job.kind() == JobKind::Compaction)
            .count()
    }

    #[test]
    fn test_a_lower_level_zero_compaction_trigger_compacts_earlier() {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        let mut engine = open(&mut driver, small_buffer());
        fill_level_zero(&mut driver, &mut engine, 3);
        assert_eq!(compaction_jobs_held(&driver), 0);
        fill_level_zero(&mut driver, &mut engine, 4);
        assert_eq!(compaction_jobs_held(&driver), 1);

        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        let mut opt = small_buffer();
        opt.l0_compaction_trigger = 2;
        let mut engine = open(&mut driver, opt);
        fill_level_zero(&mut driver, &mut engine, 1);
        assert_eq!(compaction_jobs_held(&driver), 0);
        fill_level_zero(&mut driver, &mut engine, 2);
        assert_eq!(compaction_jobs_held(&driver), 1);
    }

    #[test]
    fn test_writes_block_at_the_configured_stop_trigger() {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        let mut opt = small_buffer();
        opt.l0_compaction_trigger = 2;
        opt.l0_slowdown_writes_trigger = 3;
        opt.l0_stop_writes_trigger = 3;
        let mut engine = open(&mut driver, opt);
        let round = fill_level_zero(&mut driver, &mut engine, 2);
        assert_ne!(engine.needs_progress(), Some(Urgency::LevelZeroStop));
        let round = fill_level_zero(&mut driver, &mut engine, 3).max(round);
        assert_eq!(engine.needs_progress(), Some(Urgency::LevelZeroStop));
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(round + 1), write(round + 1)),
        );
        let outputs = driver.run(&mut engine);
        assert!(
            !outputs
                .iter()
                .any(|o| matches!(o, Output::Done(OpId(op), _) if *op == round + 1))
        );
        assert_eq!(l0_files(&engine), 3);
    }

    #[test]
    fn test_delayed_writers_are_urgent_until_the_delay_elapses() {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        let mut engine = open(&mut driver, small_buffer());
        let round = fill_level_zero(
            &mut driver,
            &mut engine,
            small_buffer().l0_slowdown_writes_trigger,
        );
        let clock = std::time::Instant::now();
        engine.handle(clock, Input::Request(OpId(round), write(round)));
        while let Some(output) = engine.poll() {
            if let Output::Io(id, request) = output {
                let result = driver.execute_for_test(request);
                engine.handle(clock, Input::Completed(id, result));
            }
        }
        assert_eq!(
            engine.deadline(),
            Some(clock + std::time::Duration::from_millis(1))
        );
        assert_eq!(engine.needs_progress(), Some(Urgency::WritersDelayed));
        engine.handle(clock + std::time::Duration::from_millis(1), Input::Tick);
        assert_eq!(engine.deadline(), None);
        driver.run(&mut engine);
        assert_eq!(engine.needs_progress(), Some(Urgency::LevelZeroSlowdown));
    }

    fn delayed_engine() -> (MemHost, Engine, std::time::Instant) {
        let mut driver = MemHost::new();
        driver.hold = Some(JobKind::Compaction);
        let mut engine = open(&mut driver, small_buffer());
        let round = fill_level_zero(
            &mut driver,
            &mut engine,
            small_buffer().l0_slowdown_writes_trigger,
        );
        let clock = std::time::Instant::now();
        engine.handle(clock, Input::Request(OpId(round), write(round)));
        while let Some(output) = engine.poll() {
            if let Output::Io(id, request) = output {
                let result = driver.execute_for_test(request);
                engine.handle(clock, Input::Completed(id, result));
            }
        }
        (driver, engine, clock)
    }

    #[test]
    fn test_early_and_stale_ticks_are_ignored() {
        let (mut driver, mut engine, clock) = delayed_engine();
        let at = clock + std::time::Duration::from_millis(1);
        assert_eq!(engine.deadline(), Some(at));
        engine.handle(clock, Input::Tick);
        engine.handle(clock + std::time::Duration::from_micros(999), Input::Tick);
        assert_eq!(engine.deadline(), Some(at));
        assert_eq!(engine.needs_progress(), Some(Urgency::WritersDelayed));
        engine.handle(at, Input::Tick);
        assert_eq!(engine.deadline(), None);
        driver.run(&mut engine);
        engine.handle(at, Input::Tick);
        engine.handle(at + std::time::Duration::from_secs(1), Input::Tick);
        assert_eq!(engine.deadline(), None);
        assert_eq!(engine.needs_progress(), Some(Urgency::LevelZeroSlowdown));
    }

    #[test]
    fn test_closing_clears_the_deadline() {
        let (mut driver, mut engine, clock) = delayed_engine();
        assert!(engine.deadline().is_some());
        engine.handle(
            clock,
            Input::Request(OpId(u64::MAX), Request::Close { flush: false }),
        );
        assert_eq!(engine.deadline(), None);
        driver.run(&mut engine);
        assert_eq!(engine.deadline(), None);
    }

    #[test]
    fn test_a_write_over_the_queue_bound_fails_with_busy_and_queued_ones_complete() {
        use crate::engine::core::Response;
        use crate::util::error::ErrorKind;
        let mut opt = opts();
        opt.max_queued_write_bytes = 32;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt);
        driver.defer = true;
        assert!(engine.can_write());
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), put(b"a", b"1")),
        );
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), put(b"b", b"2")),
        );
        assert!(!engine.can_write());
        let mut outputs = driver.run(&mut engine);
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(3), put(b"c", b"3")),
        );
        outputs.extend(driver.run(&mut engine));
        let busy = outputs
            .iter()
            .find_map(|o| match o {
                Output::Done(OpId(3), result) => Some(result),
                _ => None,
            })
            .expect("the write was answered at once");
        assert_eq!(busy.as_ref().unwrap_err().kind(), ErrorKind::Busy);
        outputs.extend(driver.complete_all_deferred(&mut engine));
        for id in [1, 2] {
            assert!(outputs.iter().any(|o| matches!(
                o,
                Output::Done(OpId(op), Ok(Response::Written)) if *op == id
            )));
        }
        assert!(engine.can_write());
        driver.defer = false;
        let response = call(&mut driver, &mut engine, 4, put(b"d", b"4")).unwrap();
        assert_eq!(response, Response::Written);
    }

    #[test]
    fn test_a_write_under_the_queue_bound_succeeds() {
        use crate::engine::core::Response;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        assert!(engine.can_write());
        let response = call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        assert_eq!(response, Response::Written);
    }

    #[test]
    fn test_writes_queued_past_the_bound_are_urgent_until_applied() {
        let mut opt = opts();
        opt.max_queued_write_bytes = 32;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt);
        driver.defer = true;
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(1), put(b"a", b"1")),
        );
        driver.run(&mut engine);
        assert_eq!(engine.needs_progress(), None);
        engine.handle(
            std::time::Instant::now(),
            Input::Request(OpId(2), put(b"b", b"2")),
        );
        driver.run(&mut engine);
        assert_eq!(engine.needs_progress(), Some(Urgency::WriteQueueFull));
        driver.complete_all_deferred(&mut engine);
        assert_eq!(engine.needs_progress(), None);
    }
}
