use super::{answer, small_buffer, table_count, write_kv};
use crate::engine::Time;
use crate::engine::core::{Engine, Input, OpId, Output, Request};
use crate::engine::driver::{MemHost, call, open, opts, put};
use crate::engine::io::IoRequest;
use crate::engine::{IterId, IterStep};
use crate::options::Options;
use crate::util::error::ErrorKind;
use crate::versions::filename::ParsedName;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

#[test]
fn regression_sem5_max_file_size_zero_does_not_make_a_table_per_key() {
    let mut driver = MemHost::new();
    let mut opt = small_buffer();
    opt.max_file_size = 0;
    let mut engine = open(&mut driver, opt);
    for round in 0..600_u64 {
        let key = format!("key{:05}", (round * 7) % 150);
        write_kv(
            &mut driver,
            &mut engine,
            round,
            &key,
            &format!("{round}{}", "p".repeat(60)),
        );
    }
    call(
        &mut driver,
        &mut engine,
        9_000,
        Request::compact_range(None, None),
    )
    .unwrap();
    let n = table_count(&driver);
    assert!(n <= 100, "tables {n}");
}

type Tweak = fn(&mut Options);

fn extreme_options_survive(tweak: Tweak) -> bool {
    catch_unwind(AssertUnwindSafe(|| {
        let mut driver = MemHost::new();
        let mut opt = small_buffer();
        tweak(&mut opt);
        let Ok(mut engine) = Engine::open(opt, Time::ZERO) else {
            return;
        };
        if !matches!(driver.run(&mut engine).first(), Some(Output::Ready(Ok(())))) {
            return;
        }
        for round in 0..400_u64 {
            engine.handle(
                Time::ZERO,
                Input::Request(
                    OpId(round),
                    put(format!("key{:04}", round % 120).as_bytes(), &[b'v'; 50]),
                ),
            );
            driver.run(&mut engine);
        }
        engine.handle(
            Time::ZERO,
            Input::Request(OpId(9000), Request::compact_range(None, None)),
        );
        driver.run(&mut engine);
    }))
    .is_ok()
}

#[test]
fn regression_sem5_extreme_size_options_do_not_panic() {
    let tweaks: [(&str, Tweak); 6] = [
        ("block_size=usize::MAX", |o| o.block_size = usize::MAX),
        ("block_size=1<<40", |o| o.block_size = 1 << 40),
        ("write_buffer_size=usize::MAX", |o| {
            o.write_buffer_size = usize::MAX
        }),
        ("max_file_size=usize::MAX", |o| o.max_file_size = usize::MAX),
        ("max_file_size=usize::MAX/2", |o| {
            o.max_file_size = usize::MAX / 2
        }),
        ("max_file_size=1<<62", |o| o.max_file_size = 1 << 62),
    ];
    let panicking: Vec<_> = tweaks
        .iter()
        .filter(|(_, t)| !extreme_options_survive(*t))
        .map(|(n, _)| *n)
        .collect();
    assert!(panicking.is_empty(), "panics: {panicking:?}");
}

#[test]
fn regression_eng14_a_slowed_write_is_released_by_any_input_past_the_deadline() {
    let mut driver = MemHost::new();
    let mut opt = small_buffer();
    opt.l0_compaction_trigger = 1;
    opt.l0_slowdown_writes_trigger = 1;
    opt.l0_stop_writes_trigger = 100;
    driver.hold = Some(crate::engine::work::JobKind::Compaction);
    let mut engine = open(&mut driver, opt);
    let mut round = 0;
    while engine.level_file_counts().first().copied().unwrap_or(0) < 1 {
        write_kv(
            &mut driver,
            &mut engine,
            round,
            &format!("key{:05}", round % 300),
            &"p".repeat(60),
        );
        round += 1;
    }
    let mut batch = crate::engine::write_batch::WriteBatch::new();
    batch.put(b"slowed", &[b'v'; 100]);
    engine.handle(
        Time::ZERO,
        Input::Request(OpId(5_000_000), Request::Write { batch, sync: false }),
    );
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                let result = driver.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(id, result));
            }
            Output::Work(id, job) => driver.held.push((id, job)),
            _ => {}
        }
    }
    let deadline = engine.deadline().expect("the slowed write sets a deadline");
    let later = deadline.saturating_add(Duration::from_secs(5));
    engine.handle(
        later,
        Input::Request(OpId(5_000_001), crate::engine::driver::get(b"key00001")),
    );
    let mut appended = false;
    let mut answered = false;
    while let Some(o) = engine.poll() {
        match o {
            Output::Io(_, IoRequest::Append(ParsedName::Log(_), _), _) => appended = true,
            Output::Done(OpId(5_000_000), _) => answered = true,
            _ => {}
        }
    }
    assert!(
        appended || answered,
        "the slowed write waits for an Input::Tick"
    );
}

#[test]
fn regression_protocol_misuse_does_not_panic() {
    let unknown_io = catch_unwind(|| {
        let mut d = MemHost::new();
        let mut e = open(&mut d, opts());
        e.handle(
            Time::ZERO,
            Input::Completed(crate::engine::IoId(424242), Ok(crate::engine::IoDone::Done)),
        );
        d.run(&mut e);
    });
    assert!(unknown_io.is_ok(), "Completed for an unknown IoId");

    let unknown_iter = catch_unwind(|| {
        let mut d = MemHost::new();
        let mut e = open(&mut d, opts());
        let r = call(
            &mut d,
            &mut e,
            1,
            Request::step(IterId(77), IterStep::SeekFirst),
        );
        assert!(r.is_err());
    });
    assert!(unknown_iter.is_ok(), "step on an unknown IterId");

    let unknown_work = catch_unwind(|| {
        let mut d = MemHost::new();
        let mut e = open(&mut d, opts());
        let failing = crate::engine::JobOutput::failing(
            crate::engine::JobKind::Compaction,
            crate::util::error::Error::new(ErrorKind::Io, "x"),
        );
        e.handle(
            Time::ZERO,
            Input::Work(
                crate::engine::WorkId(31337),
                crate::engine::JobReport::Done(failing),
            ),
        );
        d.run(&mut e);
    });
    assert!(unknown_work.is_ok(), "report for an unknown WorkId");

    let after_close = catch_unwind(|| {
        let mut d = MemHost::new();
        let mut e = open(&mut d, opts());
        call(&mut d, &mut e, 1, Request::Close { flush: false }).unwrap();
        e.handle(Time::ZERO, Input::Request(OpId(2), put(b"a", b"b")));
        let outs = d.run(&mut e);
        assert!(matches!(answer(&outs, 2), Some(Err(_))));
    });
    assert!(after_close.is_ok(), "request after Close");

    let cancel_unknown = catch_unwind(|| {
        let mut d = MemHost::new();
        let mut e = open(&mut d, opts());
        call(&mut d, &mut e, 1, Request::Cancel(OpId(555))).unwrap();
        call(&mut d, &mut e, 2, Request::CloseIterator(IterId(9))).unwrap();
    });
    assert!(cancel_unknown.is_ok(), "cancel or close of an unknown id");
}
