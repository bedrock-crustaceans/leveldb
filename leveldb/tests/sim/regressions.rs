use crate::*;

#[test]
pub fn regression_sim1_failed_seek_then_next_panics() {
    install_hook();
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut d = populated(JobPolicy::Run);
        let it = open_iter(&mut d);
        assert!(matches!(
            d.iter(it, IterStep::SeekFirst),
            Ok(Response::Entry(Some(_)))
        ));
        assert!(matches!(
            d.iter(
                it,
                IterStep::Next {
                    max_entries: 3,
                    max_bytes: usize::MAX
                }
            ),
            Ok(Response::Entries(_))
        ));
        d.fail_reads = 1;
        let r = d.iter(it, IterStep::Seek(b"k0250".to_vec()));
        eprintln!("seek with a failing read: {r:?}");
        assert!(
            r.is_err(),
            "the seek did not need a read; the repro is void"
        );
        d.fail_reads = 0;
        let r = d.iter(
            it,
            IterStep::Next {
                max_entries: 3,
                max_bytes: usize::MAX,
            },
        );
        eprintln!("next after the failed seek: {r:?}");
    }));
    let msg = PANIC.with(|p| p.borrow().clone());
    if r.is_err() {
        eprintln!("engine panicked: {msg}");
    }
    assert!(r.is_ok(), "engine panicked: {msg}");
}

#[test]
pub fn regression_sim3_failed_next_then_next_reports_exhausted() {
    let mut d = populated(JobPolicy::Run);
    let it = open_iter(&mut d);
    assert!(matches!(
        d.iter(it, IterStep::SeekFirst),
        Ok(Response::Entry(Some(_)))
    ));
    d.fail_reads = 1;
    let r = d.iter(
        it,
        IterStep::Next {
            max_entries: 200,
            max_bytes: usize::MAX,
        },
    );
    eprintln!(
        "next with a failing read: {:?}",
        r.as_ref().map(|_| ()).map_err(|e| e.to_string())
    );
    assert!(
        r.is_err(),
        "the step did not need a read; the repro is void"
    );
    d.fail_reads = 0;
    let r = d.iter(
        it,
        IterStep::Next {
            max_entries: 200,
            max_bytes: usize::MAX,
        },
    );
    match r {
        Ok(Response::Entries(p)) => {
            eprintln!(
                "next after the failed next: {} entries, exhausted={}",
                p.len(),
                p.exhausted
            );
            assert!(
                !(p.is_empty() && p.exhausted),
                "the iterator silently reports the end after a read error"
            );
        }
        other => eprintln!("next after the failed next: {other:?}"),
    }
}

#[test]
pub fn regression_sim4_run_then_step_on_one_job_latches_corruption() {
    let mut e = None;
    let mut d = Direct::new(small_opts().max_file_size(300), JobPolicy::Run);
    for k in 1..=6 {
        d = Direct::new(small_opts().max_file_size(300), JobPolicy::RunFor(k));
        e = churn(&mut d, 40);
        eprintln!(
            "run first {k} hand-outs of each job, then step: {:?}",
            e.as_ref().map(|e| e.to_string())
        );
        if e.is_some() {
            break;
        }
    }
    eprintln!(
        "run-then-step: {:?}; held waits {}",
        e.as_ref().map(|e| e.to_string()),
        d.log.iter().filter(|l| *l == "held-wait").count()
    );
    assert!(e.is_none(), "{e:?}");
}

#[test]
pub fn run_and_step_job_policies_both_complete_cleanly() {
    for policy in [JobPolicy::Run, JobPolicy::Step] {
        let mut d = Direct::new(small_opts().max_file_size(300), policy);
        let e = churn(&mut d, 40);
        assert!(e.is_none(), "{e:?}");
    }
}

#[test]
pub fn regression_sim2_wait_idle_hangs_when_the_write_slowdown_delay_is_the_last_blocker() {
    let opts = Options::default()
        .create_if_missing(true)
        .write_buffer_size(1 << 20)
        .no_compression()
        .no_filter()
        .l0_compaction_trigger(1)
        .l0_slowdown_writes_trigger(1)
        .l0_stop_writes_trigger(8);
    let mut d = Direct::new(opts, JobPolicy::Run);
    for v in [b"1", b"2"] {
        d.put(b"a", v);
        d.call(Request::Flush).unwrap();
    }
    d.hold_compaction = true;
    d.ticks = false;
    d.put(b"a", b"3");
    let flush = d.submit_async(Request::Flush);
    d.pump();
    assert!(d.answers.contains_key(&flush));
    eprintln!("compaction jobs held back: {}", d.held.len());
    assert_eq!(
        d.held.len(),
        1,
        "no compaction was started, the repro is void"
    );
    let idle = d.submit_async(Request::WaitIdle);
    let write = d.submit_async({
        let mut b = WriteBatch::new();
        b.put(b"b", b"3");
        Request::Write {
            batch: b,
            sync: false,
        }
    });
    d.pump();
    eprintln!(
        "write slowdown deadline pending: {}",
        d.engine.deadline().is_some()
    );
    d.hold_compaction = false;
    let (id, job) = d.held.pop().unwrap();
    let report = job.run();
    d.feed(Input::Work(id, report));
    d.pump();
    d.ticks = true;
    d.pump();
    eprintln!(
        "write answered={} wait_idle answered={} deadline={:?}",
        d.answers.contains_key(&write),
        d.answers.contains_key(&idle),
        d.engine.deadline()
    );
    assert!(d.answers.contains_key(&write));
    assert!(
        d.answers.contains_key(&idle),
        "the engine is idle (write applied, compaction done) but WaitIdle was never answered"
    );
}

pub fn assert_scenario_passes(
    scenario: fn(u64) -> (scenarios::Verdict, BTreeMap<String, u64>),
    seed: u64,
    knobs: &[&'static str],
) {
    install_hook();
    PANIC.with(|p| p.borrow_mut().clear());
    let outcome = with_knobs(knobs, || {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scenario(seed).0))
    });
    match outcome {
        Ok(result) => assert!(result.is_ok(), "seed {seed}: {result:?}"),
        Err(_) => panic!(
            "seed {seed} panicked: {}",
            PANIC.with(|p| p.borrow().clone())
        ),
    }
}

#[test]
pub fn regression_sim5_close_with_flush_answers_flush_before_earlier_writes() {
    let mut cfg = SimConfig::from_env();
    cfg.strict_close_order = true;
    let out = run_seed(1_000_115, &cfg);
    assert!(out.viol.is_none(), "{:?}", out.viol);
}

#[test]
pub fn regression_dur1_new_table_directory_entry_survives_power_loss() {
    assert_scenario_passes(scenarios::scen_cycles, 1, &[]);
}

#[test]
pub fn regression_dur2_sync_write_after_log_switch_keeps_earlier_writes() {
    assert_scenario_passes(scenarios::scen_cycles, 37, &[]);
}

#[test]
pub fn regression_sim8_repair_without_checksums_aborts_on_damaged_table() {
    assert_scenario_passes(scenarios::scen_repair, 340, &["SIM2_REPAIR_NO_VERIFY"]);
}

#[test]
pub fn regression_sim9_repair_without_checksums_invents_values() {
    assert_scenario_passes(scenarios::scen_repair, 385, &["SIM2_REPAIR_NO_VERIFY"]);
}

#[test]
pub fn regression_sim9_repair_without_checksums_leaves_unscannable_table() {
    assert_scenario_passes(scenarios::scen_repair, 1095, &["SIM2_REPAIR_NO_VERIFY"]);
}

#[test]
pub fn regression_sim10_repair_without_checksums_panics_in_block_builder() {
    assert_scenario_passes(scenarios::scen_repair, 326_280, &["SIM2_REPAIR_NO_VERIFY"]);
}
