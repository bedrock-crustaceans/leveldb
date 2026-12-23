use crate::*;

pub type Verdict = Result<(), (String, String)>;
pub static FAULT_ERRS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static FAULT_INJECTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

macro_rules! bad {
    ($c:expr, $($a:tt)*) => { return Err(($c.to_string(), format!($($a)*))) };
}

mod destroy;
mod faults;
mod harness;
mod life;
mod multi;
mod repair;

pub use destroy::*;
pub use faults::*;
pub use harness::*;
pub use life::*;
pub use multi::*;
pub use repair::*;

pub fn run_scen(name: &str, f: fn(u64) -> (Verdict, BTreeMap<String, u64>)) {
    let run = |seed: u64| match catch_panic(|| f(seed)) {
        Ok(done) => done,
        Err(msg) => (Err(("PANIC".to_string(), msg)), BTreeMap::new()),
    };
    if let Ok(s) = std::env::var("SIM2_SEED") {
        let seed: u64 = s.parse().unwrap();
        clear_trace();
        let (r, st) = run(seed);
        print_trace_tail(60);
        eprintln!("{name} seed {seed}: {r:?} stats {st:?}");
        assert!(r.is_ok(), "{name} seed {seed}: {r:?}");
        return;
    }
    let plan = SeedPlan::from_env("SIM2", 120);
    let mut runs = 0u64;
    let mut stats: BTreeMap<String, u64> = BTreeMap::new();
    let mut failures: Vec<Failure> = Vec::new();
    let elapsed = run_seeds(
        &plan,
        |seed| {
            clear_trace();
            run(seed)
        },
        |seed, (verdict, seed_stats)| {
            runs += 1;
            for (k, v) in seed_stats {
                *stats.entry(k).or_insert(0) += v;
            }
            if let Err((c, m)) = verdict {
                failures.push((seed, c, m));
            }
        },
    );
    eprintln!(
        "SIM2 {name} SUMMARY: runs={runs} failures={} elapsed={elapsed:?} stats={stats:?} read-faults-injected={} gets-failed-under-fault={}",
        failures.len(),
        FAULT_INJECTED.load(std::sync::atomic::Ordering::Relaxed),
        FAULT_ERRS.load(std::sync::atomic::Ordering::Relaxed)
    );
    let style = FailureStyle {
        label: "SIM2 FAIL",
        first_chars: 600,
        flatten_first: true,
        list_all_var: "SIM2_LIST_ALL",
        all_chars: 300,
    };
    report_failures(&failures, &style, |_, _| {});
    assert!(
        failures.is_empty(),
        "{name}: {} failing seeds",
        failures.len()
    );
}
