use crate::knobs::{env_is_set, env_parse, seed_range};
use crate::trace::install_hook;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub struct SeedPlan {
    pub seeds: Range<u64>,
    pub threads: usize,
    pub limit: Duration,
}

impl SeedPlan {
    pub fn from_env(prefix: &str, default_secs: u64) -> SeedPlan {
        SeedPlan {
            seeds: seed_range(&format!("{prefix}_SEEDS")),
            threads: env_parse(&format!("{prefix}_THREADS"), 8),
            limit: Duration::from_secs(env_parse(&format!("{prefix}_TIME_SECS"), default_secs)),
        }
    }
}

pub fn run_seeds<T: Send>(
    plan: &SeedPlan,
    work: impl Fn(u64) -> T + Sync,
    collect: impl FnMut(u64, T) + Send,
) -> Duration {
    let next = AtomicU64::new(plan.seeds.start);
    let started = Instant::now();
    let collect = Mutex::new(collect);
    std::thread::scope(|scope| {
        for _ in 0..plan.threads {
            scope.spawn(|| {
                install_hook();
                loop {
                    if started.elapsed() >= plan.limit {
                        break;
                    }
                    let seed = next.fetch_add(1, Ordering::SeqCst);
                    if seed >= plan.seeds.end {
                        break;
                    }
                    let result = work(seed);
                    (collect.lock().unwrap())(seed, result);
                }
            });
        }
    });
    started.elapsed()
}

pub type Failure = (u64, String, String);

pub struct FailureStyle {
    pub label: &'static str,
    pub first_chars: usize,
    pub flatten_first: bool,
    pub list_all_var: &'static str,
    pub all_chars: usize,
}

fn flat(text: &str, chars: usize) -> String {
    text.chars()
        .take(chars)
        .collect::<String>()
        .replace(char::from(10), " ")
}

pub fn report_failures(
    failures: &[Failure],
    style: &FailureStyle,
    mut per_code: impl FnMut(u64, &str),
) {
    let mut by_code: BTreeMap<&str, Vec<(u64, &str)>> = BTreeMap::new();
    for (seed, code, msg) in failures {
        by_code.entry(code).or_default().push((*seed, msg));
    }
    for (code, group) in &by_code {
        let mut seeds: Vec<u64> = group.iter().map(|x| x.0).collect();
        seeds.sort();
        eprintln!(
            "{} {code}: {} seeds, first {:?}",
            style.label,
            group.len(),
            &seeds[..seeds.len().min(8)]
        );
        let first = group.iter().min_by_key(|x| x.0).unwrap();
        let shown = if style.flatten_first {
            flat(first.1, style.first_chars)
        } else {
            first.1.chars().take(style.first_chars).collect::<String>()
        };
        eprintln!("  seed {} msg: {shown}", first.0);
        if env_is_set(style.list_all_var) {
            for (seed, msg) in group {
                eprintln!("  ALL {code} {seed} {}", flat(msg, style.all_chars));
            }
        }
        per_code(first.0, code);
    }
}
