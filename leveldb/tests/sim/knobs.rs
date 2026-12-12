use std::cell::RefCell;
use std::ops::Range;
use std::str::FromStr;

thread_local! {
    static KNOBS: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
}

pub fn with_knobs<T>(knobs: &[&'static str], f: impl FnOnce() -> T) -> T {
    KNOBS.with(|k| *k.borrow_mut() = knobs.to_vec());
    let out = f();
    KNOBS.with(|k| k.borrow_mut().clear());
    out
}

pub fn env_flag(name: &str) -> bool {
    KNOBS.with(|k| k.borrow().contains(&name))
        || std::env::var(name).map(|v| v == "1").unwrap_or(false)
}

pub fn env_parse<T: FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

pub fn env_is_set(name: &str) -> bool {
    std::env::var(name).is_ok()
}

pub fn seed_range(name: &str) -> Range<u64> {
    let range = std::env::var(name).unwrap_or_else(|_| "0..200".into());
    let (start, end) = range.split_once("..").unwrap();
    start.parse().unwrap()..end.parse().unwrap()
}
