use std::cell::RefCell;
use std::collections::VecDeque;

thread_local! {
    pub static TRACE: RefCell<VecDeque<String>> = RefCell::new(VecDeque::new());
    pub static PANIC: RefCell<String> = RefCell::new(String::new());
}

pub const SIMULATOR_TRACE_CAP: usize = 4000;
pub const SCENARIO_TRACE_CAP: usize = 3001;

pub fn esc(b: &[u8]) -> String {
    String::from_utf8_lossy(b).escape_debug().to_string()
}

pub fn push_trace(line: String, cap: usize) {
    TRACE.with(|t| {
        let mut t = t.borrow_mut();
        if t.len() >= cap {
            t.pop_front();
        }
        t.push_back(line);
    });
}

pub fn trace_line(line: String) {
    push_trace(line, SCENARIO_TRACE_CAP);
}

pub fn clear_trace() {
    TRACE.with(|t| t.borrow_mut().clear());
    PANIC.with(|p| p.borrow_mut().clear());
}

pub fn print_trace_tail(default_tail: usize) {
    let tail: usize = crate::knobs::env_parse("SIM_TAIL", default_tail);
    TRACE.with(|t| {
        let t = t.borrow();
        for l in t.iter().skip(t.len().saturating_sub(tail)) {
            eprintln!("{l}");
        }
    });
}

pub fn install_hook() {
    std::panic::set_hook(Box::new(|info| {
        let backtrace = if std::env::var("SIM2_BT").is_ok() {
            format!("\n{}", std::backtrace::Backtrace::force_capture())
        } else {
            String::new()
        };
        PANIC.with(|p| *p.borrow_mut() = format!("{info}{backtrace}"));
    }));
}

pub fn catch_panic<T>(f: impl FnOnce() -> T) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
        .map_err(|_| PANIC.with(|p| p.borrow().clone()))
}
