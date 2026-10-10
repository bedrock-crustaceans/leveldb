use std::fmt;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

/// The destination of a database's informational log (`Options::log`). By default a database logs
/// to a `LOG` file in its directory.
///
/// Cloning is cheap: clones share the destination, and their lines do not interleave.
#[derive(Clone)]
pub struct Logger(Arc<Mutex<Box<dyn Write + Send>>>);

impl Logger {
    /// Returns a logger that writes its lines to `w`. Write errors are ignored.
    pub fn new(w: impl Write + Send + 'static) -> Logger {
        Logger(Arc::new(Mutex::new(Box::new(w))))
    }

    /// Write a log line prefixed with a human-readable timestamp.
    ///
    /// The format is `YYYY/MM/DD-HH:MM:SS.ffffff <message>\n`, matching
    /// canonical LevelDB's logger timestamp layout. The timestamp is derived
    /// from `SystemTime` without requiring an external datetime crate: the
    /// Unix epoch seconds are converted into calendar components manually.
    pub fn log(&self, message: &str) {
        let prefix = Self::timestamp_prefix();
        let mut w = self.0.lock();
        let _ = w.write_all(prefix.as_bytes());
        let _ = w.write_all(message.as_bytes());
        let _ = w.write_all(b"\n");
    }

    /// Build a `YYYY/MM/DD-HH:MM:SS.ffffff ` timestamp string (UTC) from
    /// `SystemTime::now()` using only `std::time` -- no external crate.
    fn timestamp_prefix() -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let total_secs = now.as_secs();
        let micros = now.subsec_micros();

        // Convert Unix timestamp to UTC calendar components.
        // Days since epoch.
        let days = total_secs / 86400;
        let day_secs = total_secs % 86400;
        let hour = day_secs / 3600;
        let min = (day_secs % 3600) / 60;
        let sec = day_secs % 60;

        // Convert days since 1970-01-01 to (year, month, day).
        let (year, month, day) = days_to_ymd(days);

        format!(
            "{:04}/{:02}/{:02}-{:02}:{:02}:{:02}.{:06} ",
            year, month, day, hour, min, sec, micros
        )
    }
}

/// Convert a count of days since 1970-01-01 (Unix epoch) to (year, month, day)
/// in the proleptic Gregorian calendar. This is a standard civil-from-days
/// algorithm (Howard Hinnant).
fn days_to_ymd(days: u64) -> (u64, u64, u64) {
    // Shift epoch from 1970-01-01 to 0000-03-01 so that leap-day falls at the
    // end of the cycle.
    let z = days + 719468;
    let era = z / 146097;
    let doe = z - era * 146097; // day of era [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // year of era [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // day of year [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // day [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // month [1, 12]
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

impl fmt::Debug for Logger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Logger")
    }
}

/// Returns a logger that writes to standard error.
pub fn stderr() -> Logger {
    Logger::new(io::stderr())
}

/// Logs a line to an `Option<Logger>` if it is `Some`, formatting like `format!`.
macro_rules! log {
    ($l:expr) => ($l.as_ref().map(|l| l.log("")));
    ($l:expr, $fmt:expr) => (
        $l.as_ref().map(|l| l.log($fmt)));
    ($l:expr, $fmt:expr, $($arg:tt)*) => (
        $l.as_ref().map(
            |l| l.log(&format!($fmt, $($arg)*))));
}
pub(crate) use log;

#[cfg(test)]
mod tests {
    use super::*;

    /// A `Write` that appends to a shared buffer, so the test can read what was logged.
    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);

    impl Write for Buf {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.0.lock().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_clones_share_the_destination() {
        let buf = Buf::default();
        let logger = Logger::new(buf.clone());
        let clone = logger.clone();
        logger.log("one");
        log!(Some(clone), "two {}", 2);
        let text = String::from_utf8(buf.0.lock().clone()).unwrap();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert!(lines[0].ends_with(" one"), "{text}");
        assert!(lines[1].ends_with(" two 2"), "{text}");
    }
}
