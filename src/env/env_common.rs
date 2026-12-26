use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub fn micros() -> u64 {
    micros_since_epoch(SystemTime::now())
}

/// Saturates to 0 before the epoch and to `u64::MAX` far after it.
fn micros_since_epoch(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
}

pub fn sleep_for(d: Duration) {
    thread::sleep(d);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_micros_saturates_before_epoch() {
        assert_eq!(micros_since_epoch(UNIX_EPOCH - Duration::from_secs(1)), 0);
        assert_eq!(micros_since_epoch(UNIX_EPOCH), 0);
        assert_eq!(
            micros_since_epoch(UNIX_EPOCH + Duration::new(2, 3_000)),
            2_000_003
        );
        assert!(micros() > 0);
    }

    #[test]
    fn test_sleep_for() {
        let start = std::time::Instant::now();
        sleep_for(Duration::from_millis(2));
        assert!(start.elapsed() >= Duration::from_millis(2));
    }
}
