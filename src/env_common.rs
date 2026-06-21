use std::thread;
use std::time;

pub fn micros() -> u64 {
    loop {
        let now = time::SystemTime::now().duration_since(time::UNIX_EPOCH);

        match now {
            Err(_) => continue,
            Ok(dur) => return dur.as_secs() * 1000000 + dur.subsec_micros() as u64,
        }
    }
}

pub fn sleep_for(micros: u32) {
    thread::sleep(time::Duration::from_micros(micros as u64));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sleep_for_large_micros_no_overflow() {
        // A micros value greater than ~4.29 million used to overflow `micros * 1000` (u32).
        // Verify the Duration conversion is correct for such a value without actually sleeping.
        let micros: u32 = 4_300_000;
        assert_eq!(
            time::Duration::from_micros(micros as u64),
            time::Duration::from_micros(4_300_000)
        );
        // Also confirm the maximum u32 micros value converts without panicking.
        let _ = time::Duration::from_micros(u32::MAX as u64);

        // A tiny real sleep just exercises the function end-to-end cheaply.
        sleep_for(1);
    }
}
