use leveldb::engine::Time;
use std::time::{Duration, Instant};

/// Maps the host's [`Instant`]s onto the engine's [`Time`], with the moment of creation as the
/// epoch.
#[derive(Clone, Copy, Debug)]
pub struct Clock {
    epoch: Instant,
}

impl Clock {
    /// Starts a clock whose epoch is now.
    #[must_use]
    pub fn new() -> Clock {
        Clock {
            epoch: Instant::now(),
        }
    }

    /// The engine time right now.
    #[must_use]
    pub fn now(&self) -> Time {
        self.time_of(Instant::now())
    }

    /// The engine time of `instant`, `Time::ZERO` for one before the epoch.
    #[must_use]
    pub fn time_of(&self, instant: Instant) -> Time {
        Time::from_duration(instant.saturating_duration_since(self.epoch))
    }

    /// The instant of an engine time, or `None` if it is out of range for [`Instant`].
    #[must_use]
    pub fn instant_of(&self, time: Time) -> Option<Instant> {
        self.epoch
            .checked_add(Duration::from_nanos(time.as_nanos()))
    }
}

impl Default for Clock {
    fn default() -> Clock {
        Clock::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_and_instants_round_trip() {
        let clock = Clock::new();
        let later = clock.epoch + Duration::from_millis(5);
        assert_eq!(clock.time_of(later).as_nanos(), 5_000_000);
        assert_eq!(clock.instant_of(clock.time_of(later)), Some(later));
        assert_eq!(clock.time_of(clock.epoch).as_nanos(), 0);
    }
}
