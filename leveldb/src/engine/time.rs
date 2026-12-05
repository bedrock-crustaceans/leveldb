use std::time::Duration;

/// A point in time on the host's clock, in nanoseconds since an epoch the host chooses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time(u64);

impl Time {
    /// The epoch itself.
    pub const ZERO: Time = Time(0);

    /// Builds a time from nanoseconds since the epoch.
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Time {
        Time(nanos)
    }

    /// Nanoseconds since the epoch.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Converts an offset from the epoch, saturating at the largest representable time.
    #[must_use]
    pub fn from_duration(since_epoch: Duration) -> Time {
        Time(u64::try_from(since_epoch.as_nanos()).unwrap_or(u64::MAX))
    }

    /// Adds a duration, or returns `None` on overflow.
    pub fn checked_add(self, duration: Duration) -> Option<Time> {
        let nanos = u64::try_from(duration.as_nanos()).ok()?;
        self.0.checked_add(nanos).map(Time)
    }

    /// Adds a duration, saturating at the largest representable time.
    #[must_use]
    pub fn saturating_add(self, duration: Duration) -> Time {
        self.checked_add(duration).unwrap_or(Time(u64::MAX))
    }

    /// The time elapsed since `earlier`, or zero if `earlier` is not before `self`.
    #[must_use]
    pub fn saturating_since(self, earlier: Time) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arithmetic_saturates() {
        let near_end = Time::from_nanos(u64::MAX - 1);
        assert_eq!(near_end.checked_add(Duration::from_nanos(2)), None);
        assert_eq!(
            near_end.saturating_add(Duration::from_secs(10)).as_nanos(),
            u64::MAX
        );
        assert_eq!(Time::from_duration(Duration::MAX).as_nanos(), u64::MAX);
        assert_eq!(Time::ZERO.saturating_since(near_end), Duration::ZERO);
        assert_eq!(
            Time::from_nanos(5).saturating_since(Time::from_nanos(2)),
            Duration::from_nanos(3)
        );
    }
}
