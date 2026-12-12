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
