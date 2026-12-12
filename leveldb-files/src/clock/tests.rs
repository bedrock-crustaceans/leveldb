use super::*;

#[test]
fn times_and_instants_round_trip() {
    let clock = Clock::new();
    let later = clock.epoch + Duration::from_millis(5);
    assert_eq!(clock.time_of(later).as_nanos(), 5_000_000);
    assert_eq!(clock.instant_of(clock.time_of(later)), Some(later));
    assert_eq!(clock.time_of(clock.epoch).as_nanos(), 0);
}
