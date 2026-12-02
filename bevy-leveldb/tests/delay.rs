mod support;

use bevy_leveldb::{Drive, LevelDb, Options};
use std::time::{Duration, Instant};
use support::*;

#[test]
fn test_drive_returns_at_while_a_writer_delay_is_pending() {
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(512);
    let mut db = LevelDb::open_in_memory(options).unwrap();
    let mut tickets = Vec::new();
    let started = Instant::now();
    let mut waiting_until = None;
    let mut round = 0;
    while waiting_until.is_none() {
        tickets.extend((0..20).map(|i| db.put(key(i), value(round * 20 + i))));
        round += 1;
        let now = Instant::now();
        if let Drive::At(due) = db.drive_requests(now + Duration::from_millis(50)) {
            waiting_until = Some((due, now));
        }
        assert!(started.elapsed() < Duration::from_secs(60), "no delay came");
    }
    let (due, seen) = waiting_until.expect("a delay was pending while only requests ran");
    assert!(due > seen);
    assert!(db.wants_drive());

    let before = Instant::now();
    assert_eq!(
        db.drive_requests(before + Duration::from_millis(1)),
        Drive::At(due)
    );
    std::thread::sleep(due.saturating_duration_since(Instant::now()));
    assert_ne!(
        db.drive_requests(Instant::now() + Duration::from_millis(50)),
        Drive::At(due)
    );

    for ticket in &tickets {
        wait(&mut db, ticket).unwrap();
    }
    assert_eq!(get(&mut db, &key(19)), Some(value((round - 1) * 20 + 19)));
}
