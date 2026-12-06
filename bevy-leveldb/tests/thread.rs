mod support;

use bevy_leveldb::{LevelDb, Ticket};
use support::*;

#[test]
fn test_a_database_moved_into_a_thread_is_driven_there_and_read_after_join() {
    let dir = TempDir::new("thread");
    let db = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());

    let worker = std::thread::spawn(move || {
        let mut db = db;
        let writes: Vec<_> = (0..300).map(|i| db.put(key(i), value(i))).collect();
        for write in writes {
            db.wait(write).unwrap();
        }
        let flush = db.flush();
        db.wait(flush).unwrap();
        let reads: Vec<Ticket<Option<Vec<u8>>>> = (0..300).map(|i| db.get(key(i))).collect();
        for read in &reads {
            while !db.is_done(read) {
                db.drive(std::time::Instant::now() + std::time::Duration::from_millis(1));
            }
        }
        (db, reads)
    });

    let (mut db, reads) = worker.join().unwrap();
    for (i, mut read) in reads.into_iter().enumerate() {
        assert_eq!(db.take(&mut read).unwrap().unwrap(), Some(value(i)));
    }
    assert_eq!(get(&mut db, &key(299)), Some(value(299)));
}
