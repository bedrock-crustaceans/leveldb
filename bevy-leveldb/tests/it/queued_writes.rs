use bevy_leveldb::{ErrorKind, LevelDb, Options};

fn puts(db: &mut LevelDb, count: u32) -> Vec<bevy_leveldb::Ticket<()>> {
    (0..count)
        .map(|i| db.put(i.to_be_bytes(), vec![0u8; 1024]))
        .collect()
}

fn open(options: Options) -> LevelDb {
    let mut db = LevelDb::open_in_memory(options.max_queued_write_bytes(4096)).unwrap();
    while !db.is_ready() {
        db.drive(std::time::Instant::now() + std::time::Duration::from_millis(5));
    }
    db
}

#[test]
fn writes_past_the_cap_fail_with_busy_by_default() {
    let mut db = open(Options::default());
    let tickets = puts(&mut db, 64);
    let busy = tickets
        .into_iter()
        .map(|t| db.wait(t))
        .filter(|r| matches!(r, Err(e) if e.kind() == ErrorKind::Busy))
        .count();
    assert!(busy > 0);
}

#[test]
fn queued_writes_all_succeed_in_order() {
    let mut db = open(Options::default());
    db.set_queue_writes(true);
    let mut tickets = puts(&mut db, 64);
    let first = db.put(b"k", b"first");
    let second = db.put(b"k", b"second");
    tickets.push(first);
    tickets.push(second);
    for ticket in tickets {
        db.wait(ticket).unwrap();
    }
    let get = db.get(b"k");
    assert_eq!(db.wait(get).unwrap().as_deref(), Some(&b"second"[..]));
}

#[test]
fn a_dropped_held_read_is_cancelled_and_a_dropped_held_write_still_runs() {
    let mut db = open(Options::default());
    db.set_queue_writes(true);
    let tickets = puts(&mut db, 64);
    drop(db.get(b"0"));
    drop(db.put(b"kept", b"v"));
    for ticket in tickets {
        db.wait(ticket).unwrap();
    }
    let get = db.get(b"kept");
    assert_eq!(db.wait(get).unwrap().as_deref(), Some(&b"v"[..]));
}

#[test]
fn many_held_requests_are_answered_without_nesting() {
    let mut db = open(Options::default());
    db.set_queue_writes(true);
    let writes = puts(&mut db, 64);
    let reads: Vec<_> = (0..20_000).map(|_| db.get(b"missing")).collect();
    for write in writes {
        db.wait(write).unwrap();
    }
    for read in reads {
        assert_eq!(db.wait(read).unwrap(), None);
    }
}

#[test]
fn held_writes_go_on_after_the_queue_is_turned_off() {
    let mut db = open(Options::default());
    db.set_queue_writes(true);
    let writes = puts(&mut db, 64);
    db.set_queue_writes(false);
    assert!(db.wants_drive());
    for write in writes {
        db.wait(write).unwrap();
    }
}

#[test]
fn can_write_tells_whether_a_write_is_refused_while_opening() {
    let options = Options::default().max_queued_write_bytes(4096);
    let mut db = LevelDb::open_in_memory(options).unwrap();
    let mut accepted = Vec::new();
    while db.can_write() {
        accepted.push(db.put(b"k", [1; 100]));
    }
    let refused = db.put(b"k", [1; 100]);
    assert_eq!(db.wait(refused).unwrap_err().kind(), ErrorKind::Busy);
    for write in accepted {
        db.wait(write).unwrap();
    }
    assert!(db.can_write());
}
