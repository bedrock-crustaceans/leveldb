//! Drives a `LevelDb` from a cooperative, single-threaded scheduler instead of the plugin.
//!
//! The database owns no thread: file operations, flushes and compactions all run inline on the
//! thread that calls the two driver calls below. Each call takes a time budget and returns a
//! `Drive` that the scheduler turns into a wake decision for its task.

use bevy_leveldb::{Drive, LevelDb, Options, Ticket};
use std::time::{Duration, Instant};

const FRAME: Duration = Duration::from_millis(5);
const FRAMES: usize = 200;
const REQUEST_BUDGET: Duration = Duration::from_micros(500);
const JOB_BUDGET: Duration = Duration::from_millis(1);

#[derive(Clone, Copy)]
enum Wake {
    Done,
    Now,
    At(Instant),
}

impl From<Drive> for Wake {
    fn from(drive: Drive) -> Wake {
        match drive {
            Drive::Idle => Wake::Done,
            Drive::Busy => Wake::Now,
            Drive::At(when) => Wake::At(when),
        }
    }
}

impl Wake {
    fn due(self, now: Instant) -> bool {
        match self {
            Wake::Done => false,
            Wake::Now => true,
            Wake::At(when) => when <= now,
        }
    }

    fn at(self, now: Instant) -> Option<Instant> {
        match self {
            Wake::Done => None,
            Wake::Now => Some(now),
            Wake::At(when) => Some(when),
        }
    }
}

struct Tasks {
    requests: Wake,
    jobs: Wake,
}

impl Tasks {
    fn after_a_request(&mut self) {
        self.requests = Wake::Now;
        self.jobs = Wake::Now;
    }

    fn run_due(&mut self, db: &mut LevelDb, now: Instant) -> bool {
        if self.requests.due(now) {
            self.requests = db.drive_requests(Instant::now() + REQUEST_BUDGET).into();
            true
        } else if self.jobs.due(now) {
            self.jobs = db.drive_jobs(Instant::now() + JOB_BUDGET).into();
            true
        } else {
            false
        }
    }

    fn next_wake(&self, now: Instant) -> Option<Instant> {
        [self.requests.at(now), self.jobs.at(now)]
            .into_iter()
            .flatten()
            .min()
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("block:{i:08}").into_bytes()
}

fn main() {
    let dir = std::env::temp_dir().join("bevy-leveldb-scheduler");
    std::fs::remove_dir_all(&dir).ok();
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(256 << 10);
    let mut db = LevelDb::open(&dir, options).unwrap();
    let mut tasks = Tasks {
        requests: Wake::Now,
        jobs: Wake::Now,
    };
    let mut pending: Vec<Ticket<()>> = Vec::new();
    let mut next_key = 0;
    let mut refused = 0;
    let mut slowest = Duration::ZERO;

    for _ in 0..FRAMES {
        let frame_end = Instant::now() + FRAME;

        for _ in 0..100 {
            if db.can_write() {
                pending.push(db.put(key(next_key), vec![7_u8; 400]));
                next_key += 1;
            } else {
                refused += 1;
            }
        }
        tasks.after_a_request();

        loop {
            let now = Instant::now();
            if now >= frame_end {
                break;
            }
            let started = Instant::now();
            if tasks.run_due(&mut db, now) {
                slowest = slowest.max(started.elapsed());
                continue;
            }
            match tasks.next_wake(now) {
                Some(when) if when < frame_end => {
                    std::thread::sleep(when.saturating_duration_since(now));
                }
                _ => std::thread::sleep(frame_end.saturating_duration_since(now)),
            }
        }

        pending.retain(|ticket| match db.take(ticket) {
            Some(result) => {
                result.unwrap();
                false
            }
            None => true,
        });
    }

    println!("wrote {next_key} blocks, {refused} refused while the database was behind");
    println!("{} writes still pending", pending.len());
    println!("slowest scheduler turn: {slowest:?}");
    println!("level 0 files: {:?}", level_zero(&mut db));

    let close = db.close();
    db.wait(&close).unwrap();
    std::fs::remove_dir_all(dir).ok();
}

fn level_zero(db: &mut LevelDb) -> Option<String> {
    let ticket = db.property(bevy_leveldb::Property::NumFilesAtLevel(0));
    db.wait(&ticket).unwrap()
}
