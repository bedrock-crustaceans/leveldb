//! Drives a `LevelDb` from a cooperative, single-threaded scheduler instead of the plugin.
//!
//! The database owns no thread: file operations, flushes and compactions all run inline on the
//! thread that calls the two driver calls below. Each call takes a time budget and returns a
//! `Drive` that the scheduler turns into a wake decision for its task.
//!
//! The budgets are soft: the clock is read between items, and one item, such as an fsync or a
//! table write, can take milliseconds on its own. The example prints how often each task overran
//! twice its budget. Move the database into a thread or task of your own, or lend its jobs with
//! `LevelDb::lend_job`, when the frame thread must never wait on the disk.

use bevy_leveldb::{Drive, LevelDb, Options, Ticket};
use std::time::{Duration, Instant};

const FRAME: Duration = Duration::from_millis(5);
const FRAMES: usize = 200;
const REQUEST_BUDGET: Duration = Duration::from_micros(500);
const JOB_BUDGET: Duration = Duration::from_millis(1);
const WRITES_PER_FRAME: usize = 1000;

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

#[derive(Clone, Copy)]
enum Task {
    Requests,
    Jobs,
}

impl Task {
    fn budget(self) -> Duration {
        match self {
            Task::Requests => REQUEST_BUDGET,
            Task::Jobs => JOB_BUDGET,
        }
    }
}

#[derive(Default)]
struct Turns {
    slowest: Duration,
    over: usize,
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

    fn run_due(&mut self, db: &mut LevelDb, now: Instant) -> Option<Task> {
        if self.requests.due(now) {
            self.requests = db.drive_requests(Instant::now() + REQUEST_BUDGET).into();
            Some(Task::Requests)
        } else if self.jobs.due(now) {
            self.jobs = db.drive_jobs(Instant::now() + JOB_BUDGET).into();
            Some(Task::Jobs)
        } else {
            None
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
        .write_buffer_size(256 << 10)
        .max_queued_write_bytes(1 << 20);
    let mut db = LevelDb::open(&dir, options).unwrap();
    let mut tasks = Tasks {
        requests: Wake::Now,
        jobs: Wake::Now,
    };
    let mut pending: Vec<Ticket<()>> = Vec::new();
    let mut next_key = 0;
    let mut refused = 0;
    let mut turns = [Turns::default(), Turns::default()];

    for _ in 0..FRAMES {
        let frame_end = Instant::now() + FRAME;

        for _ in 0..WRITES_PER_FRAME {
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
            if let Some(task) = tasks.run_due(&mut db, now) {
                let took = started.elapsed();
                let turn = &mut turns[task as usize];
                turn.slowest = turn.slowest.max(took);
                turn.over += usize::from(took > task.budget() * 2);
                continue;
            }
            match tasks.next_wake(now) {
                Some(when) if when < frame_end => {
                    std::thread::sleep(when.saturating_duration_since(now));
                }
                _ => std::thread::sleep(frame_end.saturating_duration_since(now)),
            }
        }

        pending.retain_mut(|ticket| match db.take(ticket) {
            Some(result) => {
                result.unwrap();
                false
            }
            None => true,
        });
    }

    println!("wrote {next_key} blocks, {refused} refused while the database was behind");
    println!("{} writes still pending", pending.len());
    for (name, turn) in ["requests", "jobs"].iter().zip(&turns) {
        println!(
            "{name}: slowest turn {:?}, {} turns over twice the budget",
            turn.slowest, turn.over
        );
    }
    println!("level 0 files: {:?}", level_zero(&mut db));

    let close = db.close();
    db.wait(close).unwrap();
    std::fs::remove_dir_all(dir).ok();
}

fn level_zero(db: &mut LevelDb) -> Option<String> {
    let ticket = db.property(bevy_leveldb::Property::NumFilesAtLevel(0));
    db.wait(ticket).unwrap()
}
