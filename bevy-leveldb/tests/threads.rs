mod support;

use leveldb::engine::Bytes;

use bevy_leveldb::files::{FileId, MemHandle};
use bevy_leveldb::{
    Drive, Files, IoRunner, JobKind, JobRunner, LevelDb, MemFiles, Result, Ticket, TicketValue,
    WriteBatch, WriteOptions,
};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{ThreadId, current, sleep};
use std::time::{Duration, Instant};
use support::*;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Sync(ThreadId),
    SyncDone,
    Unlock,
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<Event>>>);

impl Log {
    fn push(&self, event: Event) {
        self.0.lock().unwrap().push(event);
    }

    fn events(&self) -> Vec<Event> {
        self.0.lock().unwrap().clone()
    }
}

struct Tracked {
    inner: MemHandle,
    locked: Option<Log>,
}

impl Drop for Tracked {
    fn drop(&mut self) {
        if let Some(log) = &self.locked {
            log.push(Event::Unlock);
        }
    }
}

struct Recording {
    inner: MemFiles,
    log: Log,
    sync_delay: Duration,
}

fn wrap(inner: MemHandle) -> Tracked {
    Tracked {
        inner,
        locked: None,
    }
}

impl Recording {
    fn new(sync_delay: Duration) -> (Recording, Log) {
        let log = Log::default();
        let files = Recording {
            inner: MemFiles::new(),
            log: log.clone(),
            sync_delay,
        };
        (files, log)
    }
}

impl Files for Recording {
    type Handle = Tracked;

    fn lock(&self) -> Result<Tracked> {
        Ok(Tracked {
            inner: self.inner.lock()?,
            locked: Some(self.log.clone()),
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.inner.list()
    }

    fn open(&self, file: FileId) -> Result<Tracked> {
        self.inner.open(file).map(wrap)
    }

    fn create(&self, file: FileId) -> Result<Tracked> {
        self.inner.create(file).map(wrap)
    }

    fn open_append(&self, file: FileId) -> Result<Tracked> {
        self.inner.open_append(file).map(wrap)
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.inner.read_all(file)
    }

    fn read(&self, handle: &Tracked, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read(&handle.inner, offset, len)
    }

    fn append(&self, handle: &Tracked, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.inner.append(&handle.inner, data)
    }

    fn sync(&self, handle: &Tracked) -> Result<()> {
        self.log.push(Event::Sync(current().id()));
        sleep(self.sync_delay);
        let result = self.inner.sync(&handle.inner);
        self.log.push(Event::SyncDone);
        result
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.inner.remove(file)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.inner.archive(file)
    }

    fn sync_dir(&self) -> Result<()> {
        self.log.push(Event::Sync(current().id()));
        let result = self.inner.sync_dir();
        self.log.push(Event::SyncDone);
        result
    }
}

fn sync_options() -> WriteOptions {
    WriteOptions::default().sync(true)
}

#[test]
fn test_file_operations_run_on_the_driving_thread() {
    let (files, log) = Recording::new(Duration::ZERO);
    let mut db = open_ready(LevelDb::open_with(files, small_options()).unwrap());
    for i in 0..40 {
        let ticket = db.put_with(key(i), value(i), sync_options());
        wait(&mut db, &ticket).unwrap();
    }
    let flush = db.flush();
    wait(&mut db, &flush).unwrap();
    drop(db);
    let events = log.events();
    assert!(
        events
            .iter()
            .filter(|event| matches!(event, Event::Sync(_)))
            .count()
            >= 40
    );
    assert!(events.iter().all(
        |event| matches!(event, Event::Sync(thread) if *thread == current().id())
            || matches!(event, Event::SyncDone | Event::Unlock)
    ));
    assert_eq!(events.last(), Some(&Event::Unlock));
}

enum Lent {
    Job(JobRunner),
    Io(IoRunner),
}

enum Lending {
    Inline,
    Thread(mpsc::Sender<Lent>),
    Held(Vec<Lent>),
    Racing(mpsc::Sender<Lent>),
    Dropped,
}

impl Lending {
    fn lend(&mut self, db: &mut LevelDb) {
        while !matches!(self, Lending::Inline)
            && let Some(runner) = db
                .lend_job()
                .map(Lent::Job)
                .or_else(|| db.lend_io().map(Lent::Io))
        {
            match self {
                Lending::Inline => {}
                Lending::Thread(sink) | Lending::Racing(sink) => sink.send(runner).unwrap(),
                Lending::Held(held) => held.push(runner),
                Lending::Dropped => drop(runner),
            }
        }
    }

    fn settle<T: TicketValue>(&mut self, db: &mut LevelDb, ticket: &Ticket<T>) -> T {
        if matches!(self, Lending::Held(_) | Lending::Racing(_)) {
            db.set_lending(true);
            self.lend(db);
            while matches!(
                db.drive(Instant::now() + Duration::from_millis(1)),
                Drive::Busy
            ) {
                self.lend(db);
            }
            self.lend(db);
            return db.wait(ticket).unwrap();
        }
        db.set_lending(matches!(self, Lending::Thread(_) | Lending::Held(_)));
        let started = Instant::now();
        loop {
            self.lend(db);
            if let Some(result) = db.take(ticket) {
                return result.unwrap();
            }
            match db.drive(Instant::now() + Duration::from_millis(5)) {
                Drive::Idle if !db.wants_drive() => {
                    return db.take(ticket).expect("idle without an answer").unwrap();
                }
                Drive::Idle | Drive::Busy => {}
                Drive::At(_) => sleep(Duration::from_micros(100)),
            }
            assert!(started.elapsed() < Duration::from_secs(60), "stalled");
        }
    }
}

fn lent_workload(lending: &mut Lending) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    lent_workload_with(lending, false)
}

fn lent_workload_with(
    lending: &mut Lending,
    lend_decodes: bool,
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut db = open_ready(
        LevelDb::open_in_memory(
            small_options()
                .inline_decode_limit(0)
                .verify_checksums(true),
        )
        .unwrap(),
    );
    db.set_lend_decodes(lend_decodes);
    let mut state = 0x2545_F491_4F6C_DD1D_u64;
    for round in 0..8 {
        let mut batch = WriteBatch::new();
        for i in 0..150 {
            let k = key(usize::try_from(xorshift(&mut state) % 700).unwrap());
            if i % 7 == 0 {
                batch.delete(&k);
            } else {
                batch.put(&k, format!("r{round}-{i}-{}", "z".repeat(60)).as_bytes());
            }
        }
        let ticket = db.write(batch);
        lending.settle(&mut db, &ticket);
    }
    let compact = db.compact_range(None, None);
    lending.settle(&mut db, &compact);
    let idle = db.wait_idle();
    lending.settle(&mut db, &idle);
    (0..700)
        .map(|i| {
            let ticket = db.get(key(i));
            (key(i), lending.settle(&mut db, &ticket))
        })
        .collect()
}

#[test]
fn test_jobs_stepped_on_another_thread_produce_the_same_data() {
    let inline = lent_workload(&mut Lending::Inline);
    assert!(inline.iter().any(|(_, value)| value.is_some()));
    let (sink, runners) = mpsc::channel::<Lent>();
    let stepper = std::thread::spawn(move || {
        let (mut jobs, mut io) = (0, 0);
        for runner in runners {
            match runner {
                Lent::Job(runner) => {
                    runner.run();
                    jobs += 1;
                }
                Lent::Io(runner) => {
                    runner.run();
                    io += 1;
                }
            }
        }
        (jobs, io)
    });
    let lent = lent_workload(&mut Lending::Thread(sink));
    let (jobs, io) = stepper.join().unwrap();
    assert!(jobs > 0 && io > 0);
    assert_eq!(inline, lent);
}

#[test]
fn test_decodes_lent_to_another_thread_produce_the_same_data() {
    let inline = lent_workload(&mut Lending::Inline);
    let (sink, runners) = mpsc::channel::<Lent>();
    let stepper = std::thread::spawn(move || {
        let mut decodes = 0;
        for runner in runners {
            match runner {
                Lent::Job(runner) => {
                    decodes += usize::from(runner.kind() == JobKind::Decode);
                    runner.run();
                }
                Lent::Io(runner) => runner.run(),
            }
        }
        decodes
    });
    let lent = lent_workload_with(&mut Lending::Thread(sink), true);
    assert!(stepper.join().unwrap() > 0);
    assert_eq!(inline, lent);
}

#[test]
fn test_wait_takes_back_jobs_nobody_steps() {
    let mut lending = Lending::Held(Vec::new());
    let inline = lent_workload(&mut Lending::Inline);
    assert_eq!(inline, lent_workload(&mut lending));
    let Lending::Held(held) = lending else {
        unreachable!()
    };
    assert!(held.iter().any(|runner| matches!(runner, Lent::Io(_))));
    assert!(held.into_iter().all(|runner| match runner {
        Lent::Job(mut runner) => !runner.step(),
        Lent::Io(runner) => {
            runner.run();
            true
        }
    }));
}

#[test]
fn test_wait_takes_back_a_held_flush() {
    let mut db = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    db.set_lending(true);
    let mut runner = None;
    let mut written = 0;
    while runner.is_none() && written < 2000 {
        let ticket = db.put(key(written), value(written));
        db.discard(ticket);
        written += 1;
        let _ = db.drive_requests(Instant::now() + Duration::from_millis(5));
        while let Some(io) = db.lend_io() {
            io.run();
        }
        runner = db.lend_job();
    }
    let mut runner = runner.expect("a flush to lend");
    let idle = db.wait_idle();
    db.wait(&idle).unwrap();
    assert!(!runner.step());
    for i in 0..written {
        let ticket = db.get(key(i));
        assert_eq!(db.wait(&ticket).unwrap(), Some(value(i)));
    }
}

#[test]
fn test_a_dropped_runner_gives_its_job_back() {
    let inline = lent_workload(&mut Lending::Inline);
    assert_eq!(inline, lent_workload(&mut Lending::Dropped));
}

#[test]
fn test_dropping_the_database_takes_back_a_lent_job() {
    let mut db = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    db.set_lending(true);
    let mut runner = None;
    for i in 0..2000 {
        let ticket = db.put(key(i), value(i));
        db.discard(ticket);
        let _ = db.drive_requests(Instant::now() + Duration::from_millis(5));
        while let Some(io) = db.lend_io() {
            io.run();
        }
        runner = db.lend_job();
        if runner.is_some() {
            break;
        }
    }
    let mut runner = runner.expect("a flush to lend");
    assert!(db.wants_drive());
    drop(db);
    assert!(!runner.step());
}

#[test]
fn test_dropping_the_database_runs_a_lent_sync_and_releases_the_lock() {
    let dir = TempDir::new("lent-sync");
    let mut db = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());
    db.set_lending(true);
    let put = db.put_with(key(1), value(1), sync_options());
    let mut held = None;
    for _ in 0..100 {
        let _ = db.drive(Instant::now() + Duration::from_millis(1));
        held = db.lend_io();
        if held.is_some() {
            break;
        }
    }
    let held = held.expect("a sync to lend");
    assert!(!db.is_done(&put));
    drop(put);
    drop(db);
    held.run();
    let mut db = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());
    assert_eq!(get(&mut db, &key(1)), Some(value(1)));
}

fn stepper(runners: mpsc::Receiver<Lent>) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        for runner in runners {
            match runner {
                Lent::Job(mut runner) => {
                    while runner.step() {
                        std::thread::yield_now();
                    }
                }
                Lent::Io(runner) => runner.run(),
            }
        }
    })
}

#[test]
fn test_wait_racing_a_thread_that_steps_the_same_runners_keeps_the_data() {
    let inline = lent_workload(&mut Lending::Inline);
    for _ in 0..5 {
        let (sink, runners) = mpsc::channel::<Lent>();
        let thread = stepper(runners);
        assert_eq!(inline, lent_workload(&mut Lending::Racing(sink)));
        thread.join().unwrap();
    }
}
