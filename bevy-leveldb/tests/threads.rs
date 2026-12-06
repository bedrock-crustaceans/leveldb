mod support;

use leveldb::engine::Bytes;

use bevy_leveldb::files::{FileId, MemHandle};
use bevy_leveldb::{
    Drive, Files, IoRunner, JobKind, JobRunner, Lending as Policy, LevelDb, MemFiles, Result,
    Ticket, TicketValue, WriteBatch, WriteOptions,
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
        wait(&mut db, ticket).unwrap();
    }
    let flush = db.flush();
    wait(&mut db, flush).unwrap();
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

    fn settle<T: TicketValue>(
        &mut self,
        db: &mut LevelDb,
        mut ticket: Ticket<T>,
        policy: Policy,
    ) -> T {
        if matches!(self, Lending::Held(_) | Lending::Racing(_)) {
            db.set_lending(policy);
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
        db.set_lending(if matches!(self, Lending::Thread(_) | Lending::Held(_)) {
            policy
        } else {
            Policy::Off
        });
        let started = Instant::now();
        loop {
            self.lend(db);
            if let Some(result) = db.take(&mut ticket) {
                return result.unwrap();
            }
            match db.drive(Instant::now() + Duration::from_millis(5)) {
                Drive::Idle if !db.wants_drive() => {
                    return db
                        .take(&mut ticket)
                        .expect("idle without an answer")
                        .unwrap();
                }
                Drive::Idle | Drive::Busy => {}
                Drive::At(_) => sleep(Duration::from_micros(100)),
            }
            assert!(started.elapsed() < Duration::from_secs(60), "stalled");
        }
    }
}

fn lent_workload(lending: &mut Lending) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    lent_workload_with(lending, Policy::JobsAndIo)
}

fn lent_workload_with(lending: &mut Lending, policy: Policy) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut db = open_ready(
        LevelDb::open_in_memory(
            small_options()
                .inline_decode_limit(0)
                .verify_checksums(true),
        )
        .unwrap(),
    );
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
        lending.settle(&mut db, ticket, policy);
    }
    let compact = db.compact_range(None, None);
    lending.settle(&mut db, compact, policy);
    let idle = db.wait_idle();
    lending.settle(&mut db, idle, policy);
    (0..700)
        .map(|i| {
            let ticket = db.get(key(i));
            (key(i), lending.settle(&mut db, ticket, policy))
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
    let lent = lent_workload_with(&mut Lending::Thread(sink), Policy::Everything);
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
    db.set_lending(Policy::JobsAndIo);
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
    db.wait(idle).unwrap();
    assert!(!runner.step());
    for i in 0..written {
        let ticket = db.get(key(i));
        assert_eq!(db.wait(ticket).unwrap(), Some(value(i)));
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
    db.set_lending(Policy::JobsAndIo);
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
    db.set_lending(Policy::JobsAndIo);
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

fn flushed_cold_db(name: &str, count: usize) -> (TempDir, LevelDb) {
    let dir = TempDir::new(name);
    let options = || small_options().inline_decode_limit(0);
    let mut db = open_ready(LevelDb::open(dir.path(), options()).unwrap());
    for i in 0..count {
        put(&mut db, &key(i), &value(i));
    }
    let idle = db.wait_idle();
    wait(&mut db, idle).unwrap();
    let close = db.close();
    wait(&mut db, close).unwrap();
    drop(db);
    let db = open_ready(LevelDb::open(dir.path(), options()).unwrap());
    (dir, db)
}

fn drive_until_done<T: TicketValue>(db: &mut LevelDb, mut ticket: Ticket<T>) -> T {
    let started = Instant::now();
    loop {
        if let Some(result) = db.take(&mut ticket) {
            return result.unwrap();
        }
        db.drive(Instant::now() + Duration::from_millis(5));
        assert!(started.elapsed() < Duration::from_secs(30), "stalled");
    }
}

#[test]
fn test_jobs_lending_never_stalls_reads() {
    let (_dir, mut db) = flushed_cold_db("jobs-lending-reads", 300);
    db.set_lending(Policy::Jobs);
    assert_eq!(db.lending(), Policy::Jobs);
    for i in (0..300).step_by(7) {
        let ticket = db.get(key(i));
        assert_eq!(drive_until_done(&mut db, ticket), Some(value(i)));
    }
    assert!(db.lend_io().is_none());
}

#[test]
fn test_jobs_lending_lends_flushes_but_not_io() {
    let mut db = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    db.set_lending(Policy::Jobs);
    let mut runner = None;
    for i in 0..2000 {
        let ticket = db.put(key(i), value(i));
        db.discard(ticket);
        db.drive(Instant::now() + Duration::from_millis(5));
        assert!(db.lend_io().is_none());
        runner = db.lend_job();
        if runner.is_some() {
            break;
        }
    }
    let runner = runner.expect("a flush to lend");
    assert_eq!(runner.kind(), JobKind::Flush);
}

#[test]
fn test_drive_jobs_steps_flushes_but_not_decodes() {
    let (_dir, mut db) = flushed_cold_db("drive-jobs-decodes", 300);
    let ticket = db.get(key(150));
    for _ in 0..200 {
        db.drive_jobs(Instant::now() + Duration::from_millis(5));
    }
    assert!(!db.is_done(&ticket));
    assert_eq!(drive_until_done(&mut db, ticket), Some(value(150)));
}

#[test]
fn test_drive_jobs_runs_the_background_jobs() {
    let mut db = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    for i in 0..600 {
        let ticket = db.put(key(i), value(i));
        db.discard(ticket);
        db.drive_requests(Instant::now() + Duration::from_millis(5));
    }
    let started = Instant::now();
    while db.drive_jobs(Instant::now() + Duration::from_millis(5)) != Drive::Idle {
        assert!(started.elapsed() < Duration::from_secs(30), "stalled");
    }
    let mut files = 0;
    for level in 0..7 {
        let count = db.property(bevy_leveldb::Property::NumFilesAtLevel(level));
        files += drive_until_done(&mut db, count)
            .and_then(|count| count.parse::<usize>().ok())
            .unwrap_or(0);
    }
    assert!(files > 0);
}

struct Wakes(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn lent_sync(dir: &TempDir, wakes: Option<&Arc<Wakes>>) -> (LevelDb, IoRunner) {
    let mut db = open_ready(LevelDb::open(dir.path(), small_options()).unwrap());
    db.set_lending(Policy::JobsAndIo);
    if let Some(wakes) = wakes {
        db.set_waker(Arc::clone(wakes).into());
    }
    let put = db.put_with(key(1), value(1), sync_options());
    db.discard(put);
    for _ in 0..100 {
        db.drive(Instant::now() + Duration::from_millis(1));
        if let Some(held) = db.lend_io() {
            return (db, held);
        }
    }
    panic!("a sync to lend");
}

#[test]
fn test_a_lent_io_wakes_the_waker_and_drive_stops_hinting() {
    let dir = TempDir::new("waker-io");
    let wakes = Arc::new(Wakes(std::sync::atomic::AtomicUsize::new(0)));
    let (mut db, held) = lent_sync(&dir, Some(&wakes));
    assert_eq!(db.lent_io(), 1);
    assert_eq!(db.drive(Instant::now()), Drive::Idle);
    let before = wakes.0.load(std::sync::atomic::Ordering::SeqCst);
    std::thread::spawn(move || held.run()).join().unwrap();
    assert!(wakes.0.load(std::sync::atomic::Ordering::SeqCst) > before);
    assert_eq!(db.drive(Instant::now()), Drive::Busy);
}

#[test]
fn test_without_a_waker_drive_polls_while_io_is_lent() {
    let dir = TempDir::new("no-waker-io");
    let (mut db, held) = lent_sync(&dir, None);
    assert!(matches!(db.drive(Instant::now()), Drive::At(_)));
    held.run();
}

#[test]
fn test_a_runner_dropped_unrun_wakes_the_waker() {
    let dir = TempDir::new("waker-drop");
    let wakes = Arc::new(Wakes(std::sync::atomic::AtomicUsize::new(0)));
    let (_db, held) = lent_sync(&dir, Some(&wakes));
    drop(held);
    assert_eq!(wakes.0.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn test_a_stepped_job_wakes_the_waker() {
    let wakes = Arc::new(Wakes(std::sync::atomic::AtomicUsize::new(0)));
    let mut db = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
    db.set_lending(Policy::Jobs);
    db.set_waker(Arc::clone(&wakes).into());
    let mut runner = None;
    for i in 0..2000 {
        let ticket = db.put(key(i), value(i));
        db.discard(ticket);
        db.drive(Instant::now() + Duration::from_millis(5));
        runner = db.lend_job();
        if runner.is_some() {
            break;
        }
    }
    let mut runner = runner.expect("a flush to lend");
    while runner.step() {}
    assert!(wakes.0.load(std::sync::atomic::Ordering::SeqCst) > 0);
}
