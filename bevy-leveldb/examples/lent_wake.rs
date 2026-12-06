use bevy_leveldb::{Drive, Lending, LevelDb, MemFiles, Options};
use std::sync::mpsc;
use std::task::Wake;
use std::time::{Duration, Instant};

struct Unpark(std::thread::Thread);

impl Wake for Unpark {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.0.unpark();
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("{i:010}").into_bytes()
}

fn run(with_waker: bool, gets: usize) -> Duration {
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(64 << 10)
        .block_cache_capacity(64 << 10);
    let mut db = LevelDb::open_with(MemFiles::new(), options).unwrap();
    for i in 0..20_000 {
        let put = db.put(key(i), vec![b'v'; 100]);
        db.discard(put);
        if i % 256 == 0 {
            db.drive(Instant::now() + Duration::from_millis(5));
        }
    }
    let idle = db.wait_idle();
    db.wait(idle).unwrap();
    db.set_lending(Lending::JobsAndIo);
    if with_waker {
        db.set_waker(std::sync::Arc::new(Unpark(std::thread::current())).into());
    }
    let (sink, runners) = mpsc::channel::<bevy_leveldb::IoRunner>();
    let worker = std::thread::spawn(move || {
        for runner in runners {
            runner.run();
        }
    });
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let started = Instant::now();
    for _ in 0..gets {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let mut ticket = db.get(key(usize::try_from(state % 20_000).unwrap()));
        loop {
            let status = db.drive(Instant::now() + Duration::from_millis(1));
            while let Some(runner) = db.lend_io() {
                sink.send(runner).unwrap();
            }
            if db.is_done(&ticket) {
                break;
            }
            match status {
                Drive::Busy => {}
                Drive::At(at) if with_waker => {
                    std::thread::park_timeout(at.saturating_duration_since(Instant::now()));
                }
                Drive::At(at) => std::thread::sleep(at.saturating_duration_since(Instant::now())),
                Drive::Idle => std::thread::park_timeout(Duration::from_millis(50)),
            }
        }
        db.take(&mut ticket).unwrap().unwrap();
    }
    let elapsed = started.elapsed();
    drop(sink);
    worker.join().unwrap();
    elapsed / u32::try_from(gets).unwrap()
}

fn main() {
    for round in 0..3 {
        println!(
            "round {round}: sleeping until At {:?} per get, waker {:?} per get",
            run(false, 1000),
            run(true, 1000)
        );
    }
}
