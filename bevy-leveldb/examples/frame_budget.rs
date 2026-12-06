use bevy_app::App;
use bevy_leveldb::{LevelDb, LevelDbPlugin, Offload, Options, Ticket, WriteOptions};
use bevy_tasks::{AsyncComputeTaskPool, IoTaskPool, TaskPool};
use std::time::{Duration, Instant};

const FRAMES: usize = 600;
const WRITES_PER_FRAME: usize = 50;
const READS_PER_FRAME: usize = 50;
const BUDGET: Duration = Duration::from_millis(1);

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % n as u64).unwrap_or(0)
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("{i:010}").into_bytes()
}

fn run(offload: Offload) {
    let dir = std::env::temp_dir().join("bevy-leveldb-frame-budget");
    let _ = std::fs::remove_dir_all(&dir);
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(256 << 10);
    let mut app = App::new();
    app.add_plugins(LevelDbPlugin::with_budget(BUDGET).with_offload(offload));
    app.insert_resource(LevelDb::open(&dir, options).unwrap());

    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut written = 0;
    let mut writes: Vec<Ticket<()>> = Vec::new();
    let mut reads: Vec<Ticket<Option<Vec<u8>>>> = Vec::new();
    let mut frames = Vec::with_capacity(FRAMES);
    for frame in 0..FRAMES {
        let mut db = app.world_mut().resource_mut::<LevelDb>();
        for i in 0..WRITES_PER_FRAME {
            let options = WriteOptions::default().sync(i == 0);
            writes.push(db.put_with(key(written), vec![b'v'; 400], options));
            written += 1;
        }
        if frame > 10 {
            for _ in 0..READS_PER_FRAME {
                reads.push(db.get(key(rng.below(written))));
            }
        }
        let started = Instant::now();
        app.update();
        frames.push(started.elapsed());
        let mut db = app.world_mut().resource_mut::<LevelDb>();
        writes.retain_mut(|ticket| db.take(ticket).is_none());
        reads.retain_mut(|ticket| db.take(ticket).is_none());
        std::thread::sleep(Duration::from_millis(4));
    }
    frames.sort();
    let pick = |percent: usize| frames[(frames.len() - 1) * percent / 100];
    let over = frames.iter().filter(|took| **took > BUDGET * 2).count();
    println!(
        "{offload:?}: median {:?}, p99 {:?}, max {:?}, {over} of {FRAMES} frames over twice the {BUDGET:?} budget, {} writes and {} reads unanswered",
        pick(50),
        pick(99),
        pick(100),
        writes.len(),
        reads.len()
    );
    drop(app);
    let _ = std::fs::remove_dir_all(&dir);
}

fn main() {
    AsyncComputeTaskPool::get_or_init(TaskPool::new);
    IoTaskPool::get_or_init(TaskPool::new);
    run(Offload::Frame);
    run(Offload::TaskPools);
}
