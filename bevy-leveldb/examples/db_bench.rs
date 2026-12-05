#![allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]

use std::path::{Path, PathBuf};
use std::time::Instant;

use bevy_leveldb::{LevelDb, Options, StdFiles, WriteBatch, WriteOptions};

const NUM: usize = 1_000_000;
const VALUE: usize = 100;
const KEY: usize = 16;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

struct Values {
    data: Vec<u8>,
    pos: usize,
}

impl Values {
    fn new() -> Values {
        let mut rng = Rng(301);
        let mut data = Vec::with_capacity(1 << 20);
        while data.len() < 1 << 20 {
            let raw: Vec<u8> = (0..VALUE / 2).map(|_| b' ' + rng.below(95) as u8).collect();
            data.extend_from_slice(&raw);
            data.extend_from_slice(&raw);
        }
        Values { data, pos: 0 }
    }

    fn take(&mut self, len: usize) -> &[u8] {
        if self.pos + len > self.data.len() {
            self.pos = 0;
        }
        self.pos += len;
        &self.data[self.pos - len..self.pos]
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("{i:016}").into_bytes()
}

struct Bench {
    mark: Instant,
    dir: PathBuf,
    options: Options,
    db: Option<LevelDb>,
}

impl Bench {
    fn fresh(&mut self) {
        self.db = None;
        let _ = std::fs::remove_dir_all(&self.dir);
        #[cfg(feature = "mmap")]
        let files = unsafe { StdFiles::new_mapped(&self.dir) };
        #[cfg(not(feature = "mmap"))]
        let files = StdFiles::new(&self.dir);
        self.db = Some(LevelDb::open_with(files, self.options.clone()).unwrap());
    }

    fn db(&mut self) -> &mut LevelDb {
        self.db.as_mut().unwrap()
    }

    fn report(&mut self, name: &str, started: Instant, ops: usize, bytes: usize) {
        let now = Instant::now();
        let gap = started.saturating_duration_since(self.mark).as_secs_f64() * 1e3;
        eprintln!("gap  {gap:.3} ms");
        eprintln!("{name}  {:.3} ms", (now - started).as_secs_f64() * 1e3);
        self.mark = now;
        let secs = started.elapsed().as_secs_f64();
        let rate = if bytes > 0 {
            format!("{:7.1} MB/s", bytes as f64 / 1_048_576.0 / secs)
        } else {
            String::new()
        };
        println!(
            "{name:<12} : {:>10.3} micros/op; {rate}",
            secs * 1e6 / ops as f64
        );
    }

    fn write(&mut self, name: &str, random: bool, ops: usize, len: usize, sync: bool) {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ name.len() as u64);
        let mut values = Values::new();
        let options = if sync {
            WriteOptions::synced()
        } else {
            WriteOptions::default()
        };
        let started = Instant::now();
        for i in 0..ops {
            let k = if random { rng.below(NUM) } else { i };
            let mut batch = WriteBatch::new();
            batch.put(&key(k), values.take(len));
            let db = self.db();
            let ticket = db.write_with(batch, options);
            db.wait(&ticket).unwrap();
        }
        self.report(name, started, ops, ops * (KEY + len));
    }

    fn read_random(&mut self, name: &str) {
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        let mut found = 0;
        let started = Instant::now();
        for _ in 0..NUM {
            let db = self.db();
            let ticket = db.get(key(rng.below(NUM)));
            found += usize::from(db.wait(&ticket).unwrap().is_some());
        }
        self.report(name, started, NUM, 0);
        eprintln!("  ({found} of {NUM} found)");
    }

    fn read_seq(&mut self, name: &str, reverse: bool, page: usize) {
        let started = Instant::now();
        let mut bytes = 0;
        let mut seen = 0;
        let db = self.db();
        let ticket = db.cursor();
        let iter = db.wait(&ticket).unwrap();
        let ticket = if reverse {
            db.iter_seek_to_last(&iter)
        } else {
            db.iter_seek_to_first(&iter)
        };
        if let Some((k, v)) = db.wait(&ticket).unwrap() {
            bytes += k.len() + v.len();
            seen += 1;
        }
        while seen < NUM {
            let mut moved = 0;
            if page == 1 {
                let ticket = if reverse {
                    db.iter_retreat(&iter)
                } else {
                    db.iter_advance(&iter)
                };
                if let Some((k, v)) = db.wait(&ticket).unwrap() {
                    bytes += k.len() + v.len();
                    moved += 1;
                }
            } else {
                let ticket = if reverse {
                    db.iter_prev_page(&iter, page, usize::MAX)
                } else {
                    db.iter_next_page(&iter, page, usize::MAX)
                };
                for (k, v) in db.wait(&ticket).unwrap().iter() {
                    bytes += k.len() + v.len();
                    moved += 1;
                }
            }
            if moved == 0 {
                break;
            }
            seen += moved;
        }
        let ticket = db.close_iter(iter);
        db.wait(&ticket).unwrap();
        self.report(name, started, seen, bytes);
    }

    fn compact(&mut self) {
        let started = Instant::now();
        let db = self.db();
        let ticket = db.compact_range(None, None);
        db.wait(&ticket).unwrap();
        self.report("compact", started, 1, 0);
    }
}

fn main() {
    let snappy = std::env::args().any(|a| a == "--snappy");
    let dir = std::env::args()
        .skip_while(|a| a != "--db")
        .nth(1)
        .map_or_else(|| std::env::temp_dir().join("ldb-bench"), PathBuf::from);
    let mut options = Options::default().create_if_missing(true);
    if !snappy {
        options = options.no_compression();
    }
    if std::env::args().any(|a| a == "--verify") {
        options = options.verify_checksums(true);
    }
    println!(
        "Keys: {KEY} bytes, Values: {VALUE} bytes, Entries: {NUM}, compression: {}",
        if snappy { "snappy" } else { "none" }
    );
    let mut b = Bench {
        mark: Instant::now(),
        dir,
        options,
        db: None,
    };
    b.fresh();
    b.write("fillseq", false, NUM, VALUE, false);
    b.fresh();
    b.write("fillsync", true, NUM / 1000, VALUE, true);
    b.fresh();
    b.write("fillrandom", true, NUM, VALUE, false);
    b.write("overwrite", true, NUM, VALUE, false);
    b.read_random("readrandom");
    b.read_random("readrandom");
    b.read_seq("readseq", false, 1);
    b.read_seq("readreverse", true, 1);
    b.read_seq("readseq/100", false, 100);
    b.compact();
    b.read_random("readrandom");
    b.read_seq("readseq", false, 1);
    b.read_seq("readreverse", true, 1);
    b.fresh();
    b.write("fill100K", true, NUM / 1000, 100_000, false);
    b.db = None;
    remove(&b.dir);
}

fn remove(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}
