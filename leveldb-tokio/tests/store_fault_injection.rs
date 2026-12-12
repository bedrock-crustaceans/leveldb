mod support;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use leveldb::engine::Bytes;
use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, Result};
use support::scratch::SplitMix;

type MemHandle = <MemFiles as Files>::Handle;

#[derive(Default)]
struct Extent {
    written: usize,
    durable: usize,
}

#[derive(Default)]
struct Ledger {
    recording: bool,
    extents: HashMap<FileId, Extent>,
    born_since_sync: HashSet<FileId>,
    tables_dirty_at_manifest_sync: HashSet<FileId>,
}

#[derive(Clone, Copy)]
enum Event {
    Created(FileId),
    Appended(FileId, usize),
    Synced(FileId),
    Renamed(FileId, FileId),
    Removed(FileId),
}

impl Ledger {
    fn record(&mut self, event: Event) {
        if !self.recording {
            return;
        }
        match event {
            Event::Created(id) => {
                self.extents.insert(id, Extent::default());
                self.born_since_sync.insert(id);
            }
            Event::Appended(id, n) => {
                if let Some(e) = self.extents.get_mut(&id) {
                    e.written += n;
                }
            }
            Event::Synced(id) => {
                if let Some(e) = self.extents.get_mut(&id) {
                    e.durable = e.written;
                }
                self.born_since_sync.clear();
                if matches!(id, FileId::Descriptor(_)) {
                    let dirty = self
                        .extents
                        .iter()
                        .filter(|(f, e)| matches!(f, FileId::Table(_)) && e.written != e.durable)
                        .map(|(f, _)| *f);
                    let dirty: Vec<FileId> = dirty.collect();
                    self.tables_dirty_at_manifest_sync.extend(dirty);
                }
            }
            Event::Renamed(from, to) => {
                if let Some(e) = self.extents.remove(&from) {
                    self.extents.insert(to, e);
                }
                if self.born_since_sync.remove(&from) {
                    self.born_since_sync.insert(to);
                }
            }
            Event::Removed(id) => {
                self.extents.remove(&id);
                self.born_since_sync.remove(&id);
            }
        }
    }
}

struct Tracked {
    inner: MemHandle,
    id: Option<FileId>,
}

struct JournalingFiles {
    mem: MemFiles,
    ledger: Arc<Mutex<Ledger>>,
}

impl JournalingFiles {
    fn note(&self, event: Event) {
        self.ledger.lock().unwrap().record(event);
    }

    fn tracked(inner: MemHandle, id: FileId) -> Tracked {
        Tracked {
            inner,
            id: Some(id),
        }
    }
}

impl Files for JournalingFiles {
    type Handle = Tracked;

    fn lock(&self) -> Result<Tracked> {
        Ok(Tracked {
            inner: self.mem.lock()?,
            id: None,
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.mem.list()
    }

    fn open(&self, file: FileId) -> Result<Tracked> {
        Ok(Self::tracked(self.mem.open(file)?, file))
    }

    fn create(&self, file: FileId) -> Result<Tracked> {
        let inner = self.mem.create(file)?;
        self.note(Event::Created(file));
        Ok(Self::tracked(inner, file))
    }

    fn open_append(&self, file: FileId) -> Result<Tracked> {
        Ok(Self::tracked(self.mem.open_append(file)?, file))
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.mem.read_all(file)
    }

    fn read(&self, handle: &Tracked, offset: u64, len: usize) -> Result<Bytes> {
        self.mem.read(&handle.inner, offset, len)
    }

    fn append(&self, handle: &Tracked, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let n = data.len();
        let leftover = self.mem.append(&handle.inner, data)?;
        if let Some(id) = handle.id {
            self.note(Event::Appended(id, n));
        }
        Ok(leftover)
    }

    fn sync(&self, handle: &Tracked) -> Result<()> {
        self.mem.sync(&handle.inner)?;
        if let Some(id) = handle.id {
            self.note(Event::Synced(id));
        }
        Ok(())
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.mem.rename(from, to)?;
        self.note(Event::Renamed(from, to));
        Ok(())
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.mem.remove(file)?;
        self.note(Event::Removed(file));
        Ok(())
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.mem.archive(file)
    }

    fn sync_dir(&self) -> Result<()> {
        self.mem.sync_dir()
    }
}

struct CrashLab {
    mem: MemFiles,
    ledger: Arc<Mutex<Ledger>>,
}

#[derive(Clone, Copy, PartialEq)]
enum PowerLoss {
    TruncateToDurable,
    ForgetNewFiles,
}

impl CrashLab {
    fn new() -> CrashLab {
        let ledger = Ledger {
            recording: true,
            ..Ledger::default()
        };
        CrashLab {
            mem: MemFiles::new(),
            ledger: Arc::new(Mutex::new(ledger)),
        }
    }

    fn files(&self) -> JournalingFiles {
        JournalingFiles {
            mem: self.mem.clone(),
            ledger: self.ledger.clone(),
        }
    }

    fn recording(&self, on: bool) {
        self.ledger.lock().unwrap().recording = on;
    }

    async fn open(&self, opts: &Options) -> Db {
        self.recording(true);
        loop {
            match Db::open_with(self.files(), opts.clone()).await {
                Err(e) if e.kind() == ErrorKind::Locked => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                res => return res.unwrap(),
            }
        }
    }

    async fn crash(&self, db: Db, loss: PowerLoss) {
        self.recording(false);
        drop(db);
        while self.mem.lock().is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let ledger = self.ledger.lock().unwrap();
        match loss {
            PowerLoss::TruncateToDurable => {
                for (id, extent) in &ledger.extents {
                    if let Some(mut bytes) = self.mem.read_file(*id)
                        && bytes.len() > extent.durable
                    {
                        bytes.truncate(extent.durable);
                        self.mem.write_file(*id, bytes);
                    }
                }
            }
            PowerLoss::ForgetNewFiles => {
                for id in &ledger.born_since_sync {
                    let _ = self.mem.remove_file(*id);
                }
            }
        }
    }
}

fn opts() -> Options {
    Options::default().create_if_missing(true)
}

fn key(n: usize) -> Vec<u8> {
    format!("{n:016}").into_bytes()
}

fn value(n: usize) -> Vec<u8> {
    let mut rng = SplitMix::new(n as u64 + 1);
    (0..1000)
        .map(|_| b' ' + u8::try_from(rng.below(95)).unwrap())
        .collect()
}

async fn wipe(db: &Db) {
    let cursor = db.cursor().await.unwrap();
    let mut doomed = Vec::new();
    let mut at = cursor.seek_to_first().await.unwrap();
    while let Some((k, _)) = at {
        doomed.push(k);
        at = cursor.advance().await.unwrap();
    }
    drop(cursor);
    for k in doomed {
        db.delete(&k).await.unwrap();
    }
}

#[tokio::test]
async fn tables_are_synced_before_the_manifest_commits_them() {
    let lab = CrashLab::new();
    let db = Db::open_with(lab.files(), opts()).await.unwrap();

    for generation in 0..2 {
        for n in 0..100 {
            db.put(key(n), value(n + generation)).await.unwrap();
        }
        db.flush().await.unwrap();
    }
    db.compact_range(None, None).await.unwrap();
    db.wait_idle().await.unwrap();

    let tables: Vec<FileId> = lab
        .mem
        .files()
        .into_keys()
        .filter(|id| matches!(id, FileId::Table(_)))
        .collect();
    assert_ne!(tables.len(), 0);
    let ledger = lab.ledger.lock().unwrap();
    for table in tables {
        assert!(
            !ledger.tables_dirty_at_manifest_sync.contains(&table),
            "{table:?} was referenced by the MANIFEST before it was synced"
        );
    }
}

#[tokio::test]
async fn crashes_keep_synced_data_and_discard_the_rest() {
    const ROUNDS: usize = 3;
    const MAX_KEYS: usize = 2000;

    let lab = CrashLab::new();
    let opts = opts().paranoid_checks(true).block_cache_capacity(100);
    let mut rng = SplitMix::new(0);
    let mut db = lab.open(&opts).await;

    for _ in 0..ROUNDS {
        let durable = rng.below(MAX_KEYS);
        let volatile = rng.below(MAX_KEYS);
        for loss in [PowerLoss::TruncateToDurable, PowerLoss::ForgetNewFiles] {
            wipe(&db).await;
            for n in 0..durable {
                db.put(key(n), value(n)).await.unwrap();
            }
            db.compact_range(None, None).await.unwrap();
            db.wait_idle().await.unwrap();
            for n in durable..durable + volatile {
                db.put(key(n), value(n)).await.unwrap();
            }

            lab.crash(db, loss).await;
            db = lab.open(&opts).await;

            let kept = match loss {
                PowerLoss::TruncateToDurable => durable,
                PowerLoss::ForgetNewFiles => durable + volatile,
            };
            for n in 0..kept {
                assert_eq!(
                    db.get(key(n)).await.unwrap(),
                    Some(value(n)),
                    "lost key {n}"
                );
            }
            for n in kept..durable + volatile {
                assert!(db.get(key(n)).await.unwrap().is_none(), "key {n} survived");
            }

            lab.crash(db, loss).await;
            db = lab.open(&opts).await;
        }
    }
}
