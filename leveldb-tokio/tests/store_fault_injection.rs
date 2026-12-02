//! Crash-durability tests ported from LevelDB's `fault_injection_test.cc`.
//!
//! `CrashIo` tracks, per file, how many bytes were written and how many of those were made durable
//! by a sync. Simulating a crash drops everything past the last sync (or removes files created
//! since the last sync, as an unsynced directory entry would be lost), and the store must then
//! recover every write it acknowledged as durable.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Db, ErrorKind, Options, Result};

#[derive(Default)]
struct FileState {
    pos: usize,
    synced: usize,
}

#[derive(Default)]
struct CrashState {
    active: bool,
    files: HashMap<FileId, FileState>,
    new_since_sync: HashSet<FileId>,
    tables_unsynced_at_manifest_sync: HashSet<FileId>,
}

struct CrashIo {
    base: MemFiles,
    state: Arc<Mutex<CrashState>>,
}

struct CrashHandle {
    inner: <MemFiles as Files>::Handle,
    file: Option<FileId>,
}

impl CrashIo {
    fn track(&self, tracked: Tracked) {
        let mut st = self.state.lock().unwrap();
        if st.active {
            st.apply(tracked);
        }
    }

    fn wrap(inner: <MemFiles as Files>::Handle, file: FileId) -> CrashHandle {
        CrashHandle {
            inner,
            file: Some(file),
        }
    }
}

impl Files for CrashIo {
    type Handle = CrashHandle;

    fn lock(&self) -> Result<CrashHandle> {
        Ok(CrashHandle {
            inner: self.base.lock()?,
            file: None,
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.base.list()
    }

    fn open(&self, file: FileId) -> Result<CrashHandle> {
        Ok(CrashIo::wrap(self.base.open(file)?, file))
    }

    fn create(&self, file: FileId) -> Result<CrashHandle> {
        let handle = self.base.create(file)?;
        self.track(Tracked::Create(file));
        Ok(CrashIo::wrap(handle, file))
    }

    fn open_append(&self, file: FileId) -> Result<CrashHandle> {
        Ok(CrashIo::wrap(self.base.open_append(file)?, file))
    }

    fn read_all(&self, file: FileId) -> Result<Vec<u8>> {
        self.base.read_all(file)
    }

    fn read(&self, handle: &CrashHandle, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.base.read(&handle.inner, offset, len)
    }

    fn append(&self, handle: &CrashHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let len = data.len();
        let kept = self.base.append(&handle.inner, data)?;
        if let Some(file) = handle.file {
            self.track(Tracked::Append(file, len));
        }
        Ok(kept)
    }

    fn sync(&self, handle: &CrashHandle) -> Result<()> {
        self.base.sync(&handle.inner)?;
        if let Some(file) = handle.file {
            self.track(Tracked::Sync(file));
        }
        Ok(())
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.base.rename(from, to)?;
        self.track(Tracked::Rename(from, to));
        Ok(())
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.base.remove(file)?;
        self.track(Tracked::Remove(file));
        Ok(())
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.base.archive(file)
    }
}

#[derive(Clone, Copy)]
enum Tracked {
    Create(FileId),
    Append(FileId, usize),
    Sync(FileId),
    Rename(FileId, FileId),
    Remove(FileId),
}

impl CrashState {
    fn apply(&mut self, tracked: Tracked) {
        match tracked {
            Tracked::Create(file) => {
                self.files.insert(file, FileState::default());
                self.new_since_sync.insert(file);
            }
            Tracked::Append(file, len) => {
                if let Some(f) = self.files.get_mut(&file) {
                    f.pos += len;
                }
            }
            Tracked::Sync(file) => {
                if let Some(f) = self.files.get_mut(&file) {
                    f.synced = f.pos;
                }
                self.new_since_sync.clear();
                if matches!(file, FileId::Descriptor(_)) {
                    let unsynced: Vec<FileId> = self
                        .files
                        .iter()
                        .filter(|(id, f)| matches!(id, FileId::Table(_)) && f.pos != f.synced)
                        .map(|(id, _)| *id)
                        .collect();
                    self.tables_unsynced_at_manifest_sync.extend(unsynced);
                }
            }
            Tracked::Rename(from, to) => {
                if let Some(f) = self.files.remove(&from) {
                    self.files.insert(to, f);
                }
                if self.new_since_sync.remove(&from) {
                    self.new_since_sync.insert(to);
                }
            }
            Tracked::Remove(file) => {
                self.files.remove(&file);
                self.new_since_sync.remove(&file);
            }
        }
    }
}

struct Harness {
    mem: MemFiles,
    state: Arc<Mutex<CrashState>>,
}

impl Harness {
    fn new() -> Harness {
        Harness {
            mem: MemFiles::new(),
            state: Arc::new(Mutex::new(CrashState {
                active: true,
                ..CrashState::default()
            })),
        }
    }

    fn io(&self) -> CrashIo {
        CrashIo {
            base: self.mem.clone(),
            state: self.state.clone(),
        }
    }

    fn set_active(&self, active: bool) {
        self.state.lock().unwrap().active = active;
    }

    async fn wait_until_released(&self) {
        while self.mem.lock().is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn drop_unsynced_data(&self) {
        let st = self.state.lock().unwrap();
        for (file, f) in &st.files {
            if let Some(mut contents) = self.mem.read_file(*file)
                && contents.len() > f.synced
            {
                contents.truncate(f.synced);
                self.mem.write_file(*file, contents);
            }
        }
    }

    fn remove_files_created_after_last_sync(&self) {
        let st = self.state.lock().unwrap();
        for file in &st.new_since_sync {
            let _ = self.mem.remove_file(*file);
        }
    }

    async fn open(&self, opts: &Options) -> Db {
        self.set_active(true);
        loop {
            match Db::open_with(self.io(), opts.clone()).await {
                Err(e) if e.kind() == ErrorKind::Locked => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                other => return other.unwrap(),
            }
        }
    }

    async fn crash(&self, store: Db, drop_unsynced: bool) {
        self.set_active(false);
        drop(store);
        self.wait_until_released().await;
        if drop_unsynced {
            self.drop_unsynced_data();
        } else {
            self.remove_files_created_after_last_sync();
        }
    }
}

fn options() -> Options {
    Options::default().create_if_missing(true)
}

fn key(i: usize) -> Vec<u8> {
    format!("{i:016}").into_bytes()
}

fn value(k: usize) -> Vec<u8> {
    let mut x = (k as u64)
        .wrapping_mul(2_862_933_555_777_941_757)
        .wrapping_add(3_037_000_493);
    (0..1000)
        .map(|_| {
            x = x
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            b' ' + ((x >> 33) % 95) as u8
        })
        .collect()
}

#[tokio::test]
async fn test_table_files_synced_before_manifest_commit() {
    let h = Harness::new();
    let store = Db::open_with(h.io(), options()).await.unwrap();
    for i in 0..100 {
        store.put(key(i), value(i)).await.unwrap();
    }
    store.flush().await.unwrap();
    for i in 0..100 {
        store.put(key(i), value(i + 1)).await.unwrap();
    }
    store.flush().await.unwrap();
    store.compact_range(None, None).await.unwrap();
    store.wait_idle().await.unwrap();

    let tables: Vec<FileId> = h
        .mem
        .files()
        .into_keys()
        .filter(|id| matches!(id, FileId::Table(_)))
        .collect();
    assert_ne!(tables.len(), 0);
    let st = h.state.lock().unwrap();
    for table in tables {
        assert!(
            !st.tables_unsynced_at_manifest_sync.contains(&table),
            "{table:?} was committed to the MANIFEST before being synced"
        );
    }
}

#[tokio::test]
async fn test_fault_injection_survives_crashes() {
    const NUM_ITERATIONS: usize = 3;
    const MAX_NUM_VALUES: u64 = 2000;

    let h = Harness::new();
    let opt = options().paranoid_checks(true).block_cache_capacity(100);

    let mut rng: u64 = 0;
    let mut uniform = |m: u64| {
        rng = rng
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((rng >> 33) % m) as usize
    };

    let mut store = h.open(&opt).await;
    for _ in 0..NUM_ITERATIONS {
        let num_pre_sync = uniform(MAX_NUM_VALUES);
        let num_post_sync = uniform(MAX_NUM_VALUES);
        for drop_unsynced in [true, false] {
            let mut keys = vec![];
            let iter = store.cursor().await.unwrap();
            let mut entry = iter.seek_to_first().await.unwrap();
            while let Some((k, _)) = entry {
                keys.push(k);
                entry = iter.advance().await.unwrap();
            }
            drop(iter);
            for k in keys {
                store.delete(&k).await.unwrap();
            }
            for i in 0..num_pre_sync {
                store.put(key(i), value(i)).await.unwrap();
            }
            store.compact_range(None, None).await.unwrap();
            store.wait_idle().await.unwrap();
            for i in num_pre_sync..num_pre_sync + num_post_sync {
                store.put(key(i), value(i)).await.unwrap();
            }

            h.crash(store, drop_unsynced).await;
            store = h.open(&opt).await;
            let num_survivors = if drop_unsynced {
                num_pre_sync
            } else {
                num_pre_sync + num_post_sync
            };
            for i in 0..num_survivors {
                assert!(
                    store.get(key(i)).await.unwrap() == Some(value(i)),
                    "lost synced key {i}"
                );
            }
            for i in num_survivors..num_pre_sync + num_post_sync {
                assert!(
                    store.get(key(i)).await.unwrap().is_none(),
                    "unsynced key {i} survived"
                );
            }

            h.crash(store, drop_unsynced).await;
            store = h.open(&opt).await;
        }
    }
}
