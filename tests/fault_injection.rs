//! Crash-durability tests ported from LevelDB's `fault_injection_test.cc`.
//!
//! `FaultEnv` tracks, per writable file, how many bytes were written and how many of those were
//! made durable by `sync()`. Simulating a crash drops everything past the last sync (or removes
//! files created since the last directory sync), and the DB must then recover every write it
//! acknowledged as durable.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rusty_leveldb::env::{Env, FileLock, RandomAccess, WritableFile};
use rusty_leveldb::Logger;
use rusty_leveldb::{CompactionMode, MemEnv, Options, Result, DB};

#[derive(Default)]
struct FileState {
    pos: usize,
    synced: usize,
}

#[derive(Default)]
struct FaultState {
    /// While false, writes and syncs are not tracked (the "filesystem" is down).
    active: bool,
    files: BTreeMap<String, FileState>,
    new_since_dir_sync: BTreeSet<String>,
    /// Table files that held unsynced bytes at the moment a MANIFEST was synced. A compaction
    /// output still being written while a mid-compaction memtable flush commits would land here
    /// too; the tests below never trigger that.
    tables_unsynced_at_manifest_sync: BTreeSet<String>,
}

struct FaultFile {
    inner: Box<dyn WritableFile + Send + Sync>,
    name: String,
    state: Arc<Mutex<FaultState>>,
}

impl Write for FaultFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        let mut st = self.state.lock().unwrap();
        if st.active {
            if let Some(f) = st.files.get_mut(&self.name) {
                f.pos += n;
            }
        }
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl WritableFile for FaultFile {
    fn sync(&mut self) -> Result<()> {
        let mut st = self.state.lock().unwrap();
        if !st.active {
            return Ok(());
        }
        self.inner.sync()?;
        if let Some(f) = st.files.get_mut(&self.name) {
            f.synced = f.pos;
        }
        // Syncing a newly created file also syncs its directory entry (C++ SyncParent).
        if st.new_since_dir_sync.contains(&self.name) {
            st.new_since_dir_sync.clear();
        }
        if self.name.contains("MANIFEST") {
            let unsynced: Vec<String> = st
                .files
                .iter()
                .filter(|(name, f)| {
                    Path::new(name).extension().is_some_and(|ext| ext == "ldb") && f.pos != f.synced
                })
                .map(|(name, _)| name.clone())
                .collect();
            st.tables_unsynced_at_manifest_sync.extend(unsynced);
        }
        Ok(())
    }
}

struct FaultEnv {
    base: MemEnv,
    state: Arc<Mutex<FaultState>>,
}

impl FaultEnv {
    fn new() -> FaultEnv {
        FaultEnv {
            base: MemEnv::new(),
            state: Arc::new(Mutex::new(FaultState {
                active: true,
                ..Default::default()
            })),
        }
    }

    fn set_active(&self, active: bool) {
        self.state.lock().unwrap().active = active;
    }

    fn track(
        &self,
        p: &Path,
        w: Box<dyn WritableFile + Send + Sync>,
        truncate: bool,
    ) -> Box<dyn WritableFile + Send + Sync> {
        let name = p.to_string_lossy().into_owned();
        let mut st = self.state.lock().unwrap();
        if truncate || !st.files.contains_key(&name) {
            st.files.insert(name.clone(), FileState::default());
            st.new_since_dir_sync.insert(name.clone());
        }
        Box::new(FaultFile {
            inner: w,
            name,
            state: self.state.clone(),
        })
    }

    /// Crash: truncate every file to its last synced length.
    fn drop_unsynced_data(&self) {
        let st = self.state.lock().unwrap();
        for (name, f) in &st.files {
            let mut contents = vec![];
            self.base
                .open_sequential_file(Path::new(name))
                .unwrap()
                .read_to_end(&mut contents)
                .unwrap();
            if contents.len() <= f.synced {
                continue;
            }
            contents.truncate(f.synced);
            let mut w = self.base.open_writable_file(Path::new(name)).unwrap();
            w.write_all(&contents).unwrap();
        }
    }

    /// Crash: forget every file whose directory entry was never synced.
    fn remove_files_created_after_last_dir_sync(&self) {
        let names: Vec<String> = self
            .state
            .lock()
            .unwrap()
            .new_since_dir_sync
            .iter()
            .cloned()
            .collect();
        for name in names {
            self.delete(Path::new(&name)).unwrap();
        }
    }
}

impl Env for FaultEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        self.base.open_sequential_file(p)
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        self.base.open_random_access_file(p)
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        let w = self.base.open_writable_file(p)?;
        Ok(self.track(p, w, true))
    }
    fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        let w = self.base.open_appendable_file(p)?;
        Ok(self.track(p, w, false))
    }
    fn exists(&self, p: &Path) -> Result<bool> {
        self.base.exists(p)
    }
    fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
        self.base.children(p)
    }
    fn size_of(&self, p: &Path) -> Result<usize> {
        self.base.size_of(p)
    }
    fn delete(&self, p: &Path) -> Result<()> {
        self.base.delete(p)?;
        let name = p.to_string_lossy().into_owned();
        let mut st = self.state.lock().unwrap();
        st.files.remove(&name);
        st.new_since_dir_sync.remove(&name);
        Ok(())
    }
    fn mkdir(&self, p: &Path) -> Result<()> {
        self.base.mkdir(p)
    }
    fn rmdir(&self, p: &Path) -> Result<()> {
        self.base.rmdir(p)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        self.base.rename(from, to)?;
        let (from, to) = (
            from.to_string_lossy().into_owned(),
            to.to_string_lossy().into_owned(),
        );
        let mut st = self.state.lock().unwrap();
        if let Some(f) = st.files.remove(&from) {
            st.files.insert(to.clone(), f);
        }
        if st.new_since_dir_sync.remove(&from) {
            st.new_since_dir_sync.insert(to);
        }
        Ok(())
    }
    fn sync_directory(&self, _: &Path) -> Result<()> {
        self.state.lock().unwrap().new_since_dir_sync.clear();
        Ok(())
    }
    fn lock(&self, p: &Path) -> Result<FileLock> {
        self.base.lock(p)
    }
    fn unlock(&self, l: FileLock) -> Result<()> {
        self.base.unlock(l)
    }
    fn new_logger(&self, p: &Path) -> Result<Logger> {
        self.base.new_logger(p)
    }
    fn micros(&self) -> u64 {
        self.base.micros()
    }
    fn sleep_for(&self, d: std::time::Duration) {
        self.base.sleep_for(d);
    }
}

fn options(env: Arc<FaultEnv>, mode: CompactionMode) -> Options {
    Options {
        env,
        create_if_missing: true,
        compaction_mode: mode,
        ..Options::default()
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("{i:016}").into_bytes()
}

/// A deterministic, incompressible 1000-byte printable value.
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

/// C++ `BuildTable` and `FinishCompactionOutputFile` sync a table before the version edit that
/// references it is committed; otherwise a crash can leave the MANIFEST pointing at lost bytes.
#[test]
fn test_table_files_synced_before_manifest_commit() {
    for mode in [CompactionMode::Inline, CompactionMode::Background] {
        let env = Arc::new(FaultEnv::new());
        let db = DB::open("syncprobe", options(env.clone(), mode)).unwrap();
        for i in 0..100 {
            db.put(&key(i), &value(i)).unwrap();
        }
        db.flush().unwrap();
        for i in 0..100 {
            db.put(&key(i), &value(i + 1)).unwrap();
        }
        db.flush().unwrap();
        db.compact_range(None, None).unwrap();

        let tables: Vec<PathBuf> = env
            .children(Path::new("syncprobe"))
            .unwrap()
            .into_iter()
            .filter(|p| p.extension().is_some_and(|e| e == "ldb"))
            .collect();
        assert!(!tables.is_empty());
        let st = env.state.lock().unwrap();
        for table in tables {
            let name = Path::new("syncprobe")
                .join(table)
                .to_string_lossy()
                .into_owned();
            assert!(
                !st.tables_unsynced_at_manifest_sync.contains(&name),
                "{mode:?}: {name} was committed to the MANIFEST before being synced"
            );
        }
    }
}

/// Port of `FaultInjectionTest`: build data, compact it, write more, then crash either by losing
/// unsynced bytes or by losing files whose directory entry was never synced.
fn fault_injection_test(reuse: bool) {
    const NUM_ITERATIONS: usize = 3;
    const MAX_NUM_VALUES: u64 = 2000;

    let env = Arc::new(FaultEnv::new());
    let mut opt = options(env.clone(), CompactionMode::Background);
    opt.reuse_logs = reuse;
    opt.reuse_manifest = reuse;
    opt.paranoid_checks = true;
    opt.block_cache_capacity_bytes = 100;
    let open = || {
        env.set_active(true);
        DB::open("fault", opt.clone()).unwrap()
    };
    let crash = |db: DB, drop_unsynced: bool| {
        env.set_active(false);
        drop(db);
        if drop_unsynced {
            env.drop_unsynced_data();
        } else {
            env.remove_files_created_after_last_dir_sync();
        }
    };

    let mut rng: u64 = 0;
    let mut uniform = |m: u64| {
        rng = rng
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((rng >> 33) % m) as usize
    };

    let mut db = open();
    for _ in 0..NUM_ITERATIONS {
        let num_pre_sync = uniform(MAX_NUM_VALUES);
        let num_post_sync = uniform(MAX_NUM_VALUES);
        for drop_unsynced in [true, false] {
            let mut keys = vec![];
            let mut it = db.new_iter().unwrap();
            while it.next() {
                let (k, _) = it.current().unwrap();
                keys.push(k);
            }
            drop(it);
            for k in keys {
                db.delete(&k).unwrap();
            }
            for i in 0..num_pre_sync {
                db.put(&key(i), &value(i)).unwrap();
            }
            db.compact_range(None, None).unwrap();
            for i in num_pre_sync..num_pre_sync + num_post_sync {
                db.put(&key(i), &value(i)).unwrap();
            }

            crash(db, drop_unsynced);
            db = open();
            // Deleting unsynced files loses nothing: syncing the new L0 table also synced the
            // directory, which made the WAL holding the post-compaction writes durable.
            let num_survivors = if drop_unsynced {
                num_pre_sync
            } else {
                num_pre_sync + num_post_sync
            };
            for i in 0..num_survivors {
                assert!(db.get(&key(i)) == Some(value(i)), "lost synced key {i}");
            }
            for i in num_survivors..num_pre_sync + num_post_sync {
                assert!(db.get(&key(i)).is_none(), "unsynced key {i} survived");
            }

            // A second crash without new writes must not lose anything either.
            crash(db, drop_unsynced);
            db = open();
        }
    }
}

#[test]
fn test_fault_injection_no_log_reuse() {
    fault_injection_test(false);
}

#[test]
fn test_fault_injection_with_log_reuse() {
    fault_injection_test(true);
}
