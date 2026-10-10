use crate::env::env_common::{micros, sleep_for};
use crate::env::{path_to_string, Env, FileLock, Logger, RandomAccess, WritableFile};
use crate::util::error::{err, Result, Status, StatusCode};
use crate::util::types::{share, Shared};
use fs2::FileExt;

use std::collections::HashMap;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Write};
use std::iter::FromIterator;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use parking_lot::Mutex;

/// Process-wide table of currently-locked file paths.
///
/// POSIX advisory locks (`fcntl`/`flock`, used here via `fs2`) are *per
/// process*: a second lock attempt on the same file from the SAME process
/// succeeds even though the file is already locked. That would let one process
/// open the same database twice and corrupt it. A process-wide lock table,
/// consulted before taking the OS lock, guards against this. The per-instance
/// map below is not sufficient because `Options::default()` builds a fresh
/// `PosixDiskEnv` (with an empty map) on every open.
static LOCKED_FILES: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// Resolve a lock path to a stable key for the process-wide lock table.
///
/// Canonicalizing catches the same database referenced via different path
/// strings (e.g. `./db/LOCK` vs `db/LOCK`). The lock file is created before
/// this runs, so canonicalization normally succeeds; if it fails for any
/// reason, this falls back to the path as given. The same function is used on
/// both lock and unlock so the keys always match.
fn lock_key(p: &Path) -> PathBuf {
    fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

fn held_by_this_process() -> Status {
    Status::new(
        StatusCode::LockError,
        "lock on database is already held by this process",
    )
}

/// DiskWritableFile wraps a std::fs::File so that `sync()` can issue a real
/// `fsync` (via `File::sync_all`) on the underlying handle. `sync_all` syncs
/// both data and metadata.
struct DiskWritableFile {
    f: File,
    path: PathBuf,
}

impl Write for DiskWritableFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.f.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.f.flush()
    }
}

impl WritableFile for DiskWritableFile {
    fn sync(&mut self) -> Result<()> {
        // Push any buffered bytes to the kernel, then fsync to durable media.
        self.f
            .flush()
            .map_err(|e| map_err_with_name("sync (flush)", &self.path, e))?;
        self.f
            .sync_all()
            .map_err(|e| map_err_with_name("sync", &self.path, e))
    }
}

/// Maps the raw lock path (as used for `FileLock::id`) to the held OS file
/// handle plus the EXACT key that was inserted into the process-wide
/// `LOCKED_FILES` table at lock time. Storing the key (rather than
/// re-deriving it with `lock_key` at unlock) guarantees the global entry is
/// always removed, even if the lock file no longer exists or the process cwd
/// changed since locking, either of which would make `lock_key` fall back to
/// a different (mismatching) path and leak the reservation forever.
struct HeldLocks(HashMap<String, (File, PathBuf)>);

impl Deref for HeldLocks {
    type Target = HashMap<String, (File, PathBuf)>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for HeldLocks {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

// Dropping the file handles releases the OS locks, so the process-wide
// reservations must go too. This lives on the map shared by all clones of a
// `PosixDiskEnv` rather than on the env itself, so it runs exactly when the
// handles close and not while a clone still holds them.
impl Drop for HeldLocks {
    fn drop(&mut self) {
        let mut globally_locked = LOCKED_FILES.lock();
        for (_, (f, key)) in self.drain() {
            release(f, &key, &mut globally_locked);
        }
    }
}

/// Closes a held lock file, releasing its OS lock, and then frees its
/// process-wide reservation. Freeing the reservation first would let another
/// thread reserve the path and then fail to take the still-held OS lock.
fn release(f: File, key: &Path, globally_locked: &mut HashSet<PathBuf>) {
    drop(f);
    globally_locked.remove(key);
}

#[derive(Clone)]
pub struct PosixDiskEnv {
    locks: Shared<HeldLocks>,
}

impl Default for PosixDiskEnv {
    fn default() -> Self {
        Self::new()
    }
}

impl PosixDiskEnv {
    pub fn new() -> PosixDiskEnv {
        PosixDiskEnv {
            locks: share(HeldLocks(HashMap::new())),
        }
    }
}

/// map_err_with_name annotates an io::Error with information about the operation and the file.
fn map_err_with_name(method: &'static str, f: &Path, e: io::Error) -> Status {
    let mut s = Status::from(e);
    s.err = format!("{}: {}: {}", method, s.err, f.display());
    s
}

// Note: Ok(f()?) is used in several locations below to benefit from the automatic
// error conversion using std::convert::From.
impl Env for PosixDiskEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        Ok(Box::new(
            fs::OpenOptions::new()
                .read(true)
                .open(p)
                .map_err(|e| map_err_with_name("open (seq)", p, e))?,
        ))
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        fs::OpenOptions::new()
            .read(true)
            .open(p)
            .map(|f| {
                let b: Box<dyn RandomAccess + Send + Sync> = Box::new(f);
                b
            })
            .map_err(|e| map_err_with_name("open (randomaccess)", p, e))
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        let f = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .append(false)
            .open(p)
            .map_err(|e| map_err_with_name("open (write)", p, e))?;
        Ok(Box::new(DiskWritableFile {
            f,
            path: p.to_owned(),
        }))
    }
    fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        let f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .map_err(|e| map_err_with_name("open (append)", p, e))?;
        Ok(Box::new(DiskWritableFile {
            f,
            path: p.to_owned(),
        }))
    }

    fn exists(&self, p: &Path) -> Result<bool> {
        Ok(p.exists())
    }
    fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
        let dir_reader = fs::read_dir(p).map_err(|e| map_err_with_name("children", p, e))?;
        let filenames = dir_reader
            .map(|r| match r {
                Ok(_) => {
                    let direntry = r.unwrap();
                    Path::new(&direntry.file_name()).to_owned()
                }
                Err(_) => Path::new("").to_owned(),
            })
            .filter(|s| !s.as_os_str().is_empty());
        Ok(Vec::from_iter(filenames))
    }
    fn size_of(&self, p: &Path) -> Result<usize> {
        let meta = fs::metadata(p).map_err(|e| map_err_with_name("size_of", p, e))?;
        Ok(meta.len() as usize)
    }

    fn delete(&self, p: &Path) -> Result<()> {
        fs::remove_file(p).map_err(|e| map_err_with_name("delete", p, e))
    }
    fn mkdir(&self, p: &Path) -> Result<()> {
        fs::create_dir_all(p).map_err(|e| map_err_with_name("mkdir", p, e))
    }
    fn rmdir(&self, p: &Path) -> Result<()> {
        fs::remove_dir(p).map_err(|e| map_err_with_name("rmdir", p, e))
    }
    fn rename(&self, old: &Path, new: &Path) -> Result<()> {
        fs::rename(old, new).map_err(|e| map_err_with_name("rename", old, e))
    }

    /// fsync the directory so that a prior create/rename within it is durable.
    /// On unix this opens the directory read-only and fsyncs the fd. On
    /// non-unix platforms a directory cannot be fsynced portably, so this
    /// degrades to a no-op.
    #[cfg(unix)]
    fn sync_directory(&self, p: &Path) -> Result<()> {
        let dir =
            fs::File::open(p).map_err(|e| map_err_with_name("sync_directory (open)", p, e))?;
        dir.sync_all()
            .map_err(|e| map_err_with_name("sync_directory", p, e))
    }
    #[cfg(not(unix))]
    fn sync_directory(&self, _p: &Path) -> Result<()> {
        // Directory fsync is not portable outside unix; degrade gracefully.
        Ok(())
    }

    fn lock(&self, p: &Path) -> Result<FileLock> {
        let id = path_to_string(p)?;
        let mut locks = self.locks.write();

        if let std::collections::hash_map::Entry::Vacant(e) = locks.entry(id.clone()) {
            // Open (and create) the lock file before reserving it in the
            // process-wide table.
            let f = fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(p)
                .map_err(|e| map_err_with_name("lock", p, e))?;

            // Reserve the path in the process-wide lock table BEFORE taking the
            // OS lock. The OS lock alone cannot detect a second lock attempt
            // from the same process, so this in-process check must come first.
            let key = lock_key(p);
            {
                let mut globally_locked = LOCKED_FILES.lock();
                if !globally_locked.insert(key.clone()) {
                    return Err(held_by_this_process());
                }
            }

            // Take the OS-level (cross-process) lock. On any failure we must
            // undo the reservation above so the path isn't left stuck.
            match f.try_lock_exclusive() {
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    LOCKED_FILES.lock().remove(&key);
                    return Err(Status::new(
                        StatusCode::LockError,
                        "lock on database is already held by different process",
                    ));
                }
                Err(_) => {
                    LOCKED_FILES.lock().remove(&key);
                    return Err(Status::new(
                        StatusCode::Errno(errno::errno()),
                        &format!("unknown lock error on file {:?} (file {})", f, p.display()),
                    ));
                }
                _ => (),
            };

            // Remember the exact global key so unlock() removes precisely what
            // was inserted, without re-deriving it via canonicalize().
            e.insert((f, key));
            Ok(FileLock { id })
        } else {
            Err(held_by_this_process())
        }
    }
    fn unlock(&self, l: FileLock) -> Result<()> {
        let mut locks = self.locks.write();
        if !locks.contains_key(&l.id) {
            err(
                StatusCode::LockError,
                &format!("unlocking a file that is not locked: {}", l.id),
            )
        } else {
            let (f, key) = locks.remove(&l.id).unwrap();
            let unlocked = f.unlock();
            // We remove the EXACT key stored at lock time rather than
            // re-deriving it, so the entry is always found even if the lock
            // file was removed or the cwd changed in the meantime.
            release(f, &key, &mut LOCKED_FILES.lock());
            if unlocked.is_err() {
                return err(StatusCode::LockError, &format!("unlock failed: {}", l.id));
            }
            Ok(())
        }
    }

    fn new_logger(&self, p: &Path) -> Result<Logger> {
        self.open_appendable_file(p)
            .map(|dst| Logger::new(Box::new(dst)))
    }

    fn micros(&self) -> u64 {
        micros()
    }

    fn sleep_for(&self, micros: u32) {
        sleep_for(micros);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::convert::AsRef;
    use std::io::{Read, Write};
    use std::iter::FromIterator;

    fn unique_temp_dir(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "rusty-leveldb-{}-{}-{}",
            name,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn test_files() {
        let n = "testfile.xyz".to_string();
        let name = n.as_ref();
        let env = PosixDiskEnv::new();

        // exists, size_of, delete
        assert!(env.open_appendable_file(name).is_ok());
        assert!(env.exists(name).unwrap_or(false));
        assert_eq!(env.size_of(name).unwrap_or(1), 0);
        assert!(env.delete(name).is_ok());

        assert!(env.open_writable_file(name).is_ok());
        assert!(env.exists(name).unwrap_or(false));
        assert_eq!(env.size_of(name).unwrap_or(1), 0);
        assert!(env.delete(name).is_ok());

        {
            // write
            let mut f = env.open_writable_file(name).unwrap();
            let _ = f.write("123xyz".as_bytes());
            assert_eq!(6, env.size_of(name).unwrap_or(0));

            // rename
            let newname = Path::new("testfile2.xyz");
            assert!(env.rename(name, newname).is_ok());
            assert_eq!(6, env.size_of(newname).unwrap());
            assert!(!env.exists(name).unwrap());
            // rename back so that the remaining tests can use the file.
            assert!(env.rename(newname, name).is_ok());
        }

        assert!(env.open_sequential_file(name).is_ok());
        assert!(env.open_random_access_file(name).is_ok());

        assert!(env.delete(name).is_ok());
    }

    #[test]
    fn test_writable_file_sync() {
        // sync() on a disk writable file must issue an fsync and succeed.
        let env = PosixDiskEnv::new();
        let dir = std::env::temp_dir().join("rusty_leveldb_sync_test");
        let _ = env.mkdir(&dir);
        let path = dir.join("synced.txt");

        {
            let mut f = env.open_writable_file(&path).unwrap();
            f.write_all(b"durable data").unwrap();
            // The real fsync path: must not error on a normal regular file.
            assert!(f.sync().is_ok());
        }
        assert_eq!(env.size_of(&path).unwrap(), 12);

        // Directory fsync (best-effort) must also succeed on unix.
        #[cfg(unix)]
        assert!(env.sync_directory(&dir).is_ok());

        let _ = env.delete(&path);
        let _ = env.rmdir(&dir);
    }

    #[test]
    fn test_locking() {
        let env = PosixDiskEnv::new();
        let n = "testfile.123".to_string();
        let name = n.as_ref();

        {
            let mut f = env.open_writable_file(name).unwrap();
            let _ = f.write("123xyz".as_bytes());
            assert_eq!(env.size_of(name).unwrap_or(0), 6);
        }

        {
            let r = env.lock(name);
            assert!(r.is_ok());
            env.unlock(r.unwrap()).unwrap();
        }

        {
            let r = env.lock(name);
            assert!(r.is_ok());
            let s = env.lock(name);
            assert!(s.is_err());
            env.unlock(r.unwrap()).unwrap();
        }

        assert!(env.delete(name).is_ok());
    }

    #[test]
    fn test_relocking_on_same_env_is_lock_error() {
        let env = PosixDiskEnv::new();
        let dir = unique_temp_dir("relock-same-env");
        env.mkdir(&dir).unwrap();
        let path = dir.join("LOCK");

        let lock = env.lock(&path).unwrap();
        assert_eq!(env.lock(&path).err().unwrap().code, StatusCode::LockError);

        env.unlock(lock).unwrap();
        env.delete(&path).unwrap();
        env.rmdir(&dir).unwrap();
    }

    #[test]
    fn test_dropping_env_releases_its_locks() {
        let dir = unique_temp_dir("drop-releases-locks");
        let env = PosixDiskEnv::new();
        env.mkdir(&dir).unwrap();
        let path = dir.join("LOCK");

        let _lock = env.lock(&path).unwrap();
        let clone = env.clone();
        drop(env);
        assert!(
            PosixDiskEnv::new().lock(&path).is_err(),
            "a live clone still holds the lock"
        );
        drop(clone);

        let other = PosixDiskEnv::new();
        let lock = other.lock(&path).unwrap();
        other.unlock(lock).unwrap();
        other.delete(&path).unwrap();
        other.rmdir(&dir).unwrap();
    }

    #[test]
    fn test_locking_same_process_two_envs() {
        // Two fresh PosixDiskEnv instances (as Options::default() would build)
        // must NOT both be able to lock the same path from the same process.
        // The OS lock alone allows this; the process-wide table must reject it.
        let dir = std::env::temp_dir().join("rusty_leveldb_lock_twoenvs");
        let env1 = PosixDiskEnv::new();
        let _ = env1.mkdir(&dir);
        let path = dir.join("LOCK");

        let env2 = PosixDiskEnv::new();

        // First env acquires the lock.
        let l1 = env1.lock(&path).expect("first lock should succeed");

        // A second, independent env in the SAME process must fail to lock the
        // same path.
        assert!(
            env2.lock(&path).is_err(),
            "second env locked an already-locked path in the same process"
        );

        // After the first env releases, the second env can acquire it.
        env1.unlock(l1).expect("unlock should succeed");
        let l2 = env2
            .lock(&path)
            .expect("re-lock after unlock should succeed");
        env2.unlock(l2).expect("unlock should succeed");

        // Normal lock/unlock/relock on a single env still works.
        let l3 = env1.lock(&path).unwrap();
        env1.unlock(l3).unwrap();
        let l4 = env1.lock(&path).unwrap();
        env1.unlock(l4).unwrap();

        let _ = env1.delete(&path);
        let _ = env1.rmdir(&dir);
    }

    #[test]
    fn test_dirs() {
        let d = "subdir/";
        let dirname = d.as_ref();
        let env = PosixDiskEnv::new();

        assert!(env.mkdir(dirname).is_ok());
        assert!(env
            .open_writable_file(
                String::from_iter(vec![d.to_string(), "f1.txt".to_string()].into_iter()).as_ref()
            )
            .is_ok());
        assert_eq!(env.children(dirname).unwrap().len(), 1);
        assert!(env.delete(&Path::new(d).join("f1.txt")).is_ok());
        assert!(env.rmdir(dirname).is_ok());
    }

    #[test]
    fn test_rmdir_refuses_non_empty_dir() {
        let env = PosixDiskEnv::new();
        let dir = unique_temp_dir("rmdir-non-empty");
        env.mkdir(&dir).unwrap();
        let file = dir.join("f");
        env.open_writable_file(&file).unwrap();

        assert!(env.rmdir(&dir).is_err());
        assert!(env.exists(&file).unwrap());

        env.delete(&file).unwrap();
        env.rmdir(&dir).unwrap();
        assert!(!env.exists(&dir).unwrap());
    }

    // Ports of the reference Env test suite below.
    //
    // Tests covering background thread-pool scheduling are skipped: this
    // `Env` trait doesn't expose that API. A large randomized read/write
    // round-trip test is also skipped, since it overlaps the round-tripping
    // already exercised by test_files/test_writable_file_sync above and
    // log.rs's proptests, without needing a slow (~10 MiB) randomized case.

    #[test]
    fn test_cpp_port_env_open_non_existent_file() {
        let env = PosixDiskEnv::new();
        let name = Path::new("nonexistent-file-for-env-test.xyz");
        assert!(!env.exists(name).unwrap());

        match env.open_random_access_file(name) {
            Err(e) => assert_eq!(e.code, crate::util::error::StatusCode::NotFound),
            Ok(_) => panic!("expected NotFound error"),
        }

        match env.open_sequential_file(name) {
            Err(e) => assert_eq!(e.code, crate::util::error::StatusCode::NotFound),
            Ok(_) => panic!("expected NotFound error"),
        }
    }

    #[test]
    fn test_cpp_port_env_reopen_writable_file() {
        let env = PosixDiskEnv::new();
        let name = Path::new("reopen_writable_file_test.txt");
        let _ = env.delete(name);

        {
            let mut f = env.open_writable_file(name).unwrap();
            f.write_all(b"hello world!").unwrap();
        }
        {
            // Reopening via open_writable_file must truncate, not append.
            let mut f = env.open_writable_file(name).unwrap();
            f.write_all(b"42").unwrap();
        }

        let mut got = String::new();
        env.open_sequential_file(name)
            .unwrap()
            .read_to_string(&mut got)
            .unwrap();
        assert_eq!(got, "42");
        let _ = env.delete(name);
    }

    #[test]
    fn test_cpp_port_env_reopen_appendable_file() {
        let env = PosixDiskEnv::new();
        let name = Path::new("reopen_appendable_file_test.txt");
        let _ = env.delete(name);

        {
            let mut f = env.open_appendable_file(name).unwrap();
            f.write_all(b"hello world!").unwrap();
        }
        {
            // Reopening via open_appendable_file must append, not truncate.
            let mut f = env.open_appendable_file(name).unwrap();
            f.write_all(b"42").unwrap();
        }

        let mut got = String::new();
        env.open_sequential_file(name)
            .unwrap()
            .read_to_string(&mut got)
            .unwrap();
        assert_eq!(got, "hello world!42");
        let _ = env.delete(name);
    }

    #[cfg(unix)]
    #[test]
    fn test_disk_env_non_utf8_paths() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let env = PosixDiskEnv::new();
        let p = Path::new("non_utf8_paths_test").join(OsStr::from_bytes(b"caf\xe9"));

        // Error messages fall back to a lossy rendering of the path.
        let e = env.open_sequential_file(&p).err().unwrap();
        assert_eq!(StatusCode::NotFound, e.code);
        assert!(
            e.err.contains("non_utf8_paths_test/caf\u{fffd}"),
            "{}",
            e.err
        );

        // A lock is identified by its path as a String, so the path must be UTF-8.
        let e = env.lock(&p).err().unwrap();
        assert_eq!(StatusCode::InvalidArgument, e.code);
        assert!(!env.exists(&p).unwrap());
    }
}
