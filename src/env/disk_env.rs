use crate::env::{Env, FileLock, RandomAccess, WritableFile};
use crate::infolog::Logger;
use crate::util::error::{Result, Status, StatusCode, err};
use crate::util::types::{Shared, share};

use std::collections::HashMap;
use std::collections::HashSet;
use std::fs::{self, File, TryLockError};
use std::io::{self, Read, Write};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use parking_lot::Mutex;

/// Process-wide table of currently-locked file paths.
///
/// On unix, `File::try_lock` locks with `flock(2)`, whose locks belong to the
/// open file description, so two opens of the lock file in one process already
/// conflict; `LockFileEx` on Windows behaves the same. The table is defence in
/// depth for where that does not hold: Linux emulates `flock` with `fcntl(2)`
/// locks on NFS, and `fcntl` locks are per process, so a second lock from the
/// same process would succeed and let it open the same database twice. The
/// table also reports a second lock from this process as such, rather than as
/// another process's.
/// The per-instance map below is not sufficient because `Options::default()`
/// builds a fresh `PosixDiskEnv` (with an empty map) on every open.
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

/// `DiskWritableFile` wraps a `std::fs::File` so that `sync()` can issue a real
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

/// A lock held by a `PosixDiskEnv`: the open lock file, the EXACT key that was
/// inserted into the process-wide `LOCKED_FILES` table at lock time, and the
/// token of the `FileLock` handed out for it. Storing the key (rather than
/// re-deriving it with `lock_key` at unlock) guarantees the global entry is
/// always removed, even if the lock file no longer exists or the process cwd
/// changed since locking, either of which would make `lock_key` fall back to
/// a different (mismatching) path and leak the reservation forever.
struct HeldLock {
    file: File,
    key: PathBuf,
    token: u64,
}

/// The locks held by a `PosixDiskEnv`, by the path passed to `lock`.
struct HeldLocks(HashMap<PathBuf, HeldLock>);

impl Deref for HeldLocks {
    type Target = HashMap<PathBuf, HeldLock>;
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
        for (_, held) in self.drain() {
            release(held.file, &held.key, &mut globally_locked);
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
    /// Creates an Env on the local file system, holding no locks.
    #[must_use]
    pub fn new() -> PosixDiskEnv {
        PosixDiskEnv {
            locks: share(HeldLocks(HashMap::new())),
        }
    }
}

/// `map_err_with_name` annotates an `io::Error` with information about the operation and the file.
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
        p.try_exists()
            .map_err(|e| map_err_with_name("exists", p, e))
    }
    fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
        let map_err = |e| map_err_with_name("children", p, e);
        fs::read_dir(p)
            .map_err(map_err)?
            .map(|entry| Ok(entry.map_err(map_err)?.file_name().into()))
            .collect()
    }
    fn size_of(&self, p: &Path) -> Result<usize> {
        let len = fs::metadata(p)
            .map_err(|e| map_err_with_name("size_of", p, e))?
            .len();
        usize::try_from(len).map_err(|_| {
            Status::new(
                StatusCode::NotSupported,
                &format!(
                    "size_of: {} bytes do not fit in usize: {}",
                    len,
                    p.display()
                ),
            )
        })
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
        let mut locks = self.locks.write();

        if let std::collections::hash_map::Entry::Vacant(e) = locks.entry(p.to_path_buf()) {
            // Open (and create) the lock file before reserving it in the
            // process-wide table.
            let f = fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(p)
                .map_err(|e| map_err_with_name("lock", p, e))?;

            // Reserve the path in the process-wide lock table BEFORE taking the
            // OS lock: where the OS lock is a per-process `fcntl` lock, taking it
            // again would succeed. (As in C++, the lock file is already open
            // here, so with `fcntl` locks closing it after a rejected attempt
            // still drops the holder's lock.)
            let key = lock_key(p);
            {
                let mut globally_locked = LOCKED_FILES.lock();
                if !globally_locked.insert(key.clone()) {
                    return Err(held_by_this_process());
                }
            }

            // Take the OS-level (cross-process) lock. On any failure we must
            // undo the reservation above so the path isn't left stuck.
            // Where std has no file locking (e.g. Solaris), `try_lock` fails
            // with `ErrorKind::Unsupported` and opening the database fails.
            match f.try_lock() {
                Err(TryLockError::WouldBlock) => {
                    LOCKED_FILES.lock().remove(&key);
                    return Err(Status::new(
                        StatusCode::LockError,
                        "lock on database is already held by different process",
                    ));
                }
                Err(TryLockError::Error(e)) => {
                    LOCKED_FILES.lock().remove(&key);
                    return Err(Status::new(
                        StatusCode::IOError,
                        &format!("lock: {}: {}", e, p.display()),
                    ));
                }
                Ok(()) => (),
            }

            // Remember the exact global key so unlock() removes precisely what
            // was inserted, without re-deriving it via canonicalize().
            let lock = FileLock::new(p);
            e.insert(HeldLock {
                file: f,
                key,
                token: lock.token(),
            });
            Ok(lock)
        } else {
            Err(held_by_this_process())
        }
    }
    fn unlock(&self, l: FileLock) -> Result<()> {
        let mut locks = self.locks.write();
        let held = match locks.entry(l.path().to_path_buf()) {
            std::collections::hash_map::Entry::Occupied(o) if o.get().token == l.token() => {
                o.remove()
            }
            _ => {
                return err(
                    StatusCode::LockError,
                    &format!("unlock: not locked by this lock: {}", l.path().display()),
                );
            }
        };
        let unlocked = held.file.unlock();
        // We remove the EXACT key stored at lock time rather than
        // re-deriving it, so the entry is always found even if the lock
        // file was removed or the cwd changed in the meantime.
        release(held.file, &held.key, &mut LOCKED_FILES.lock());
        if unlocked.is_err() {
            return err(
                StatusCode::LockError,
                &format!("unlock failed: {}", l.path().display()),
            );
        }
        Ok(())
    }

    fn new_logger(&self, p: &Path) -> Result<Logger> {
        self.open_appendable_file(p).map(Logger::new)
    }

    fn micros(&self) -> u64 {
        crate::env::env_common::micros()
    }
    fn sleep_for(&self, d: std::time::Duration) {
        crate::env::env_common::sleep_for(d);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::convert::AsRef;
    use std::io::Write;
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
        // The process-wide table rejects this even where the OS lock would not.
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
        assert!(
            env.open_writable_file(
                String::from_iter(vec![d.to_string(), "f1.txt".to_string()].into_iter()).as_ref()
            )
            .is_ok()
        );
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

        env.mkdir(p.parent().unwrap()).unwrap();
        let lock = env.lock(&p).unwrap();
        assert!(env.exists(&p).unwrap());
        env.unlock(lock).unwrap();
        env.delete(&p).unwrap();
        env.rmdir(p.parent().unwrap()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn test_exists_reports_permission_errors() {
        use std::os::unix::fs::PermissionsExt;

        let env = PosixDiskEnv::new();
        let dir = unique_temp_dir("exists-eacces");
        let sub = dir.join("sub");
        env.mkdir(&sub).unwrap();
        fs::set_permissions(&sub, fs::Permissions::from_mode(0o000)).unwrap();

        let r = env.exists(&sub.join("f"));
        // Permission bits do not restrict root.
        if !matches!(r, Ok(false)) {
            assert_eq!(r.unwrap_err().code, StatusCode::PermissionDenied);
        }
        assert!(!env.exists(&dir.join("missing")).unwrap());

        fs::set_permissions(&sub, fs::Permissions::from_mode(0o755)).unwrap();
        env.rmdir(&sub).unwrap();
        env.rmdir(&dir).unwrap();
    }

    #[test]
    fn test_forged_or_foreign_lock_does_not_unlock() {
        let env = PosixDiskEnv::new();
        let dir = unique_temp_dir("forged-lock");
        env.mkdir(&dir).unwrap();
        let path = dir.join("LOCK");

        let held = env.lock(&path).unwrap();
        let e = env.unlock(FileLock::new(&path)).unwrap_err();
        assert_eq!(e.code, StatusCode::LockError);
        assert!(PosixDiskEnv::new().lock(&path).is_err(), "lock was stolen");

        let other = PosixDiskEnv::new();
        let other_path = dir.join("OTHER");
        let foreign = other.lock(&other_path).unwrap();
        assert_eq!(env.unlock(foreign).unwrap_err().code, StatusCode::LockError);

        env.unlock(held).unwrap();
        drop(other);
        for p in [&path, &other_path] {
            env.delete(p).unwrap();
        }
        env.rmdir(&dir).unwrap();
    }

    // The util/env_test.cc ports run against both Envs in tests/env.rs.
}
