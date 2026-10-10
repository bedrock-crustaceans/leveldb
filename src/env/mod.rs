//! An `env` is an abstraction layer that allows the database to run both on different platforms as
//! well as persisting data on disk or in memory.

use crate::infolog::Logger;
use crate::util::error::Result;

#[cfg(feature = "fs")]
pub(crate) mod disk_env;
pub(crate) mod env_common;
pub(crate) mod mem_env;

use std::fs::File;
use std::io::{self, prelude::*};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// A file that can be read at arbitrary offsets through a shared reference, from any thread.
pub trait RandomAccess: Send + Sync {
    /// Reads bytes starting at offset `off` into `dst` and returns how many were read.
    ///
    /// Unlike `pread(2)`, a short read means end of file: an implementation returns fewer than
    /// `dst.len()` bytes only when the file ends before `off + dst.len()`, and `Ok(0)` when `off`
    /// is at or past the end. Callers treat a short read as a truncated file.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying read fails; reading at or past the end is not an
    /// error.
    fn read_at(&self, off: u64, dst: &mut [u8]) -> Result<usize>;
}

/// Calls `pread` until `dst` is full or it returns 0 (end of file), retrying reads interrupted by
/// a signal, and returns the number of bytes read.
fn read_fully_at(
    dst: &mut [u8],
    off: u64,
    mut pread: impl FnMut(&mut [u8], u64) -> io::Result<usize>,
) -> io::Result<usize> {
    let mut done = 0;
    while done < dst.len() {
        match pread(&mut dst[done..], off + done as u64) {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(done)
}

#[cfg(any(unix, windows))]
impl RandomAccess for File {
    fn read_at(&self, off: u64, dst: &mut [u8]) -> Result<usize> {
        #[cfg(unix)]
        let pread = |buf: &mut [u8], off| FileExt::read_at(self, buf, off);
        #[cfg(windows)]
        let pread = |buf: &mut [u8], off| FileExt::seek_read(self, buf, off);
        Ok(read_fully_at(dst, off, pread)?)
    }
}

/// A lock on a file, returned by [`Env::lock`] and released by passing it to [`Env::unlock`] of
/// the same Env.
///
/// Every `FileLock` carries a token that is unique within the process, so a lock cannot be
/// forged: one made with [`FileLock::new`] does not match any lock an Env handed out, and an Env
/// refuses to release a path for a lock whose token it did not issue for that path.
#[derive(Debug)]
pub struct FileLock {
    path: PathBuf,
    token: u64,
}

impl FileLock {
    /// Mints a lock on `path` with a fresh token. For `Env` implementations: an Env records the
    /// token of each lock it hands out and checks it in `unlock`.
    pub fn new(path: impl Into<PathBuf>) -> FileLock {
        static NEXT_TOKEN: AtomicU64 = AtomicU64::new(0);
        FileLock {
            path: path.into(),
            token: NEXT_TOKEN.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// The path this lock was taken on.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The token that tells this lock apart from every other `FileLock` in the process.
    #[must_use]
    pub fn token(&self) -> u64 {
        self.token
    }
}

/// A writable file handle that, in addition to being a `Write`, can be flushed
/// all the way to durable storage with `sync()`.
///
/// This performs an `fdatasync`/`fsync` so that acknowledged data survives a
/// crash. `flush()` on a `std::fs::File` only pushes bytes into the kernel; it
/// does NOT guarantee durability. `sync()` is the durability barrier and is
/// only called where canonical LevelDB calls it (sync writes, MANIFEST
/// commits, and finished table files before a MANIFEST commit references
/// them), never on every write.
///
/// Writers are handed between the database's threads, hence `Send + Sync`.
pub trait WritableFile: Write + Send + Sync {
    /// Flush buffered data and fsync the underlying file so that previously
    /// written data is durable across a crash/power loss.
    ///
    /// # Errors
    ///
    /// Returns an error if flushing or syncing fails, in which case the data written so far may
    /// not be durable.
    fn sync(&mut self) -> Result<()>;
}

// A boxed WritableFile is already a `Write` via the std blanket impl
// (`impl<W: Write + ?Sized> Write for Box<W>`), since `WritableFile: Write`. We
// only need to forward `sync()` so the boxed handle stays a WritableFile and can
// be used as the inner writer of a LogWriter.
impl WritableFile for Box<dyn WritableFile + Send + Sync> {
    fn sync(&mut self) -> Result<()> {
        (**self).sync()
    }
}

// A buffered writer over a WritableFile is itself a WritableFile: sync() first
// flushes the buffer into the file, then syncs the file to durable media.
impl<W: WritableFile> WritableFile for std::io::BufWriter<W> {
    fn sync(&mut self) -> Result<()> {
        self.flush()?;
        self.get_mut().sync()
    }
}

/// The file system and clock a database runs on.
///
/// A database shares its `Env` between threads, hence the `Send + Sync` bound.
///
/// [`MemEnv`](crate::MemEnv) does not model directories: `mkdir` fails only where a file is in
/// the way, `rmdir` always succeeds, `exists` is false for a directory, and `children` lists the
/// files whose parent is the given path (none if there are no such files). It compares paths
/// with `Path`'s `==`, which ignores repeated separators, a trailing separator and interior `.`
/// components (`a//b`, `a/./b` and `a/b/` all equal `a/b`) but not a leading `.` (`./a/b` is
/// another file than `a/b`, and `children(".")` differs from `children("")`).
///
/// # Errors
///
/// Every fallible method reports failures as a [`Status`](crate::Status). A failure of the
/// underlying file system keeps its [`io::ErrorKind`] as the status code (see the conversion
/// from `io::Error` on [`Status`](crate::Status)), so, for example, a missing file is
/// [`StatusCode::NotFound`](crate::StatusCode::NotFound) on both built-in Envs. The `# Errors`
/// section of each method lists the failures callers rely on.
pub trait Env: Send + Sync {
    /// Opens an existing file for reading from the start.
    ///
    /// # Errors
    ///
    /// Returns a `NotFound` error if the file does not exist, or another error if it cannot be
    /// opened.
    fn open_sequential_file(&self, _: &Path) -> Result<Box<dyn Read + Send>>;
    /// Opens an existing file for reading at arbitrary offsets.
    ///
    /// # Errors
    ///
    /// Returns a `NotFound` error if the file does not exist, or another error if it cannot be
    /// opened.
    fn open_random_access_file(&self, _: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>>;
    /// Opens the file for writing, creating it if necessary and truncating it if it exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be created or opened, e.g. because its directory does
    /// not exist on disk.
    fn open_writable_file(&self, _: &Path) -> Result<Box<dyn WritableFile + Send + Sync>>;
    /// Opens the file for appending, creating it if necessary.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be created or opened, e.g. because its directory does
    /// not exist on disk.
    fn open_appendable_file(&self, _: &Path) -> Result<Box<dyn WritableFile + Send + Sync>>;

    /// Whether a file (or, on disk, a directory) exists at the path.
    ///
    /// # Errors
    ///
    /// Returns an error if existence cannot be determined, e.g. a `PermissionDenied` error when
    /// a parent directory cannot be searched. A missing file is `Ok(false)`, not an error.
    fn exists(&self, _: &Path) -> Result<bool>;
    /// The names (not full paths) of the entries directly in the directory, in unspecified order.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be read, e.g. a `NotFound` error on disk if it
    /// does not exist.
    fn children(&self, _: &Path) -> Result<Vec<PathBuf>>;
    /// The size of the file in bytes.
    ///
    /// # Errors
    ///
    /// Returns a `NotFound` error if the file does not exist, and a `NotSupported` error if its
    /// size does not fit in a `usize`.
    fn size_of(&self, _: &Path) -> Result<usize>;

    /// Deletes the file.
    ///
    /// # Errors
    ///
    /// Returns a `NotFound` error if the file does not exist, or another error if it cannot be
    /// deleted.
    fn delete(&self, _: &Path) -> Result<()>;
    /// Creates the directory and any missing parents. Succeeds if it already exists as a
    /// directory.
    ///
    /// # Errors
    ///
    /// Returns an `AlreadyExists` error if a file is in the way, or another error if the
    /// directory cannot be created.
    fn mkdir(&self, _: &Path) -> Result<()>;
    /// Removes the directory if it is empty; never deletes its contents.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be removed, e.g. on disk because it is not empty
    /// or does not exist.
    fn rmdir(&self, _: &Path) -> Result<()>;
    /// Renames the file at the first path to the second, replacing any file already there.
    ///
    /// # Errors
    ///
    /// Returns a `NotFound` error if the source does not exist, or another error if it cannot be
    /// renamed.
    fn rename(&self, _: &Path, _: &Path) -> Result<()>;

    /// fsync the given directory so that prior `rename`/create operations within
    /// it (e.g. the CURRENT file rename) are durable. Implementations that cannot
    /// fsync a directory (in-memory, or non-unix platforms) return `Ok(())`
    /// without doing anything.
    ///
    /// This has no default so that an Env wrapping another one cannot silently
    /// turn it into a no-op by forgetting to forward it.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be opened or synced, in which case prior renames
    /// and creations in it may not be durable.
    fn sync_directory(&self, _: &Path) -> Result<()>;

    /// Takes an exclusive lock on the file, creating it if necessary.
    ///
    /// # Errors
    ///
    /// Returns a `LockError` error if the file is already locked, whether by this process or
    /// another, or another error if the lock file cannot be created.
    fn lock(&self, _: &Path) -> Result<FileLock>;
    /// Releases a lock this Env handed out.
    ///
    /// # Errors
    ///
    /// Returns a `LockError` error, releasing nothing, for any `FileLock` this Env did not hand
    /// out or has already released, and a `LockError` error if the OS lock cannot be released.
    fn unlock(&self, l: FileLock) -> Result<()>;

    /// Opens the file for appending, creating it if necessary, and returns a logger that writes
    /// timestamped lines to it. A database opens its `LOG` file with this unless
    /// [`Options::log`](crate::Options::log) is set.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened, as
    /// [`open_appendable_file`](Env::open_appendable_file) does.
    fn new_logger(&self, _: &Path) -> Result<Logger>;

    /// Microseconds since the Unix epoch. The built-in Envs read the system clock and saturate
    /// to 0 if it is set before the epoch; the clock may also go backwards, so differences of
    /// two readings should saturate too.
    fn micros(&self) -> u64;
    fn sleep_for(&self, d: Duration);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DB, MemEnv, in_memory};
    use std::sync::Arc;

    /// Like `pread(2)`, returns at most 7 bytes per call, and fails the first call with
    /// `Interrupted`.
    fn short_pread(src: &dyn RandomAccess) -> impl FnMut(&mut [u8], u64) -> io::Result<usize> + '_ {
        let mut interrupted = false;
        move |buf, off| {
            if !std::mem::replace(&mut interrupted, true) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let n = buf.len().min(7);
            src.read_at(off, &mut buf[..n])
                .map_err(|s| io::Error::other(s.to_string()))
        }
    }

    #[test]
    fn test_read_fully_at_fills_buffer_until_eof() {
        let src: Vec<u8> = (0..100).collect();
        let mut dst = [0u8; 50];

        let n = read_fully_at(&mut dst, 10, short_pread(&src)).unwrap();
        assert_eq!(n, 50);
        assert_eq!(&dst[..], &src[10..60]);

        let n = read_fully_at(&mut dst, 80, short_pread(&src)).unwrap();
        assert_eq!(n, 20);
        assert_eq!(&dst[..20], &src[80..]);

        assert_eq!(read_fully_at(&mut dst, 100, short_pread(&src)).unwrap(), 0);
    }

    /// A file whose underlying reads are short, as `pread` may be, read through the same loop as
    /// the disk Env's files.
    struct ShortReadFile(Box<dyn RandomAccess + Send + Sync>);

    impl RandomAccess for ShortReadFile {
        fn read_at(&self, off: u64, dst: &mut [u8]) -> Result<usize> {
            Ok(read_fully_at(dst, off, short_pread(&*self.0))?)
        }
    }

    struct ShortReadEnv(MemEnv);

    impl Env for ShortReadEnv {
        fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
            self.0.open_sequential_file(p)
        }
        fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
            Ok(Box::new(ShortReadFile(self.0.open_random_access_file(p)?)))
        }
        fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
            self.0.open_writable_file(p)
        }
        fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
            self.0.open_appendable_file(p)
        }
        fn exists(&self, p: &Path) -> Result<bool> {
            self.0.exists(p)
        }
        fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
            self.0.children(p)
        }
        fn size_of(&self, p: &Path) -> Result<usize> {
            self.0.size_of(p)
        }
        fn delete(&self, p: &Path) -> Result<()> {
            self.0.delete(p)
        }
        fn mkdir(&self, p: &Path) -> Result<()> {
            self.0.mkdir(p)
        }
        fn rmdir(&self, p: &Path) -> Result<()> {
            self.0.rmdir(p)
        }
        fn rename(&self, a: &Path, b: &Path) -> Result<()> {
            self.0.rename(a, b)
        }
        fn sync_directory(&self, p: &Path) -> Result<()> {
            self.0.sync_directory(p)
        }
        fn lock(&self, p: &Path) -> Result<FileLock> {
            self.0.lock(p)
        }
        fn unlock(&self, l: FileLock) -> Result<()> {
            self.0.unlock(l)
        }
        fn new_logger(&self, p: &Path) -> Result<Logger> {
            self.0.new_logger(p)
        }
        fn micros(&self) -> u64 {
            self.0.micros()
        }
        fn sleep_for(&self, d: std::time::Duration) {
            self.0.sleep_for(d);
        }
    }

    // Short reads used to surface as "Corruption: truncated table footer".
    #[test]
    fn test_db_reads_tables_through_short_preads() {
        let mut opt = in_memory();
        opt.env = Arc::new(ShortReadEnv(MemEnv::new()));
        let db = DB::open("short-reads", opt).unwrap();
        for i in 0..200 {
            db.put(format!("k{i:04}").as_bytes(), &[b'v'; 100]).unwrap();
        }
        db.flush().unwrap();

        let mut v = Vec::new();
        assert!(db.get_into(b"k0001", &mut v).unwrap());
        assert_eq!(v, [b'v'; 100]);
    }
}
