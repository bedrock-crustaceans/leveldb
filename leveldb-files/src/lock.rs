use leveldb::{Error, ErrorKind, Result};

use std::fs::{self, File, OpenOptions};
use std::path::Path;

/// The lock on a directory of [`StdFiles`](crate::StdFiles). Dropping it releases the lock.
#[derive(Debug)]
pub struct StdLock {
    #[cfg_attr(
        not(any(target_os = "linux", target_os = "android")),
        expect(dead_code, reason = "closing it releases the lock")
    )]
    file: File,
    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    _entry: ProcessEntry,
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
static HELD: std::sync::LazyLock<papaya::HashSet<(u64, u64)>> =
    std::sync::LazyLock::new(papaya::HashSet::new);

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
#[derive(Debug)]
struct ProcessEntry((u64, u64));

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
impl ProcessEntry {
    fn claim(dir: &Path) -> Result<ProcessEntry> {
        use std::os::unix::fs::MetadataExt;

        let meta = fs::metadata(dir)?;
        let key = (meta.dev(), meta.ino());
        if HELD.pin().insert(key) {
            Ok(ProcessEntry(key))
        } else {
            Err(locked())
        }
    }
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
impl Drop for ProcessEntry {
    fn drop(&mut self) {
        HELD.pin().remove(&self.0);
    }
}

/// Closing the file is not enough to unlock it: a process started by another thread holds a copy of
/// the descriptor until it runs its program.
#[cfg(any(target_os = "linux", target_os = "android"))]
impl Drop for StdLock {
    fn drop(&mut self) {
        let _ = fcntl_lock(&self.file, libc::F_OFD_SETLK, libc::F_UNLCK);
        let _ = self.file.unlock();
    }
}

fn locked() -> Error {
    Error::new(
        ErrorKind::Locked,
        "the database is locked by another process or handle",
    )
}

#[cfg(unix)]
#[allow(unsafe_code, clippy::cast_possible_truncation)]
fn fcntl_lock(
    file: &File,
    command: libc::c_int,
    kind: impl Into<libc::c_int>,
) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;

    let mut request: libc::flock = unsafe { std::mem::zeroed() };
    request.l_type = kind.into() as _;
    request.l_whence = libc::SEEK_SET as _;
    loop {
        if unsafe { libc::fcntl(file.as_raw_fd(), command, &raw const request) } != -1 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(unix)]
fn contended(error: &std::io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EACCES | libc::EAGAIN))
}

#[cfg(any(not(unix), target_os = "linux", target_os = "android"))]
fn flock(file: &File) -> Result<()> {
    file.try_lock().map_err(|e| match e {
        fs::TryLockError::WouldBlock => locked(),
        fs::TryLockError::Error(e) => Error::from(e),
    })
}

#[cfg(unix)]
fn lock_file(file: &File) -> Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    flock(file)?;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let command = libc::F_OFD_SETLK;
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let command = libc::F_SETLK;
    fcntl_lock(file, command, libc::F_WRLCK).map_err(|e| {
        if contended(&e) {
            locked()
        } else {
            Error::from(e)
        }
    })
}

/// Whether another process holds the file open and shares it for reading only, as C++ LevelDB does
/// with the LOCK file on Windows.
fn held_open(error: &std::io::Error) -> bool {
    const ERROR_SHARING_VIOLATION: i32 = 32;
    cfg!(windows) && error.raw_os_error() == Some(ERROR_SHARING_VIOLATION)
}

#[cfg(not(unix))]
fn lock_file(file: &File) -> Result<()> {
    flock(file)
}

pub(crate) fn lock_dir(dir: &Path) -> Result<StdLock> {
    fs::create_dir_all(dir).map_err(|e| {
        if fs::metadata(dir).is_ok_and(|found| !found.is_dir()) {
            let message = format!("{} is not a directory", dir.display());
            Error::with_source(ErrorKind::InvalidArgument, message, e)
        } else {
            Error::from(e)
        }
    })?;
    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    let entry = ProcessEntry::claim(dir)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("LOCK"))
        .map_err(|e| {
            if held_open(&e) {
                locked()
            } else {
                Error::from(e)
            }
        })?;
    lock_file(&file)?;
    Ok(StdLock {
        file,
        #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
        _entry: entry,
    })
}

#[cfg(test)]
mod tests;
