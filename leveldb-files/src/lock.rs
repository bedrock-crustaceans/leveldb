use leveldb::{Error, ErrorKind, Result};

use std::fs::{self, File, OpenOptions};
use std::path::Path;

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
use std::collections::HashSet;
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
use std::path::PathBuf;
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
use std::sync::{Mutex, PoisonError};

#[derive(Debug)]
pub(crate) struct LockFile {
    _file: File,
    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    _entry: ProcessEntry,
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
static HELD: Mutex<Option<HashSet<PathBuf>>> = Mutex::new(None);

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
#[derive(Debug)]
struct ProcessEntry(PathBuf);

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
impl ProcessEntry {
    fn claim(path: PathBuf) -> Result<ProcessEntry> {
        let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
        if held.get_or_insert_with(HashSet::new).insert(path.clone()) {
            Ok(ProcessEntry(path))
        } else {
            Err(locked())
        }
    }
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
impl Drop for ProcessEntry {
    fn drop(&mut self) {
        let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(held) = held.as_mut() {
            held.remove(&self.0);
        }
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
fn fcntl_lock(file: &File, command: libc::c_int) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;

    let mut request: libc::flock = unsafe { std::mem::zeroed() };
    request.l_type = libc::F_WRLCK as _;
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
    fcntl_lock(file, command).map_err(|e| {
        if contended(&e) {
            locked()
        } else {
            Error::from(e)
        }
    })
}

#[cfg(not(unix))]
fn lock_file(file: &File) -> Result<()> {
    flock(file)
}

pub(crate) fn lock_dir(dir: &Path) -> Result<LockFile> {
    fs::create_dir_all(dir)?;
    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    let entry = ProcessEntry::claim(fs::canonicalize(dir)?.join("LOCK"))?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("LOCK"))?;
    lock_file(&file)?;
    Ok(LockFile {
        _file: file,
        #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
        _entry: entry,
    })
}
