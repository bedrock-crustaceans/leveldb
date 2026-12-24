#[cfg(feature = "mmap")]
use leveldb::ErrorKind;
use leveldb::engine::parse_file_name;
use leveldb::{Error, Result};

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

use leveldb::engine::{Bytes, FileId};

use crate::lock::{StdLock, lock_dir};

/// Carries out the file operations of a database.
///
/// Methods take `&self` and may be called from several threads at once. State between operations
/// lives in the [`Handle`](Files::Handle)s, which the host keeps in a [`Handles`](crate::Handles)
/// table. The host passes a file's handle to each read, append or sync, and drops it when the
/// engine closes the file or releases the lock.
///
/// `Arc<F>` and `Box<F>` are [`Files`] too, so a caller can keep an `Arc` of the files it gives to a
/// database.
pub trait Files: Send + Sync + 'static {
    /// An open file.
    type Handle: Send + Sync + 'static;

    /// The exclusive lock on the database. Dropping it releases the lock.
    type Lock: Send + Sync + 'static;

    /// Takes the exclusive lock on the database, creating its directory if needed. The lock is
    /// held until the returned value is dropped.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Locked`](leveldb::ErrorKind::Locked) if another process or handle holds it.
    fn lock(&self) -> Result<Self::Lock>;

    /// Lists the database files present.
    ///
    /// # Errors
    ///
    /// Fails with the error of the listing, `NotFound` if the database has no directory.
    fn list(&self) -> Result<Vec<FileId>>;

    /// Opens `file` for reading.
    ///
    /// # Errors
    ///
    /// Fails if the file cannot be opened.
    fn open(&self, file: FileId) -> Result<Self::Handle>;

    /// Creates an empty `file`, replacing any existing one, and opens it for appending.
    ///
    /// # Errors
    ///
    /// Fails if the file cannot be created.
    fn create(&self, file: FileId) -> Result<Self::Handle>;

    /// Opens an existing `file` for appending.
    ///
    /// # Errors
    ///
    /// Fails if the file does not exist or cannot be opened.
    fn open_append(&self, file: FileId) -> Result<Self::Handle>;

    /// Reads all of `file`, without a handle.
    ///
    /// # Errors
    ///
    /// Fails if the file cannot be read.
    fn read_all(&self, file: FileId) -> Result<Bytes>;

    /// Reads up to `len` bytes from `offset` of the file `handle` opened; fewer if the file ends
    /// first.
    ///
    /// # Errors
    ///
    /// Fails if the read fails.
    fn read(&self, handle: &Self::Handle, offset: u64, len: usize) -> Result<Bytes>;

    /// Appends `data` to the file `handle` opened. Returns `Some(data)` if the buffer was only
    /// written and can be reused, or `None` if the implementation kept it.
    ///
    /// # Errors
    ///
    /// Fails if the write fails.
    fn append(&self, handle: &Self::Handle, data: Vec<u8>) -> Result<Option<Vec<u8>>>;

    /// Makes everything appended through `handle` durable.
    ///
    /// # Errors
    ///
    /// Fails if the sync fails.
    fn sync(&self, handle: &Self::Handle) -> Result<()>;

    /// Renames a file, replacing the target.
    ///
    /// # Errors
    ///
    /// Fails if the rename fails.
    fn rename(&self, from: FileId, to: FileId) -> Result<()>;

    /// Deletes a file.
    ///
    /// # Errors
    ///
    /// Fails if the file cannot be deleted.
    fn remove(&self, file: FileId) -> Result<()>;

    /// Moves a file out of the way into a `lost` directory instead of deleting it, without
    /// replacing a file already there.
    ///
    /// # Errors
    ///
    /// Fails if the file cannot be moved.
    fn archive(&self, file: FileId) -> Result<()>;

    /// Makes the names of the files created, renamed and removed so far durable. Files with no
    /// directory to sync, such as files in memory, do nothing.
    ///
    /// # Errors
    ///
    /// Fails if the directory cannot be synced.
    fn sync_dir(&self) -> Result<()>;
}

/// The tracing label of the database in the directory `path`: the `db` field of its `leveldb`
/// span unless [`Options::label`](leveldb::Options::label) is set. The hosts' `open` uses it, and
/// `log_file` selects events by it.
#[must_use]
pub fn db_label(path: impl AsRef<Path>) -> String {
    path.as_ref().display().to_string()
}

/// Files in a directory of the file system. The directory is created when the lock is taken.
///
/// [`StdFiles::new`] reads table files with a system call per block. With the `mmap` feature,
/// `StdFiles::new_mapped` memory-maps them and serves reads as slices of the mapping.
#[derive(Clone, Debug)]
pub struct StdFiles {
    dir: PathBuf,
    #[cfg(feature = "mmap")]
    mapped: bool,
}

impl StdFiles {
    /// Creates files in `dir`.
    pub fn new(dir: impl Into<PathBuf>) -> StdFiles {
        StdFiles {
            dir: dir.into(),
            #[cfg(feature = "mmap")]
            mapped: false,
        }
    }

    /// Creates files in `dir` whose table files are memory-mapped when opened for reading.
    ///
    /// # Safety
    ///
    /// Writing to or truncating a table file while it is mapped is undefined behavior, and
    /// truncation can crash the process. The caller must ensure nothing outside this database
    /// touches the directory while it is open. File systems that cannot map files, such as some
    /// network shares, fail the open of a table.
    #[cfg(feature = "mmap")]
    #[must_use]
    #[allow(unsafe_code)]
    pub unsafe fn new_mapped(dir: impl Into<PathBuf>) -> StdFiles {
        StdFiles {
            dir: dir.into(),
            mapped: true,
        }
    }
}

/// An open file of [`StdFiles`].
#[derive(Debug)]
pub struct StdHandle(Opened);

#[derive(Debug)]
enum Opened {
    File(File),
    #[cfg(feature = "mmap")]
    Mapped(Bytes),
}

impl StdHandle {
    #[cfg_attr(not(feature = "mmap"), allow(clippy::unnecessary_wraps))]
    fn file(&self) -> Result<&File> {
        match &self.0 {
            Opened::File(file) => Ok(file),
            #[cfg(feature = "mmap")]
            Opened::Mapped(_) => Err(Error::new(
                ErrorKind::InvalidArgument,
                "a mapped table is read only",
            )),
        }
    }
}

#[cfg(feature = "mmap")]
#[allow(unsafe_code)]
fn map(file: &File) -> io::Result<Bytes> {
    unsafe { memmap2::Mmap::map(file) }.map(Bytes::from_owner)
}

fn read_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while let Some(rest) = buf.get_mut(filled..).filter(|rest| !rest.is_empty()) {
        #[cfg(unix)]
        let read = file.read_at(rest, offset + filled as u64);
        #[cfg(windows)]
        let read = file.seek_read(rest, offset + filled as u64);
        #[cfg(not(any(unix, windows)))]
        let read: io::Result<usize> = {
            let _ = (file, rest, offset);
            Err(io::ErrorKind::Unsupported.into())
        };
        match read {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

fn file_path(dir: &Path, file: FileId) -> PathBuf {
    let path = dir.join(file.file_name());
    if let Some(legacy) = file.legacy_file_name()
        && !path.exists()
    {
        let legacy = dir.join(legacy);
        if legacy.exists() {
            return legacy;
        }
    }
    path
}

fn free_path(wanted: &Path) -> io::Result<PathBuf> {
    let mut path = wanted.to_path_buf();
    let mut copy = 0_u32;
    while path.try_exists()? {
        copy += 1;
        let mut name = wanted.as_os_str().to_owned();
        name.push(format!(".{copy}"));
        path = name.into();
    }
    Ok(path)
}

#[cfg(unix)]
fn open_dir(dir: &Path) -> std::io::Result<File> {
    File::open(dir)
}

#[cfg(windows)]
fn open_dir(dir: &Path) -> std::io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    const GENERIC_WRITE: u32 = 0x4000_0000;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    fs::OpenOptions::new()
        .access_mode(GENERIC_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(dir)
}

#[cfg(not(any(unix, windows)))]
fn open_dir(dir: &Path) -> std::io::Result<File> {
    File::open(dir)
}

fn unsupported(e: &std::io::Error) -> bool {
    const EINVAL: i32 = 22;
    const ERROR_INVALID_FUNCTION: i32 = 1;
    let code = if cfg!(windows) {
        ERROR_INVALID_FUNCTION
    } else {
        EINVAL
    };
    e.kind() == std::io::ErrorKind::Unsupported || e.raw_os_error() == Some(code)
}

pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    match open_dir(dir).and_then(|dir| dir.sync_all()) {
        Ok(()) => Ok(()),
        Err(e) if unsupported(&e) => Ok(()),
        Err(e) => Err(Error::from(e)),
    }
}

impl Files for StdFiles {
    type Handle = StdHandle;
    type Lock = StdLock;

    fn lock(&self) -> Result<StdLock> {
        lock_dir(&self.dir)
    }

    fn list(&self) -> Result<Vec<FileId>> {
        let mut files = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let name = entry?.file_name();
            if let Ok(parsed) = parse_file_name(Path::new(&name)) {
                files.push(parsed);
            }
        }
        Ok(files)
    }

    fn open(&self, file: FileId) -> Result<StdHandle> {
        let opened = File::open(file_path(&self.dir, file))?;
        #[cfg(feature = "mmap")]
        if self.mapped && matches!(file, FileId::Table(_)) && opened.metadata()?.len() > 0 {
            return Ok(StdHandle(Opened::Mapped(map(&opened)?)));
        }
        Ok(StdHandle(Opened::File(opened)))
    }

    fn create(&self, file: FileId) -> Result<StdHandle> {
        Ok(StdHandle(Opened::File(File::create(
            self.dir.join(file.file_name()),
        )?)))
    }

    fn open_append(&self, file: FileId) -> Result<StdHandle> {
        Ok(StdHandle(Opened::File(
            OpenOptions::new()
                .append(true)
                .open(file_path(&self.dir, file))?,
        )))
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        Ok(Bytes::from(fs::read(file_path(&self.dir, file))?))
    }

    fn read(&self, handle: &StdHandle, offset: u64, len: usize) -> Result<Bytes> {
        #[cfg(feature = "mmap")]
        if let Opened::Mapped(map) = &handle.0 {
            let start = usize::try_from(offset).unwrap_or(usize::MAX).min(map.len());
            let end = start.saturating_add(len).min(map.len());
            return Ok(mapped_slice(map, start, end));
        }
        let mut buf = vec![0; len];
        let filled = read_at(handle.file()?, offset, &mut buf)?;
        buf.truncate(filled);
        Ok(Bytes::from(buf))
    }

    fn append(&self, handle: &StdHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        handle.file()?.write_all(&data)?;
        Ok(Some(data))
    }

    fn sync(&self, handle: &StdHandle) -> Result<()> {
        handle.file()?.sync_data()?;
        Ok(())
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        fs::rename(
            self.dir.join(from.file_name()),
            self.dir.join(to.file_name()),
        )?;
        Ok(())
    }

    fn remove(&self, file: FileId) -> Result<()> {
        Ok(fs::remove_file(file_path(&self.dir, file))?)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        let source = file_path(&self.dir, file);
        let lost = self.dir.join("lost");
        fs::create_dir_all(&lost)?;
        if let Some(name) = source.file_name() {
            fs::rename(&source, free_path(&lost.join(name))?)?;
        }
        Ok(())
    }

    fn sync_dir(&self) -> Result<()> {
        sync_dir(&self.dir)
    }
}

#[cfg(feature = "mmap")]
#[allow(clippy::disallowed_methods)]
fn mapped_slice(map: &Bytes, start: usize, end: usize) -> Bytes {
    let end = end.min(map.len());
    map.slice(start.min(end)..end)
}
