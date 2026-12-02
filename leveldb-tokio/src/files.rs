//! The files a database runs on.
//!
//! The engine asks for file operations as [`IoRequest`]s and this
//! crate carries them out through a [`Files`] implementation, each on tokio's blocking pool. The
//! trait is the seam for tests and fault injection: [`StdFiles`] works on a directory and
//! [`MemFiles`] keeps everything in memory.

use leveldb::engine::parse_file_name;
use leveldb::{Error, ErrorKind, Result};

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

pub use crate::mem::MemFiles;
pub use leveldb::engine::{FileId, IoDone, IoRequest, IoResult};

/// Carries out the file operations of a database.
///
/// Every method takes `&self` and may be called from several blocking threads at once, in any
/// order: the engine only issues operations that may overlap. The state a database keeps between
/// operations is not in the implementation but in its [`Handle`](Files::Handle)s, which the
/// database task owns: it passes the handle of a file along with each read, append or sync, and
/// drops it when the engine closes the file or releases the lock. An implementation holds no
/// locks of its own for handles.
pub trait Files: Send + Sync + 'static {
    /// An open file, or the lock on the database. Dropping the lock handle releases the lock.
    type Handle: Send + Sync + 'static;

    /// Takes the exclusive lock on the database, creating its directory if needed. The lock is
    /// held until the returned handle is dropped.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Locked`] if another process or handle holds it.
    fn lock(&self) -> Result<Self::Handle>;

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
    fn read_all(&self, file: FileId) -> Result<Vec<u8>>;

    /// Reads up to `len` bytes from `offset` of the file `handle` opened; fewer if the file ends
    /// first.
    ///
    /// # Errors
    ///
    /// Fails if the read fails.
    fn read(&self, handle: &Self::Handle, offset: u64, len: usize) -> Result<Vec<u8>>;

    /// Appends `data` to the end of the file `handle` opened, taking the buffer by value so an
    /// in-memory host can keep it as is. A host that only writes it returns `Some(data)` once
    /// written, and the engine clears and reuses it for later writes; a host that keeps the
    /// bytes returns `None`.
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

    /// Moves a file out of the way into a `lost` directory instead of deleting it.
    ///
    /// # Errors
    ///
    /// Fails if the file cannot be moved.
    fn archive(&self, file: FileId) -> Result<()>;
}

/// Files in a directory of the file system. The directory is created when the lock is taken.
///
/// With the `mmap` feature, table files are memory-mapped instead of read with a system call per
/// block, as LevelDB does on 64-bit platforms, so random reads that miss the block cache get much
/// cheaper. The database never changes a table file after writing it, but anything else that
/// writes to or truncates a live table file while it is mapped (another process, a sync tool) is
/// undefined behavior instead of a read error, and truncation can crash the process. Enable it
/// only where nothing else touches the database directory.
#[derive(Clone, Debug)]
pub struct StdFiles {
    dir: PathBuf,
}

impl StdFiles {
    /// Creates files in `dir`.
    pub fn new(dir: impl Into<PathBuf>) -> StdFiles {
        StdFiles { dir: dir.into() }
    }
}

/// An open file of [`StdFiles`], or its lock.
#[derive(Debug)]
pub struct StdHandle(Opened);

#[derive(Debug)]
enum Opened {
    File(File),
    #[cfg(feature = "mmap")]
    Mapped(memmap2::Mmap),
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
fn map(file: &File) -> io::Result<memmap2::Mmap> {
    unsafe { memmap2::Mmap::map(file) }
}

fn read_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        #[cfg(unix)]
        let read = file.read_at(&mut buf[filled..], offset + filled as u64);
        #[cfg(windows)]
        let read = file.seek_read(&mut buf[filled..], offset + filled as u64);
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

fn lock_dir(dir: &Path) -> Result<StdHandle> {
    fs::create_dir_all(dir)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("LOCK"))?;
    file.try_lock().map_err(|e| match e {
        fs::TryLockError::WouldBlock => Error::new(
            ErrorKind::Locked,
            "the database is locked by another process or handle",
        ),
        fs::TryLockError::Error(e) => Error::from(e),
    })?;
    Ok(StdHandle(Opened::File(file)))
}

#[cfg_attr(not(unix), allow(clippy::unused_self))]
pub(crate) fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Ok(dir) = File::open(dir) {
        let _ = dir.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

impl Files for StdFiles {
    type Handle = StdHandle;

    fn lock(&self) -> Result<StdHandle> {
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
        if matches!(file, FileId::Table(_)) && opened.metadata()?.len() > 0 {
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

    fn read_all(&self, file: FileId) -> Result<Vec<u8>> {
        Ok(fs::read(file_path(&self.dir, file))?)
    }

    fn read(&self, handle: &StdHandle, offset: u64, len: usize) -> Result<Vec<u8>> {
        #[cfg(feature = "mmap")]
        if let Opened::Mapped(map) = &handle.0 {
            let start = usize::try_from(offset).unwrap_or(usize::MAX).min(map.len());
            let end = start.saturating_add(len).min(map.len());
            return Ok(map[start..end].to_vec());
        }
        let mut buf = vec![0; len];
        let filled = read_at(handle.file()?, offset, &mut buf)?;
        buf.truncate(filled);
        Ok(buf)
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
        sync_dir(&self.dir);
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
            fs::rename(&source, lost.join(name))?;
        }
        Ok(())
    }
}
