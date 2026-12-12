use crate::files::Files;
use leveldb::engine::{Bytes, FileId};
use leveldb::{Error, ErrorKind, Result};

use std::any::Any;
use std::fmt;
use std::sync::Arc;

type Erased = Box<dyn Any + Send + Sync>;

fn foreign() -> Error {
    Error::new(
        ErrorKind::Internal,
        "a handle was used with files other than the ones that opened it",
    )
}

fn recover<T: 'static>(erased: &Erased) -> Result<&T> {
    erased.downcast_ref::<T>().ok_or_else(foreign)
}

/// An open file of [`DynFiles`].
pub struct DynHandle(Erased);

/// The database lock of [`DynFiles`].
pub struct DynLock(#[allow(dead_code)] Erased);

impl fmt::Debug for DynHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynHandle").finish_non_exhaustive()
    }
}

impl fmt::Debug for DynLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynLock").finish_non_exhaustive()
    }
}

trait ErasedFiles: Send + Sync {
    fn lock(&self) -> Result<DynLock>;
    fn list(&self) -> Result<Vec<FileId>>;
    fn open(&self, file: FileId) -> Result<DynHandle>;
    fn create(&self, file: FileId) -> Result<DynHandle>;
    fn open_append(&self, file: FileId) -> Result<DynHandle>;
    fn read_all(&self, file: FileId) -> Result<Bytes>;
    fn read(&self, handle: &DynHandle, offset: u64, len: usize) -> Result<Bytes>;
    fn append(&self, handle: &DynHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>>;
    fn sync(&self, handle: &DynHandle) -> Result<()>;
    fn rename(&self, from: FileId, to: FileId) -> Result<()>;
    fn remove(&self, file: FileId) -> Result<()>;
    fn archive(&self, file: FileId) -> Result<()>;
    fn sync_dir(&self) -> Result<()>;
}

impl<F: Files> ErasedFiles for F {
    fn lock(&self) -> Result<DynLock> {
        Files::lock(self).map(|lock| DynLock(Box::new(lock)))
    }

    fn list(&self) -> Result<Vec<FileId>> {
        Files::list(self)
    }

    fn open(&self, file: FileId) -> Result<DynHandle> {
        Files::open(self, file).map(|handle| DynHandle(Box::new(handle)))
    }

    fn create(&self, file: FileId) -> Result<DynHandle> {
        Files::create(self, file).map(|handle| DynHandle(Box::new(handle)))
    }

    fn open_append(&self, file: FileId) -> Result<DynHandle> {
        Files::open_append(self, file).map(|handle| DynHandle(Box::new(handle)))
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        Files::read_all(self, file)
    }

    fn read(&self, handle: &DynHandle, offset: u64, len: usize) -> Result<Bytes> {
        Files::read(self, recover::<F::Handle>(&handle.0)?, offset, len)
    }

    fn append(&self, handle: &DynHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        Files::append(self, recover::<F::Handle>(&handle.0)?, data)
    }

    fn sync(&self, handle: &DynHandle) -> Result<()> {
        Files::sync(self, recover::<F::Handle>(&handle.0)?)
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        Files::rename(self, from, to)
    }

    fn remove(&self, file: FileId) -> Result<()> {
        Files::remove(self, file)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        Files::archive(self, file)
    }

    fn sync_dir(&self) -> Result<()> {
        Files::sync_dir(self)
    }
}

/// Any [`Files`] behind one concrete type, so code that is generic over `Files` compiles once.
/// Every call costs a virtual call, and each open file a box.
#[derive(Clone)]
pub struct DynFiles {
    files: Arc<dyn ErasedFiles>,
}

impl DynFiles {
    /// Erases `files`.
    #[must_use]
    pub fn new(files: impl Files) -> DynFiles {
        DynFiles {
            files: Arc::new(files),
        }
    }
}

impl fmt::Debug for DynFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynFiles").finish_non_exhaustive()
    }
}

impl Files for DynFiles {
    type Handle = DynHandle;
    type Lock = DynLock;

    fn lock(&self) -> Result<DynLock> {
        self.files.lock()
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.files.list()
    }

    fn open(&self, file: FileId) -> Result<DynHandle> {
        self.files.open(file)
    }

    fn create(&self, file: FileId) -> Result<DynHandle> {
        self.files.create(file)
    }

    fn open_append(&self, file: FileId) -> Result<DynHandle> {
        self.files.open_append(file)
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.files.read_all(file)
    }

    fn read(&self, handle: &DynHandle, offset: u64, len: usize) -> Result<Bytes> {
        self.files.read(handle, offset, len)
    }

    fn append(&self, handle: &DynHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.files.append(handle, data)
    }

    fn sync(&self, handle: &DynHandle) -> Result<()> {
        self.files.sync(handle)
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.files.rename(from, to)
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.files.remove(file)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.files.archive(file)
    }

    fn sync_dir(&self) -> Result<()> {
        self.files.sync_dir()
    }
}

#[cfg(test)]
mod tests;
