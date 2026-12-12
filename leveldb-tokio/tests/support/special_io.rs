#![allow(dead_code)]

use leveldb::engine::Bytes;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use leveldb_tokio::files::{FileId, Files, MemFiles};
use leveldb_tokio::{Error, ErrorKind, Result};

/// The faults a [`SpecialIo`] injects. Flags can be flipped while a store is open.
pub struct Faults {
    /// Syncing a table or log file fails.
    pub fail_data_sync: AtomicBool,
    /// Appends to table and log files succeed but are silently dropped.
    pub swallow_appends: AtomicBool,
    /// Creating any file fails.
    pub read_only_fs: AtomicBool,
    /// Appends to a MANIFEST fail.
    pub fail_manifest_append: AtomicBool,
    /// Syncing a MANIFEST fails.
    pub fail_manifest_sync: AtomicBool,
    /// Creating a file fails, and `create_failures` counts the failures.
    pub fail_create: AtomicBool,
    pub create_failures: AtomicUsize,
    /// Count `Read` requests in `read_tally`.
    pub tally_reads: AtomicBool,
    pub read_tally: AtomicUsize,
    /// Reading a whole `.log` file fails if it is longer than this many bytes (`usize::MAX`:
    /// never).
    pub log_read_cap: AtomicUsize,
    /// `List` returns the files in reverse order.
    pub reverse_listing: AtomicBool,
    /// Appends to a table file fail.
    pub table_write_error: AtomicBool,
    /// Appends to a log file fail.
    pub log_write_error: AtomicBool,
    /// Reading a table file fails.
    pub table_read_error: AtomicBool,
}

impl Default for Faults {
    fn default() -> Faults {
        Faults {
            fail_data_sync: AtomicBool::new(false),
            swallow_appends: AtomicBool::new(false),
            read_only_fs: AtomicBool::new(false),
            fail_manifest_append: AtomicBool::new(false),
            fail_manifest_sync: AtomicBool::new(false),
            fail_create: AtomicBool::new(false),
            create_failures: AtomicUsize::new(0),
            tally_reads: AtomicBool::new(false),
            read_tally: AtomicUsize::new(0),
            log_read_cap: AtomicUsize::new(usize::MAX),
            reverse_listing: AtomicBool::new(false),
            table_write_error: AtomicBool::new(false),
            log_write_error: AtomicBool::new(false),
            table_read_error: AtomicBool::new(false),
        }
    }
}

impl Faults {
    fn raised(flag: &AtomicBool) -> bool {
        flag.load(Ordering::SeqCst)
    }
}

fn io_error(msg: &str) -> Error {
    Error::new(ErrorKind::Io, msg)
}

pub struct SpecialHandle {
    inner: <MemFiles as Files>::Handle,
    file: Option<FileId>,
}

fn is_data(file: FileId) -> bool {
    matches!(file, FileId::Table(_) | FileId::Log(_))
}

pub struct SpecialIo {
    pub base: MemFiles,
    pub faults: Arc<Faults>,
}

impl SpecialIo {
    pub fn new(base: MemFiles) -> (SpecialIo, Arc<Faults>) {
        let faults = Arc::new(Faults::default());
        (
            SpecialIo {
                base,
                faults: faults.clone(),
            },
            faults,
        )
    }

    fn check_create(&self) -> Result<()> {
        if Faults::raised(&self.faults.read_only_fs) {
            return Err(io_error("injected: the file system is not writable"));
        }
        if Faults::raised(&self.faults.fail_create) {
            self.faults.create_failures.fetch_add(1, Ordering::SeqCst);
            return Err(io_error("injected: cannot create a file"));
        }
        Ok(())
    }

    fn check_log_read(&self, end: usize) -> Result<()> {
        if end > self.faults.log_read_cap.load(Ordering::SeqCst) {
            return Err(io_error("injected: log read error"));
        }
        Ok(())
    }

    fn wrap(inner: <MemFiles as Files>::Handle, file: FileId) -> SpecialHandle {
        SpecialHandle {
            inner,
            file: Some(file),
        }
    }
}

impl Files for SpecialIo {
    type Handle = SpecialHandle;

    fn lock(&self) -> Result<SpecialHandle> {
        Ok(SpecialHandle {
            inner: self.base.lock()?,
            file: None,
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        let mut files = self.base.list()?;
        if Faults::raised(&self.faults.reverse_listing) {
            files.reverse();
        }
        Ok(files)
    }

    fn open(&self, file: FileId) -> Result<SpecialHandle> {
        Ok(SpecialIo::wrap(self.base.open(file)?, file))
    }

    fn create(&self, file: FileId) -> Result<SpecialHandle> {
        self.check_create()?;
        Ok(SpecialIo::wrap(self.base.create(file)?, file))
    }

    fn open_append(&self, file: FileId) -> Result<SpecialHandle> {
        Ok(SpecialIo::wrap(self.base.open_append(file)?, file))
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        let data = self.base.read_all(file)?;
        if matches!(file, FileId::Log(_)) {
            self.check_log_read(data.len())?;
        }
        Ok(data)
    }

    fn read(&self, handle: &SpecialHandle, offset: u64, len: usize) -> Result<Bytes> {
        let faults = &self.faults;
        match handle.file {
            Some(FileId::Log(_)) => {
                let data = self.base.read(&handle.inner, offset, len)?;
                self.check_log_read(
                    usize::try_from(offset)
                        .unwrap_or(usize::MAX)
                        .saturating_add(data.len()),
                )?;
                return Ok(data);
            }
            Some(FileId::Table(_)) if Faults::raised(&faults.table_read_error) => {
                return Err(io_error("injected: table read error"));
            }
            _ => {}
        }
        if Faults::raised(&faults.tally_reads) {
            faults.read_tally.fetch_add(1, Ordering::SeqCst);
        }
        self.base.read(&handle.inner, offset, len)
    }

    fn append(&self, handle: &SpecialHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let faults = &self.faults;
        if let Some(file) = handle.file {
            if Faults::raised(&faults.fail_manifest_append) && matches!(file, FileId::Descriptor(_))
            {
                return Err(io_error("injected: MANIFEST write error"));
            }
            if Faults::raised(&faults.table_write_error) && matches!(file, FileId::Table(_)) {
                return Err(io_error("injected: table write error"));
            }
            if Faults::raised(&faults.log_write_error) && matches!(file, FileId::Log(_)) {
                return Err(io_error("injected: log write error"));
            }
            if Faults::raised(&faults.swallow_appends) && is_data(file) {
                return Ok(None);
            }
        }
        self.base.append(&handle.inner, data)
    }

    fn sync(&self, handle: &SpecialHandle) -> Result<()> {
        let faults = &self.faults;
        if let Some(file) = handle.file {
            if Faults::raised(&faults.fail_data_sync) && is_data(file) {
                return Err(io_error("injected: data sync error"));
            }
            if Faults::raised(&faults.fail_manifest_sync) && matches!(file, FileId::Descriptor(_)) {
                return Err(io_error("injected: MANIFEST sync error"));
            }
        }
        self.base.sync(&handle.inner)
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.base.rename(from, to)
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.base.remove(file)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.base.archive(file)
    }

    fn sync_dir(&self) -> Result<()> {
        self.base.sync_dir()
    }
}
