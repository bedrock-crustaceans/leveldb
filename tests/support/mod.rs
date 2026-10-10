//! Fault-injecting `Env` shared by the integration tests: a port of the C++ `SpecialEnv`
//! (`db/db_test.cc`) and `test::ErrorEnv` (`util/testutil.h`). Every fault is off until its flag
//! is set; a test sets the ones it needs and leaves the rest alone.

#![allow(dead_code)]

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use rusty_leveldb::Logger;
use rusty_leveldb::env::{Env, FileLock, RandomAccess, WritableFile};
use rusty_leveldb::{MemEnv, Result, Status, StatusCode};

/// The faults a [`SpecialEnv`] injects. Flags can be flipped while a DB is open.
#[derive(Default)]
pub struct Faults {
    /// `SpecialEnv::data_sync_error_`: syncing a table or log file fails.
    pub data_sync_error: AtomicBool,
    /// `SpecialEnv::no_space_`: writes to table and log files are silently dropped.
    pub no_space: AtomicBool,
    /// `SpecialEnv::non_writable_`: creating any writable file fails.
    pub non_writable: AtomicBool,
    /// `SpecialEnv::manifest_write_error_`: writes to a MANIFEST fail.
    pub manifest_write_error: AtomicBool,
    /// `SpecialEnv::manifest_sync_error_`: syncing a MANIFEST fails.
    pub manifest_sync_error: AtomicBool,
    /// `ErrorEnv::writable_file_error_`: opening a file for writing or appending fails.
    pub writable_file_error: AtomicBool,
    /// `ErrorEnv::num_writable_file_errors_`.
    pub num_writable_file_errors: AtomicUsize,
    /// `SpecialEnv::count_random_reads_`: count `read_at` calls in `random_reads`. Only files
    /// opened while it is set are counted.
    pub count_random_reads: AtomicBool,
    pub random_reads: AtomicUsize,
    /// Sequential reads of a `.log` file fail after this many bytes (`usize::MAX`: never).
    pub log_read_limit: AtomicUsize,
    /// `children()` lists entries in reverse order, as a filesystem may.
    pub reverse_children: AtomicBool,
}

impl Faults {
    fn is_set(flag: &AtomicBool) -> bool {
        flag.load(Ordering::SeqCst)
    }
}

/// A `MemEnv` wrapper that injects the [`Faults`] it shares with the test.
pub struct SpecialEnv {
    pub base: Arc<MemEnv>,
    pub faults: Arc<Faults>,
}

impl SpecialEnv {
    pub fn new(base: Arc<MemEnv>) -> SpecialEnv {
        let faults = Faults {
            log_read_limit: AtomicUsize::new(usize::MAX),
            ..Faults::default()
        };
        SpecialEnv {
            base,
            faults: Arc::new(faults),
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    /// A table or log file (C++ `DataFile`).
    Data,
    Manifest,
    Other,
}

fn kind(p: &Path) -> Kind {
    let name = p.file_name().unwrap_or_default().to_string_lossy();
    if name.ends_with(".ldb") || name.ends_with(".log") {
        Kind::Data
    } else if name.starts_with("MANIFEST") {
        Kind::Manifest
    } else {
        Kind::Other
    }
}

fn io_error(msg: &str) -> Status {
    Status::new(StatusCode::IOError, msg)
}

struct SpecialFile {
    inner: Box<dyn WritableFile + Send + Sync>,
    kind: Kind,
    faults: Arc<Faults>,
}

impl Write for SpecialFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.kind == Kind::Data && Faults::is_set(&self.faults.no_space) {
            return Ok(buf.len());
        }
        if self.kind == Kind::Manifest && Faults::is_set(&self.faults.manifest_write_error) {
            return Err(io::Error::other("simulated writer error"));
        }
        self.inner.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.kind == Kind::Manifest && Faults::is_set(&self.faults.manifest_write_error) {
            return Err(io::Error::other("simulated writer error"));
        }
        self.inner.flush()
    }
}

impl WritableFile for SpecialFile {
    fn sync(&mut self) -> Result<()> {
        if self.kind == Kind::Data && Faults::is_set(&self.faults.data_sync_error) {
            return Err(io_error("simulated data sync error"));
        }
        if self.kind == Kind::Manifest && Faults::is_set(&self.faults.manifest_sync_error) {
            return Err(io_error("simulated sync error"));
        }
        self.inner.sync()
    }
}

struct CountingFile {
    inner: Box<dyn RandomAccess + Send + Sync>,
    faults: Arc<Faults>,
}

impl RandomAccess for CountingFile {
    fn read_at(&self, off: u64, dst: &mut [u8]) -> Result<usize> {
        self.faults.random_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read_at(off, dst)
    }
}

struct LimitedReader {
    inner: Box<dyn Read + Send>,
    left: usize,
}

impl Read for LimitedReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.left == 0 {
            return Err(io::Error::other("simulated read error"));
        }
        let len = buf.len().min(self.left);
        let n = self.inner.read(&mut buf[..len])?;
        self.left -= n;
        Ok(n)
    }
}

impl SpecialEnv {
    fn check_new_file(&self) -> Result<()> {
        if Faults::is_set(&self.faults.non_writable) {
            return Err(io_error("simulated write error"));
        }
        if Faults::is_set(&self.faults.writable_file_error) {
            self.faults
                .num_writable_file_errors
                .fetch_add(1, Ordering::SeqCst);
            return Err(io_error("fake error"));
        }
        Ok(())
    }

    fn wrap(
        &self,
        p: &Path,
        inner: Box<dyn WritableFile + Send + Sync>,
    ) -> Box<dyn WritableFile + Send + Sync> {
        match kind(p) {
            Kind::Other => inner,
            kind => Box::new(SpecialFile {
                inner,
                kind,
                faults: self.faults.clone(),
            }),
        }
    }
}

impl Env for SpecialEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        let f = self.base.open_sequential_file(p)?;
        let limit = self.faults.log_read_limit.load(Ordering::SeqCst);
        if limit != usize::MAX && p.extension().is_some_and(|e| e == "log") {
            return Ok(Box::new(LimitedReader {
                inner: f,
                left: limit,
            }));
        }
        Ok(f)
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        let f = self.base.open_random_access_file(p)?;
        if Faults::is_set(&self.faults.count_random_reads) {
            return Ok(Box::new(CountingFile {
                inner: f,
                faults: self.faults.clone(),
            }));
        }
        Ok(f)
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        self.check_new_file()?;
        let f = self.base.open_writable_file(p)?;
        Ok(self.wrap(p, f))
    }
    fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        self.check_new_file()?;
        let f = self.base.open_appendable_file(p)?;
        Ok(self.wrap(p, f))
    }
    fn exists(&self, p: &Path) -> Result<bool> {
        self.base.exists(p)
    }
    fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
        let mut children = self.base.children(p)?;
        if Faults::is_set(&self.faults.reverse_children) {
            children.sort();
            children.reverse();
        }
        Ok(children)
    }
    fn size_of(&self, p: &Path) -> Result<usize> {
        self.base.size_of(p)
    }
    fn delete(&self, p: &Path) -> Result<()> {
        self.base.delete(p)
    }
    fn mkdir(&self, p: &Path) -> Result<()> {
        self.base.mkdir(p)
    }
    fn rmdir(&self, p: &Path) -> Result<()> {
        self.base.rmdir(p)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        self.base.rename(from, to)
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
    fn sync_directory(&self, p: &Path) -> Result<()> {
        self.base.sync_directory(p)
    }
}
