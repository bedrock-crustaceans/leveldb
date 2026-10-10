//! An `env` is an abstraction layer that allows the database to run both on different platforms as
//! well as persisting data on disk or in memory.

use crate::util::error::{err, Result, StatusCode};

#[cfg(feature = "fs")]
pub(crate) mod disk_env;
pub(crate) mod env_common;
pub(crate) mod mem_env;

use std::fs::File;
use std::io::prelude::*;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};

pub trait RandomAccess {
    fn read_at(&self, off: usize, dst: &mut [u8]) -> Result<usize>;
}

#[cfg(unix)]
impl RandomAccess for File {
    fn read_at(&self, off: usize, dst: &mut [u8]) -> Result<usize> {
        Ok((self as &dyn FileExt).read_at(dst, off as u64)?)
    }
}

#[cfg(windows)]
impl RandomAccess for File {
    fn read_at(&self, off: usize, dst: &mut [u8]) -> Result<usize> {
        Ok((self as &dyn FileExt).seek_read(dst, off as u64)?)
    }
}

pub struct FileLock {
    pub id: String,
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
pub trait WritableFile: Write {
    /// Flush buffered data and fsync the underlying file so that previously
    /// written data is durable across a crash/power loss.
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

pub trait Env {
    fn open_sequential_file(&self, _: &Path) -> Result<Box<dyn Read + Send>>;
    fn open_random_access_file(&self, _: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>>;
    fn open_writable_file(&self, _: &Path) -> Result<Box<dyn WritableFile + Send + Sync>>;
    fn open_appendable_file(&self, _: &Path) -> Result<Box<dyn WritableFile + Send + Sync>>;

    fn exists(&self, _: &Path) -> Result<bool>;
    fn children(&self, _: &Path) -> Result<Vec<PathBuf>>;
    fn size_of(&self, _: &Path) -> Result<usize>;

    fn delete(&self, _: &Path) -> Result<()>;
    fn mkdir(&self, _: &Path) -> Result<()>;
    /// Removes the directory if it is empty; never deletes its contents.
    fn rmdir(&self, _: &Path) -> Result<()>;
    fn rename(&self, _: &Path, _: &Path) -> Result<()>;

    /// fsync the given directory so that prior `rename`/create operations within
    /// it (e.g. the CURRENT file rename) are durable. Best-effort: implementations
    /// that cannot fsync a directory (in-memory, or non-unix platforms) return
    /// `Ok(())` without doing anything.
    fn sync_directory(&self, _: &Path) -> Result<()> {
        Ok(())
    }

    fn lock(&self, _: &Path) -> Result<FileLock>;
    fn unlock(&self, l: FileLock) -> Result<()>;

    fn new_logger(&self, _: &Path) -> Result<Logger>;

    fn micros(&self) -> u64;
    fn sleep_for(&self, micros: u32);
}

pub struct Logger {
    dst: Box<dyn Write + Send + Sync>,
}

impl Logger {
    pub fn new(w: Box<dyn Write + Send + Sync>) -> Logger {
        Logger { dst: w }
    }

    pub fn log(&mut self, message: &str) {
        let _ = self.dst.write(message.as_bytes());
        let _ = self.dst.write("\n".as_bytes());
    }
}

/// path_to_string returns p as a String, or `InvalidArgument` if p is not valid UTF-8.
pub fn path_to_string(p: &Path) -> Result<String> {
    path_to_str(p).map(String::from)
}

/// path_to_str returns p as a &str, or `InvalidArgument` if p is not valid UTF-8.
pub fn path_to_str(p: &Path) -> Result<&str> {
    match p.to_str() {
        Some(s) => Ok(s),
        None => err(
            StatusCode::InvalidArgument,
            &format!("path is not valid UTF-8: {}", p.display()),
        ),
    }
}
