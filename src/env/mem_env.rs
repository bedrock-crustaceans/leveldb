//! An in-memory implementation of Env.

use crate::env::{Env, FileLock, Logger, RandomAccess, WritableFile};
use crate::util::error::{err, Result, StatusCode};

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;

/// BufferBackedFile is a simple type implementing RandomAccess on a Vec<u8>.
pub type BufferBackedFile = Vec<u8>;

impl RandomAccess for BufferBackedFile {
    fn read_at(&self, off: u64, dst: &mut [u8]) -> Result<usize> {
        let src = match usize::try_from(off) {
            Ok(off) if off < self.len() => &self[off..],
            _ => return Ok(0),
        };
        let n = dst.len().min(src.len());
        dst[..n].copy_from_slice(&src[..n]);
        Ok(n)
    }
}

/// A MemFile holds a shared, concurrency-safe buffer. It can be shared among several
/// MemFileReaders, each with an independent offset, and MemFileWriters, which all append.
#[derive(Clone)]
pub struct MemFile(Arc<Mutex<BufferBackedFile>>);

impl MemFile {
    fn new() -> MemFile {
        MemFile(Arc::new(Mutex::new(Vec::new())))
    }
}

/// A MemFileReader holds a reference to a MemFile and a read offset.
struct MemFileReader(MemFile, usize);

impl MemFileReader {
    fn new(f: MemFile, from: usize) -> MemFileReader {
        MemFileReader(f, from)
    }
}

// MemFile needs its own Read/Write/Seek implementations to work well with the concurrency
// requirements; it's very hard or even impossible to implement those traits just by wrapping
// MemFile in other types.
impl Read for MemFileReader {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        let buf = (self.0).0.lock();
        if self.1 >= buf.len() {
            // EOF
            return Ok(0);
        }
        let remaining = buf.len() - self.1;
        let to_read = if dst.len() > remaining {
            remaining
        } else {
            dst.len()
        };

        dst[0..to_read].copy_from_slice(&buf[self.1..self.1 + to_read]);
        self.1 += to_read;
        Ok(to_read)
    }
}

/// A MemFileWriter appends to a MemFile. Like a file opened with `O_APPEND`, every write lands at
/// the file's current end, so concurrent writers interleave instead of overwriting each other.
struct MemFileWriter(MemFile);

impl Write for MemFileWriter {
    fn write(&mut self, src: &[u8]) -> io::Result<usize> {
        (self.0).0.lock().extend_from_slice(src);
        Ok(src.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl WritableFile for MemFileWriter {
    /// In-memory files have nothing to flush to durable media, so `sync()` is a
    /// no-op success. The data already lives in the shared buffer.
    fn sync(&mut self) -> Result<()> {
        Ok(())
    }
}

impl RandomAccess for MemFile {
    fn read_at(&self, off: u64, dst: &mut [u8]) -> Result<usize> {
        let guard = self.0.lock();
        let buf: &BufferBackedFile = guard.deref();
        buf.read_at(off, dst)
    }
}

/// MemFS implements a completely in-memory file system, both for testing and temporary in-memory
/// databases. It supports full concurrency.
///
/// Files are keyed by `PathBuf`, so paths compare as `Path`'s `==` does (see [`Env`]).
/// Directories are not modelled.
pub struct MemFS {
    store: Arc<Mutex<HashMap<PathBuf, MemFile>>>,
    /// The token of the `FileLock` held on each locked path. Independent of `store`: deleting or
    /// renaming a locked file does not release its lock.
    locks: Mutex<HashMap<PathBuf, u64>>,
}

impl MemFS {
    fn new() -> MemFS {
        MemFS {
            store: Arc::new(Mutex::new(HashMap::new())),
            locks: Mutex::new(HashMap::new()),
        }
    }

    /// Open a file. The caller can use the MemFile either inside a MemFileReader or as
    /// RandomAccess.
    fn open(&self, p: &Path, create: bool) -> Result<MemFile> {
        let mut fs = self.store.lock();
        match fs.entry(p.to_path_buf()) {
            Entry::Occupied(o) => Ok(o.get().clone()),
            Entry::Vacant(v) => {
                if !create {
                    return err(
                        StatusCode::NotFound,
                        &format!("open: file not found: {}", p.display()),
                    );
                }
                Ok(v.insert(MemFile::new()).clone())
            }
        }
    }
    /// Open a file for appending, creating it if necessary. Truncation empties the existing file
    /// in place, so handles that are already open observe it.
    fn open_w(&self, p: &Path, truncate: bool) -> Result<Box<dyn WritableFile + Send + Sync>> {
        let f = self.open(p, true)?;
        if truncate {
            f.0.lock().clear();
        }
        Ok(Box::new(MemFileWriter(f)))
    }
    fn exists_(&self, p: &Path) -> Result<bool> {
        Ok(self.store.lock().contains_key(p))
    }
    /// The names of the files directly in `dir`, but not those in subdirectories, which are not
    /// modelled.
    fn children_of(&self, dir: &Path) -> Result<Vec<PathBuf>> {
        let fs = self.store.lock();
        Ok(fs
            .keys()
            .filter(|k| k.parent() == Some(dir))
            .filter_map(|k| k.file_name().map(PathBuf::from))
            .collect())
    }
    fn size_of_(&self, p: &Path) -> Result<usize> {
        match self.store.lock().get(p) {
            Some(f) => Ok(f.0.lock().len()),
            None => err(
                StatusCode::NotFound,
                &format!("size_of: file not found: {}", p.display()),
            ),
        }
    }
    fn delete_(&self, p: &Path) -> Result<()> {
        match self.store.lock().remove(p) {
            Some(_) => Ok(()),
            None => err(
                StatusCode::NotFound,
                &format!("delete: file not found: {}", p.display()),
            ),
        }
    }
    fn rename_(&self, from: &Path, to: &Path) -> Result<()> {
        let mut fs = self.store.lock();
        match fs.remove(from) {
            Some(v) => {
                fs.insert(to.to_path_buf(), v);
                Ok(())
            }
            _ => err(
                StatusCode::NotFound,
                &format!("rename: file not found: {}", from.display()),
            ),
        }
    }
    fn lock_(&self, p: &Path) -> Result<FileLock> {
        let mut locks = self.locks.lock();
        match locks.entry(p.to_path_buf()) {
            Entry::Occupied(_) => err(
                StatusCode::LockError,
                &format!("already locked: {}", p.display()),
            ),
            Entry::Vacant(v) => {
                // Like a lock file on disk, the locked file exists while it is locked.
                self.open(p, true)?;
                let lock = FileLock::new(p);
                v.insert(lock.token());
                Ok(lock)
            }
        }
    }
    fn unlock_(&self, l: FileLock) -> Result<()> {
        match self.locks.lock().entry(l.path().to_path_buf()) {
            Entry::Occupied(o) if *o.get() == l.token() => {
                o.remove();
                Ok(())
            }
            _ => err(
                StatusCode::LockError,
                &format!("unlock: not locked by this lock: {}", l.path().display()),
            ),
        }
    }
}

/// MemEnv is an in-memory environment that can be used for testing or ephemeral databases. The
/// performance will be better than what a disk environment delivers.
pub struct MemEnv(MemFS);

impl Default for MemEnv {
    fn default() -> Self {
        Self::new()
    }
}

impl MemEnv {
    pub fn new() -> MemEnv {
        MemEnv(MemFS::new())
    }
}

impl Env for MemEnv {
    fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
        let f = self.0.open(p, false)?;
        Ok(Box::new(MemFileReader::new(f, 0)))
    }
    fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
        self.0
            .open(p, false)
            .map(|m| Box::new(m) as Box<dyn RandomAccess + Send + Sync>)
    }
    fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        self.0.open_w(p, true)
    }
    fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
        self.0.open_w(p, false)
    }

    fn exists(&self, p: &Path) -> Result<bool> {
        self.0.exists_(p)
    }
    fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
        self.0.children_of(p)
    }
    fn size_of(&self, p: &Path) -> Result<usize> {
        self.0.size_of_(p)
    }

    fn delete(&self, p: &Path) -> Result<()> {
        self.0.delete_(p)
    }
    fn mkdir(&self, p: &Path) -> Result<()> {
        if self.exists(p)? {
            err(StatusCode::AlreadyExists, "")
        } else {
            Ok(())
        }
    }
    // Directories are not modelled, so like C++ memenv's RemoveDir this always succeeds.
    fn rmdir(&self, _p: &Path) -> Result<()> {
        Ok(())
    }
    fn rename(&self, old: &Path, new: &Path) -> Result<()> {
        self.0.rename_(old, new)
    }

    fn lock(&self, p: &Path) -> Result<FileLock> {
        self.0.lock_(p)
    }
    fn unlock(&self, p: FileLock) -> Result<()> {
        self.0.unlock_(p)
    }

    // Nothing to make durable.
    fn sync_directory(&self, _p: &Path) -> Result<()> {
        Ok(())
    }

    fn new_logger(&self, p: &Path) -> Result<Logger> {
        self.open_appendable_file(p)
            .map(|dst| Logger::new(Box::new(dst)))
    }

    fn micros(&self) -> u64 {
        crate::env::env_common::micros()
    }
    fn sleep_for(&self, d: std::time::Duration) {
        crate::env::env_common::sleep_for(d)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn new_memfile(v: Vec<u8>) -> MemFile {
        MemFile(Arc::new(Mutex::new(v)))
    }

    #[test]
    fn test_mem_fs_memfile_read() {
        let f = new_memfile(vec![1, 2, 3, 4, 5, 6, 7, 8]);
        let mut buf: [u8; 1] = [0];
        let mut reader = MemFileReader(f, 0);

        for i in [1, 2, 3, 4, 5, 6, 7, 8].iter() {
            assert_eq!(reader.read(&mut buf).unwrap(), 1);
            assert_eq!(buf, [*i]);
        }
    }

    #[test]
    fn test_mem_fs_memfile_readat() {
        let f = new_memfile(vec![1, 2, 3, 4, 5]);

        let mut buf = [0; 3];
        assert_eq!(f.read_at(2, &mut buf).unwrap(), 3);
        assert_eq!(buf, [3, 4, 5]);

        assert_eq!(f.read_at(0, &mut buf[0..1]).unwrap(), 1);
        assert_eq!(buf, [1, 4, 5]);

        assert_eq!(f.read_at(5, &mut buf).unwrap(), 0);
        assert_eq!(buf, [1, 4, 5]);

        let mut buf2 = [0; 6];
        assert_eq!(f.read_at(0, &mut buf2[0..5]).unwrap(), 5);
        assert_eq!(buf2, [1, 2, 3, 4, 5, 0]);
        assert_eq!(f.read_at(0, &mut buf2[0..6]).unwrap(), 5);
        assert_eq!(buf2, [1, 2, 3, 4, 5, 0]);
    }

    #[test]
    fn test_mem_fs_open_read_write() {
        let fs = MemFS::new();
        let path = Path::new("/a/b/hello.txt");

        {
            let mut w = fs.open_w(path, false).unwrap();
            write!(w, "Hello").unwrap();
            // Append.
            let mut w2 = fs.open_w(path, false).unwrap();
            write!(w2, "World").unwrap();
        }
        {
            let mut r = MemFileReader::new(fs.open(path, false).unwrap(), 0);
            let mut s = String::new();
            assert_eq!(r.read_to_string(&mut s).unwrap(), 10);
            assert_eq!(s, "HelloWorld");

            let mut r2 = MemFileReader::new(fs.open(path, false).unwrap(), 2);
            s.clear();
            assert_eq!(r2.read_to_string(&mut s).unwrap(), 8);
            assert_eq!(s, "lloWorld");
        }
        assert_eq!(fs.size_of_(path).unwrap(), 10);
        assert!(fs.exists_(path).unwrap());
        assert!(!fs.exists_(Path::new("/non/existing/path")).unwrap());
    }

    #[test]
    fn test_mem_fs_open_read_write_append_truncate() {
        let fs = MemFS::new();
        let path = Path::new("/a/b/hello.txt");

        {
            let mut w0 = fs.open_w(path, true).unwrap();
            write!(w0, "Garbage").unwrap();

            // Truncate.
            let mut w = fs.open_w(path, true).unwrap();
            write!(w, "Xyz").unwrap();
            // Append without truncating.
            let mut w2 = fs.open_w(path, false).unwrap();
            write!(w2, "Appended").unwrap();
            // Every writer, including the one opened before the truncation, appends.
            write!(w, "Xyz").unwrap();
            write!(w0, "Tail").unwrap();
            assert!(w.flush().is_ok());
        }
        {
            let mut r = MemFileReader::new(fs.open(path, false).unwrap(), 0);
            let mut s = String::new();
            assert_eq!(r.read_to_string(&mut s).unwrap(), 18);
            assert_eq!(s, "XyzAppendedXyzTail");
        }
        assert!(fs.exists_(path).unwrap());
        assert_eq!(fs.size_of_(path).unwrap(), 18);
        assert!(!fs.exists_(Path::new("/non/existing/path")).unwrap());
    }

    #[test]
    fn test_mem_fs_metadata_operations() {
        let fs = MemFS::new();
        let path = Path::new("/a/b/hello.file");
        let newpath = Path::new("/a/b/hello2.file");
        let nonexist = Path::new("/blah");

        // Make file/remove file.
        {
            let mut w = fs.open_w(path, false).unwrap();
            write!(w, "Hello").unwrap();
        }
        assert!(fs.exists_(path).unwrap());
        assert_eq!(fs.size_of_(path).unwrap(), 5);
        fs.delete_(path).unwrap();
        assert!(!fs.exists_(path).unwrap());
        assert!(fs.delete_(nonexist).is_err());

        // rename_ file.
        {
            let mut w = fs.open_w(path, false).unwrap();
            write!(w, "Hello").unwrap();
        }
        assert!(fs.exists_(path).unwrap());
        assert!(!fs.exists_(newpath).unwrap());
        assert_eq!(fs.size_of_(path).unwrap(), 5);
        assert!(fs.size_of_(newpath).is_err());

        fs.rename_(path, newpath).unwrap();

        assert!(!fs.exists_(path).unwrap());
        assert!(fs.exists_(newpath).unwrap());
        assert_eq!(fs.size_of_(newpath).unwrap(), 5);
        assert!(fs.size_of_(path).is_err());

        assert!(fs.rename_(nonexist, path).is_err());
    }

    #[test]
    fn test_memenv_sync_noop() {
        // sync() on an in-memory writable file is a no-op that always succeeds,
        // and the directory fsync is likewise a no-op success.
        let me = MemEnv::new();
        let path = Path::new("/a/sync.txt");
        let mut f = me.open_writable_file(path).unwrap();
        f.write_all(b"hello").unwrap();
        assert!(f.sync().is_ok());
        // Repeated syncs stay successful and don't disturb the data.
        assert!(f.sync().is_ok());
        drop(f);
        assert_eq!(me.size_of(path).unwrap(), 5);
        assert!(me.sync_directory(Path::new("/a")).is_ok());
    }

    fn s2p(x: &str) -> PathBuf {
        Path::new(x).to_owned()
    }

    #[cfg(unix)]
    #[test]
    fn test_mem_fs_children() {
        let fs = MemFS::new();
        let (path1, path2, path3) = (
            Path::new("/a/1.txt"),
            Path::new("/a/2.txt"),
            Path::new("/b/1.txt"),
        );

        for p in &[&path1, &path2, &path3] {
            fs.open_w(p, false).unwrap();
        }
        let children = fs.children_of(Path::new("/a")).unwrap();
        assert!(
            (children == vec![s2p("1.txt"), s2p("2.txt")])
                || (children == vec![s2p("2.txt"), s2p("1.txt")])
        );
        let children = fs.children_of(Path::new("/a/")).unwrap();
        assert!(
            (children == vec![s2p("1.txt"), s2p("2.txt")])
                || (children == vec![s2p("2.txt"), s2p("1.txt")])
        );
    }

    #[cfg(windows)]
    #[test]
    fn test_mem_fs_children() {
        let fs = MemFS::new();
        let (path1, path2, path3) = (
            Path::new("\\a\\1.txt"),
            Path::new("\\a\\2.txt"),
            Path::new("\\b\\1.txt"),
        );

        for p in &[&path1, &path2, &path3] {
            fs.open_w(*p, false).unwrap();
        }
        let children = fs.children_of(&Path::new("\\a")).unwrap();
        assert!(
            (children == vec![s2p("1.txt"), s2p("2.txt")])
                || (children == vec![s2p("2.txt"), s2p("1.txt")])
        );
        let children = fs.children_of(&Path::new("\\a\\")).unwrap();
        assert!(
            (children == vec![s2p("1.txt"), s2p("2.txt")])
                || (children == vec![s2p("2.txt"), s2p("1.txt")])
        );
    }

    #[test]
    fn test_mem_fs_lock() {
        let fs = MemFS::new();
        let p = Path::new("/a/lock");

        {
            let mut f = fs.open_w(p, true).unwrap();
            f.write_all("abcdef".as_bytes()).expect("write failed");
        }

        // Locking on new file.
        let lock = fs.lock_(p).unwrap();
        assert!(fs.lock_(p).is_err());

        // Unlock of locked file is ok.
        assert!(fs.unlock_(lock).is_ok());

        // Lock of unlocked file is ok.
        let lock = fs.lock_(p).unwrap();
        assert!(fs.lock_(p).is_err());
        assert!(fs.unlock_(lock).is_ok());

        // Rogue operation.
        assert!(fs.unlock_(FileLock::new(p)).is_err());

        // Non-existent files.
        let p2 = Path::new("/a/lock2");
        let lock = fs.lock_(p2).unwrap();
        assert!(fs.exists_(p2).unwrap());
        assert!(fs.unlock_(lock).is_ok());
    }

    #[test]
    fn test_mem_fs_forged_lock_does_not_unlock() {
        let fs = MemFS::new();
        let p = Path::new("/db/LOCK");
        let held = fs.lock_(p).unwrap();

        let e = fs.unlock_(FileLock::new(p)).unwrap_err();
        assert_eq!(e.code, StatusCode::LockError);
        assert_eq!(fs.lock_(p).unwrap_err().code, StatusCode::LockError);

        // A lock handed out by another MemFS does not unlock this one either.
        let other = MemFS::new().lock_(p).unwrap();
        assert_eq!(fs.unlock_(other).unwrap_err().code, StatusCode::LockError);

        fs.unlock_(held).unwrap();
        fs.unlock_(fs.lock_(p).unwrap()).unwrap();
    }

    #[test]
    fn test_mem_fs_deleting_a_locked_file_keeps_it_locked() {
        let fs = MemFS::new();
        let p = Path::new("/db/LOCK");
        let held = fs.lock_(p).unwrap();
        fs.delete_(p).unwrap();

        assert_eq!(fs.lock_(p).unwrap_err().code, StatusCode::LockError);
        fs.unlock_(held).unwrap();
        fs.unlock_(fs.lock_(p).unwrap()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn test_memenv_all() {
        let me = MemEnv::new();
        let (p1, p2, p3) = (Path::new("/a/b"), Path::new("/a/c"), Path::new("/a/d"));
        let nonexist = Path::new("/x/y");
        me.open_writable_file(p2).unwrap();
        me.open_appendable_file(p3).unwrap();
        me.open_sequential_file(p2).unwrap();
        me.open_random_access_file(p3).unwrap();

        assert!(me.exists(p2).unwrap());
        assert_eq!(me.children(Path::new("/a/")).unwrap().len(), 2);
        assert_eq!(me.size_of(p2).unwrap(), 0);

        me.delete(p2).unwrap();
        assert!(me.mkdir(p3).is_err());
        me.mkdir(p1).unwrap();
        me.rmdir(p3).unwrap();

        me.open_writable_file(p1).unwrap();
        me.rename(p1, p3).unwrap();
        assert!(!me.exists(p1).unwrap());
        assert!(me.rename(nonexist, p1).is_err());

        me.unlock(me.lock(p3).unwrap()).unwrap();
        assert!(me.lock(nonexist).is_ok());

        me.new_logger(p1).unwrap();
        assert!(me.micros() > 0);
        me.sleep_for(std::time::Duration::from_micros(10));
    }

    #[cfg(windows)]
    #[test]
    fn test_memenv_all() {
        let me = MemEnv::new();
        let (p1, p2, p3) = (
            Path::new("\\a\\b"),
            Path::new("\\a\\c"),
            Path::new("\\a\\d"),
        );
        let nonexist = Path::new("\\x\\y");
        me.open_writable_file(p2).unwrap();
        me.open_appendable_file(p3).unwrap();
        me.open_sequential_file(p2).unwrap();
        me.open_random_access_file(p3).unwrap();

        assert!(me.exists(p2).unwrap());
        assert_eq!(me.children(Path::new("\\a\\")).unwrap().len(), 2);
        assert_eq!(me.size_of(p2).unwrap(), 0);

        me.delete(p2).unwrap();
        assert!(me.mkdir(p3).is_err());
        me.mkdir(p1).unwrap();
        me.rmdir(p3).unwrap();

        me.open_writable_file(p1).unwrap();
        me.rename(p1, p3).unwrap();
        assert!(!me.exists(p1).unwrap());
        assert!(me.rename(nonexist, p1).is_err());

        me.unlock(me.lock(p3).unwrap()).unwrap();
        assert!(me.lock(nonexist).is_ok());

        me.new_logger(p1).unwrap();
        assert!(me.micros() > 0);
        me.sleep_for(std::time::Duration::from_micros(10));
    }

    // Basic create/write/append/rename/delete/exists/children/size_of/lock-unlock/sync-noop
    // coverage lives in test_memenv_all / test_mem_fs_memfile_read / test_mem_fs_memfile_readat /
    // test_mem_fs_lock / test_memenv_sync_noop above. DB-level coverage lives elsewhere in this
    // crate.

    // The "too high offset" RandomAccessFile::read case: `RandomAccess::read_at` returns `Ok(0)`
    // uniformly for an out-of-range offset, matching the disk-backed implementation (`env.rs`'s
    // `impl RandomAccess for File`, a thin wrapper over POSIX `pread`, which also returns 0 bytes
    // read rather than an error when reading past EOF). The `RandomAccess` trait's load-bearing
    // contract across both Env backends is "short/empty read past EOF, never an error."
    #[test]
    fn test_cpp_port_memenv_read_write_offset_too_high() {
        let me = MemEnv::new();
        let path = Path::new("/dir/f");
        {
            let mut w = me.open_writable_file(path).unwrap();
            w.write_all(b"hello world").unwrap();
        }
        let rand_file = me.open_random_access_file(path).unwrap();
        let mut scratch = [0u8; 5];
        // Offset 1000 is far past the 11-byte file: Ok(0), not an error.
        assert_eq!(rand_file.read_at(1000, &mut scratch).unwrap(), 0);
    }

    // A large write (bounded down from 300 KiB to keep this fast; still exercises multi-chunk
    // sequential reads well past any small internal buffer size).
    #[test]
    fn test_cpp_port_memenv_large_write() {
        const WRITE_SIZE: usize = 64 * 1024;
        let write_data: Vec<u8> = (0..WRITE_SIZE).map(|i| (i % 256) as u8).collect();

        let me = MemEnv::new();
        let path = Path::new("/dir/f");
        {
            let mut w = me.open_writable_file(path).unwrap();
            w.write_all(b"foo").unwrap();
            w.write_all(&write_data).unwrap();
        }

        let mut seq_file = me.open_sequential_file(path).unwrap();
        let mut prefix = [0u8; 3];
        seq_file.read_exact(&mut prefix).unwrap();
        assert_eq!(&prefix, b"foo");

        let mut read_data = Vec::new();
        seq_file.read_to_end(&mut read_data).unwrap();
        assert_eq!(read_data, write_data);
    }

    fn read_all(me: &MemEnv, path: &Path) -> Vec<u8> {
        let mut contents = Vec::new();
        me.open_sequential_file(path)
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        contents
    }

    #[test]
    fn test_memenv_appendable_handles_write_at_end() {
        let me = MemEnv::new();
        let path = Path::new("/log");
        let mut a = me.open_appendable_file(path).unwrap();
        let mut b = me.open_appendable_file(path).unwrap();

        a.write_all(b"AAAA").unwrap();
        b.write_all(b"BB").unwrap();
        a.write_all(b"CC").unwrap();

        assert_eq!(read_all(&me, path), b"AAAABBCC");
    }

    #[test]
    fn test_memenv_writer_appends_after_truncating_reopen() {
        let me = MemEnv::new();
        let path = Path::new("/f");
        let mut stale = me.open_writable_file(path).unwrap();
        stale.write_all(b"0123456789").unwrap();

        let mut fresh = me.open_writable_file(path).unwrap();
        fresh.write_all(b"ab").unwrap();
        stale.write_all(b"X").unwrap();

        assert_eq!(read_all(&me, path), b"abX");
    }

    // Overwriting a file that has an open RandomAccessFile handle must make the new data visible
    // through that already-open handle, since the shared in-memory buffer is mutated in place
    // rather than swapped for a new one.
    #[test]
    fn test_cpp_port_memenv_overwrite_open_file() {
        let me = MemEnv::new();
        let path = Path::new("/leveldb-TestFile.dat");

        {
            let mut w = me.open_writable_file(path).unwrap();
            w.write_all(b"Write #1 data").unwrap();
        }

        let rand_file = me.open_random_access_file(path).unwrap();

        {
            // Overwrite (opening a writable file truncates) while `rand_file` stays open.
            let mut w = me.open_writable_file(path).unwrap();
            w.write_all(b"Write #2 data").unwrap();
        }

        let mut scratch = [0u8; 13];
        let n = rand_file.read_at(0, &mut scratch).unwrap();
        assert_eq!(&scratch[0..n], b"Write #2 data");
    }

    #[cfg(unix)]
    #[test]
    fn test_mem_env_accepts_non_utf8_paths() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let me = MemEnv::new();
        let dir = Path::new("/d");
        let p = dir.join(OsStr::from_bytes(b"caf\xe9"));
        me.open_writable_file(&p).unwrap().write_all(b"x").unwrap();
        assert!(me.exists(&p).unwrap());
        assert_eq!(me.children(dir).unwrap(), [p.file_name().unwrap()]);
        me.unlock(me.lock(&p).unwrap()).unwrap();
        me.rename(&p, Path::new("/d/a")).unwrap();
        me.rename(Path::new("/d/a"), &p).unwrap();
        assert_eq!(me.size_of(&p).unwrap(), 1);
    }

    #[test]
    fn test_mem_env_paths_compare_by_component() {
        let me = MemEnv::new();
        me.open_writable_file(Path::new("/a//b")).unwrap();
        assert!(me.exists(Path::new("/a/b")).unwrap());
        assert!(me.exists(Path::new("/a/./b")).unwrap());
        assert!(me.exists(Path::new("/a/b/")).unwrap());
        me.delete(Path::new("/a/b")).unwrap();
        assert!(!me.exists(Path::new("/a//b")).unwrap());

        // A leading `.` is a component of its own.
        me.open_writable_file(Path::new("f")).unwrap();
        assert!(!me.exists(Path::new("./f")).unwrap());
        assert_eq!(me.children(Path::new("")).unwrap(), [s2p("f")]);
        assert!(me.children(Path::new(".")).unwrap().is_empty());
    }

    #[test]
    fn test_mem_env_children_are_direct_children_only() {
        let me = MemEnv::new();
        for p in ["/root/top", "/root/sub/nested", "/rootless", "/root"] {
            me.open_writable_file(Path::new(p)).unwrap();
        }
        assert_eq!(me.children(Path::new("/root")).unwrap(), [s2p("top")]);
        assert_eq!(
            me.children(Path::new("/root/sub")).unwrap(),
            [s2p("nested")]
        );
        assert!(me.children(Path::new("/missing")).unwrap().is_empty());
    }
}
