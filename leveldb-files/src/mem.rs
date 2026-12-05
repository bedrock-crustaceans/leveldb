use crate::files::Files;
use leveldb::engine::{Bytes, FileId, parse_file_name};
use leveldb::{Error, ErrorKind, Result};

use arc_swap::ArcSwap;
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

struct Chunk {
    start: usize,
    data: Vec<u8>,
}

#[derive(Default)]
struct MemFile {
    chunks: boxcar::Vec<Chunk>,
    len: AtomicUsize,
    durable: AtomicUsize,
}

impl MemFile {
    fn with(contents: Vec<u8>) -> MemFile {
        let file = MemFile::default();
        if !contents.is_empty() {
            file.len.store(contents.len(), Ordering::Release);
            file.durable.store(contents.len(), Ordering::Release);
            file.chunks.push(Chunk {
                start: 0,
                data: contents,
            });
        }
        file
    }

    fn append(&self, data: Vec<u8>) {
        if data.is_empty() {
            return;
        }
        let start = self.len.load(Ordering::Acquire);
        let end = start + data.len();
        self.chunks.push(Chunk { start, data });
        self.len.store(end, Ordering::Release);
    }

    fn sync(&self) {
        let len = self.len.load(Ordering::Acquire);
        self.durable.fetch_max(len, Ordering::AcqRel);
    }

    fn contents(&self) -> Vec<u8> {
        self.read(0, self.len.load(Ordering::Acquire))
    }

    fn durable_contents(&self) -> Vec<u8> {
        self.read(0, self.durable.load(Ordering::Acquire))
    }

    fn read(&self, offset: u64, len: usize) -> Vec<u8> {
        let size = self.len.load(Ordering::Acquire);
        let start = usize::try_from(offset).unwrap_or(usize::MAX).min(size);
        let end = start.saturating_add(len).min(size);
        let mut out = Vec::with_capacity(end - start);
        let mut low = 0;
        let mut high = self.chunks.count();
        while low + 1 < high {
            let middle = low + (high - low) / 2;
            match self.chunks.get(middle) {
                Some(chunk) if chunk.start <= start => low = middle,
                _ => high = middle,
            }
        }
        let mut index = low;
        while out.len() < end - start {
            let Some(chunk) = self.chunks.get(index) else {
                break;
            };
            let from = (start + out.len()).saturating_sub(chunk.start);
            let to = (end - chunk.start).min(chunk.data.len());
            if let Some(piece) = chunk.data.get(from..to) {
                out.extend_from_slice(piece);
            }
            index += 1;
        }
        out
    }
}

#[derive(Default)]
struct Shared {
    files: ArcSwap<HashMap<FileId, Arc<MemFile>>>,
    lost: boxcar::Vec<(FileId, Vec<u8>)>,
    holder: AtomicU64,
    issued: AtomicU64,
    open: AtomicUsize,
}

enum Kind {
    Lock(Arc<Shared>, u64),
    Reader(Arc<MemFile>, Arc<Shared>),
    Writer(Arc<MemFile>),
}

/// A lock on in-memory files, or one of their open files.
pub struct MemHandle {
    kind: Kind,
}

impl std::fmt::Debug for MemHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemHandle").finish_non_exhaustive()
    }
}

impl MemHandle {
    fn file(&self) -> Result<&MemFile> {
        match &self.kind {
            Kind::Reader(file, _) | Kind::Writer(file) => Ok(file),
            Kind::Lock(..) => Err(Error::new(
                ErrorKind::Internal,
                "the lock handle is not a file",
            )),
        }
    }
}

impl Drop for MemHandle {
    fn drop(&mut self) {
        match &self.kind {
            Kind::Lock(shared, generation) => {
                let _ = shared.holder.compare_exchange(
                    *generation,
                    0,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
            }
            Kind::Reader(_, shared) => {
                shared.open.fetch_sub(1, Ordering::AcqRel);
            }
            Kind::Writer(_) => {}
        }
    }
}

/// Bounds on what [`MemFiles::from_zip_with`] inflates, so a small archive cannot claim
/// unbounded memory. Sizes count the bytes actually inflated, not the sizes the archive declares.
#[cfg(feature = "zip")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ZipLimits {
    max_entry: usize,
    max_total: usize,
}

#[cfg(feature = "zip")]
impl ZipLimits {
    /// At most `max_entry` bytes for one database file and `max_total` for all of them.
    #[must_use]
    pub fn new(max_entry: usize, max_total: usize) -> ZipLimits {
        ZipLimits {
            max_entry,
            max_total,
        }
    }
}

#[cfg(feature = "zip")]
impl Default for ZipLimits {
    fn default() -> ZipLimits {
        ZipLimits::new(256 << 20, 4 << 30)
    }
}

/// Files that live in memory only. Clones share the same files, so a test can keep one to look at
/// or change what the database wrote.
///
/// It holds no locks: the set of files is replaced atomically and a file is an append-only list
/// of chunks.
///
/// It also models what survives a power loss, see [`crash`](MemFiles::crash): a file is durable up
/// to the length it had at its last [`sync`](Files::sync).
///
/// The names that exist are durable the moment they change, so [`sync_dir`](Files::sync_dir) does
/// nothing.
#[derive(Clone, Default)]
pub struct MemFiles {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for MemFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemFiles")
            .field("files", &self.shared.files.load().len())
            .field("locked", &(self.shared.holder.load(Ordering::Acquire) != 0))
            .finish()
    }
}

fn missing(file: FileId) -> Error {
    Error::new(ErrorKind::NotFound, &format!("{file:?} does not exist"))
}

impl MemFiles {
    /// Creates empty files.
    #[must_use]
    pub fn new() -> MemFiles {
        MemFiles::default()
    }

    /// Creates files holding `files`, such as a copy taken with [`files`](MemFiles::files).
    #[must_use]
    pub fn from_files(files: HashMap<FileId, Vec<u8>>) -> MemFiles {
        let files = files
            .into_iter()
            .map(|(id, contents)| (id, Arc::new(MemFile::with(contents))))
            .collect();
        let memory = MemFiles::new();
        memory.shared.files.store(Arc::new(files));
        memory
    }

    /// Creates files from `(name, contents)` pairs, where each name is a database file name such
    /// as `CURRENT` or `000005.ldb`.
    ///
    /// `LOCK`, the informational `LOG` files and names that are not database files are skipped.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if two names are the same database file, such as `1.ldb` and
    /// `1.sst`.
    pub fn from_named<N: AsRef<Path>>(
        entries: impl IntoIterator<Item = (N, Vec<u8>)>,
    ) -> Result<MemFiles> {
        let mut files = HashMap::new();
        for (name, contents) in entries {
            let file = match parse_file_name(name.as_ref()) {
                Ok(FileId::Lock | FileId::InfoLog) | Err(_) => continue,
                Ok(file) => file,
            };
            if files.insert(file, contents).is_some() {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    &format!("two entries are the file {file:?}"),
                ));
            }
        }
        Ok(MemFiles::from_files(files))
    }

    /// Reads the database in directory `dir` into memory, ignoring files that are not part of a
    /// database and subdirectories. Whether the result is a usable database is left to open.
    ///
    /// # Errors
    ///
    /// Fails if the directory or one of its files cannot be read.
    pub fn load(dir: impl AsRef<Path>) -> Result<MemFiles> {
        let mut entries = Vec::new();
        for entry in std::fs::read_dir(dir.as_ref())? {
            let entry = entry?;
            if parse_file_name(entry.file_name()).is_ok() && entry.file_type()?.is_file() {
                entries.push((entry.file_name(), std::fs::read(entry.path())?));
            }
        }
        MemFiles::from_named(entries)
    }

    /// Writes the files into directory `dir`, creating it if needed, so that a crash leaves
    /// either no database or a complete one: each file is written under a temporary name, synced
    /// and renamed, `CURRENT` last, and the directory is synced at the end.
    ///
    /// Files in `dir` that are not database files are left alone, and a leftover `*.saving`
    /// file from an earlier crashed save is overwritten.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `dir` already holds database files, so that two databases
    /// are never mixed, and with an IO error if writing fails.
    pub fn save(&self, dir: impl AsRef<Path>) -> Result<()> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        for entry in std::fs::read_dir(dir)? {
            let name = entry?.file_name();
            if matches!(
                parse_file_name(&name),
                Ok(file) if !matches!(file, FileId::Lock | FileId::InfoLog)
            ) {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    "the directory already holds a database",
                ));
            }
        }
        let mut files: Vec<_> = self.files().into_iter().collect();
        files.sort_by_key(|(file, _)| *file == FileId::Current);
        for (file, contents) in files {
            let name = file.file_name();
            let temporary = dir.join(format!("{name}.saving"));
            let mut out = std::fs::File::create(&temporary)?;
            out.write_all(&contents)?;
            out.sync_all()?;
            drop(out);
            std::fs::rename(&temporary, dir.join(&name))?;
        }
        crate::files::sync_dir(dir)
    }

    /// Reads the database stored under `prefix` in the zip archive `bytes`, such as `"db/"`;
    /// an empty prefix means the archive root. Only files directly in that directory whose
    /// names are database files are read, within [`ZipLimits::default`].
    ///
    /// ```ignore
    /// let files = MemFiles::from_zip(include_bytes!("archive.zip"), "db/")?;
    /// ```
    ///
    /// # Errors
    ///
    /// Fails with `Corruption` if `bytes` is not a readable zip archive, and with
    /// `InvalidArgument` if the files inflate past the limits.
    #[cfg(feature = "zip")]
    pub fn from_zip(bytes: &[u8], prefix: &str) -> Result<MemFiles> {
        MemFiles::from_zip_with(bytes, prefix, ZipLimits::default())
    }

    /// Like [`from_zip`](MemFiles::from_zip), within `limits`.
    ///
    /// # Errors
    ///
    /// Fails with `Corruption` if `bytes` is not a readable zip archive, and with
    /// `InvalidArgument` if the files inflate past `limits`.
    #[cfg(feature = "zip")]
    pub fn from_zip_with(bytes: &[u8], prefix: &str, limits: ZipLimits) -> Result<MemFiles> {
        use std::io::Read;
        let corrupt =
            |e: rawzip::Error| Error::new(ErrorKind::Corruption, &format!("bad zip archive: {e}"));
        let archive = rawzip::ZipArchive::from_slice(bytes).map_err(corrupt)?;
        let mut listing = archive.entries();
        let mut entries = Vec::new();
        let mut total = 0_usize;
        while let Some(record) = listing.next_entry().map_err(corrupt)? {
            if record.is_dir() {
                continue;
            }
            let Ok(path) = record.file_path().try_normalize() else {
                continue;
            };
            let full = path.as_ref().to_owned();
            let Some(name) = full.strip_prefix(prefix) else {
                continue;
            };
            if name.contains('/')
                || matches!(
                    parse_file_name(name),
                    Ok(FileId::Lock | FileId::InfoLog) | Err(_)
                )
            {
                continue;
            }
            let budget = limits.max_entry.min(limits.max_total.saturating_sub(total));
            let local = archive.get_entry(record.wayfinder()).map_err(corrupt)?;
            let mut contents = Vec::new();
            match record.compression_method() {
                rawzip::CompressionMethod::STORE => local
                    .verifying_reader(local.data())
                    .take(budget as u64 + 1)
                    .read_to_end(&mut contents)?,
                rawzip::CompressionMethod::DEFLATE => local
                    .verifying_reader(flate2::bufread::DeflateDecoder::new(local.data()))
                    .take(budget as u64 + 1)
                    .read_to_end(&mut contents)?,
                other => {
                    return Err(Error::new(
                        ErrorKind::Corruption,
                        &format!("{full} uses unsupported zip compression {other:?}"),
                    ));
                }
            };
            if contents.len() > budget {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    &format!("{full} inflates past the zip limits"),
                ));
            }
            total += contents.len();
            entries.push((name.to_owned(), contents));
        }
        MemFiles::from_named(entries)
    }

    fn update<R>(&self, mut change: impl FnMut(&mut HashMap<FileId, Arc<MemFile>>) -> R) -> R {
        loop {
            let current = self.shared.files.load_full();
            let mut next = HashMap::clone(&current);
            let result = change(&mut next);
            let previous = self.shared.files.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&previous, &current) {
                return result;
            }
        }
    }

    fn get(&self, file: FileId) -> Option<Arc<MemFile>> {
        self.shared.files.load().get(&file).cloned()
    }

    /// Returns a copy of every file with everything written so far, synced or not. For what a
    /// power loss keeps, see [`crash`](MemFiles::crash).
    #[must_use]
    pub fn files(&self) -> HashMap<FileId, Vec<u8>> {
        self.shared
            .files
            .load()
            .iter()
            .map(|(id, file)| (*id, file.contents()))
            .collect()
    }

    /// Returns the contents of `file`, if it exists.
    #[must_use]
    pub fn read_file(&self, file: FileId) -> Option<Vec<u8>> {
        self.get(file).map(|file| file.contents())
    }

    /// Replaces the contents of `file`, creating it if needed.
    pub fn write_file(&self, file: FileId, contents: Vec<u8>) {
        let replacement = Arc::new(MemFile::with(contents));
        self.update(|files| files.insert(file, replacement.clone()));
    }

    /// Removes `file`, returning its contents if it existed.
    #[must_use]
    pub fn remove_file(&self, file: FileId) -> Option<Vec<u8>> {
        self.update(|files| files.remove(&file))
            .map(|file| file.contents())
    }

    /// Returns the files that were archived instead of deleted, with their former names.
    #[must_use]
    pub fn archived(&self) -> Vec<(FileId, Vec<u8>)> {
        self.shared
            .lost
            .iter()
            .map(|(_, entry)| entry.clone())
            .collect()
    }

    /// Returns how many files are open for reading.
    #[must_use]
    pub fn open_handles(&self) -> usize {
        self.shared.open.load(Ordering::Acquire)
    }

    /// Releases the lock, as a process that died while holding it would. The handle of the dead
    /// holder does nothing when dropped later, so it cannot release a lock taken since.
    pub fn unlock(&self) {
        self.shared.holder.store(0, Ordering::Release);
    }

    /// Returns the files as a power loss at this moment would leave them: the names that exist,
    /// each holding only what was synced. Nothing is open and the lock is free.
    #[must_use]
    pub fn crash(&self) -> MemFiles {
        let files = self
            .shared
            .files
            .load()
            .iter()
            .map(|(id, file)| (*id, file.durable_contents()))
            .collect();
        MemFiles::from_files(files)
    }
}

impl Files for MemFiles {
    type Handle = MemHandle;

    fn lock(&self) -> Result<MemHandle> {
        let generation = self.shared.issued.fetch_add(1, Ordering::AcqRel) + 1;
        self.shared
            .holder
            .compare_exchange(0, generation, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::new(ErrorKind::Locked, "the database is locked"))?;
        Ok(MemHandle {
            kind: Kind::Lock(self.shared.clone(), generation),
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        Ok(self.shared.files.load().keys().copied().collect())
    }

    fn open(&self, file: FileId) -> Result<MemHandle> {
        let data = self.get(file).ok_or_else(|| missing(file))?;
        self.shared.open.fetch_add(1, Ordering::AcqRel);
        Ok(MemHandle {
            kind: Kind::Reader(data, self.shared.clone()),
        })
    }

    fn create(&self, file: FileId) -> Result<MemHandle> {
        let data = Arc::new(MemFile::default());
        self.update(|files| files.insert(file, data.clone()));
        Ok(MemHandle {
            kind: Kind::Writer(data),
        })
    }

    fn open_append(&self, file: FileId) -> Result<MemHandle> {
        let data = self.get(file).ok_or_else(|| missing(file))?;
        Ok(MemHandle {
            kind: Kind::Writer(data),
        })
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.read_file(file)
            .map(Bytes::from)
            .ok_or_else(|| missing(file))
    }

    fn read(&self, handle: &MemHandle, offset: u64, len: usize) -> Result<Bytes> {
        Ok(Bytes::from(handle.file()?.read(offset, len)))
    }

    fn append(&self, handle: &MemHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        handle.file()?.append(data);
        Ok(None)
    }

    fn sync(&self, handle: &MemHandle) -> Result<()> {
        handle.file()?.sync();
        Ok(())
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.update(|files| {
            let data = files.remove(&from).ok_or_else(|| missing(from))?;
            files.insert(to, data);
            Ok(())
        })
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.update(|files| files.remove(&file))
            .map(drop)
            .ok_or_else(|| missing(file))
    }

    fn archive(&self, file: FileId) -> Result<()> {
        let data = self
            .update(|files| files.remove(&file))
            .ok_or_else(|| missing(file))?;
        self.shared.lost.push((file, data.contents()));
        Ok(())
    }

    fn sync_dir(&self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use leveldb::FileNum;

    #[test]
    fn test_mem_files_append_read_and_rename() {
        let files = MemFiles::new();
        let name = FileId::Log(FileNum::new(3).unwrap());
        let handle = files.create(name).unwrap();
        files.append(&handle, b"hello ".to_vec()).unwrap();
        files.append(&handle, b"world".to_vec()).unwrap();
        assert_eq!(files.read(&handle, 6, 100).unwrap(), &b"world"[..]);
        assert_eq!(files.read(&handle, 3, 5).unwrap(), &b"lo wo"[..]);
        files.rename(name, FileId::Current).unwrap();
        assert_eq!(
            files.read_file(FileId::Current),
            Some(b"hello world".to_vec())
        );
        assert_eq!(files.read_file(name), None);
    }

    #[test]
    fn test_mem_files_read_any_range_across_chunks() {
        let files = MemFiles::new();
        let name = FileId::Table(FileNum::new(4).unwrap());
        let handle = files.create(name).unwrap();
        let mut whole = Vec::new();
        for size in [1, 7, 0, 3, 64, 2, 9] {
            let chunk: Vec<u8> = (0..size)
                .map(|i| u8::try_from((whole.len() + i) % 251).unwrap())
                .collect();
            whole.extend_from_slice(&chunk);
            files.append(&handle, chunk).unwrap();
        }
        for offset in 0..=whole.len() + 2 {
            for len in [0, 1, 5, 13, 200] {
                let start = offset.min(whole.len());
                let end = (offset + len).min(whole.len());
                assert_eq!(
                    files.read(&handle, offset as u64, len).unwrap(),
                    &whole[start..end],
                    "offset {offset} len {len}"
                );
            }
        }
        assert_eq!(files.read_file(name), Some(whole));
    }

    #[test]
    fn test_mem_files_lock_is_exclusive_until_the_handle_drops() {
        let first = MemFiles::new();
        let second = first.clone();
        let lock = first.lock().unwrap();
        assert!(second.lock().is_err());
        drop(lock);
        second.lock().unwrap();
    }

    #[test]
    fn test_mem_files_count_open_read_handles() {
        let files = MemFiles::new();
        let name = FileId::Table(FileNum::new(5).unwrap());
        files.write_file(name, b"abc".to_vec());
        let handle = files.open(name).unwrap();
        assert_eq!(files.open_handles(), 1);
        drop(handle);
        assert_eq!(files.open_handles(), 0);
        assert!(files.open(FileId::Table(FileNum::new(6).unwrap())).is_err());
    }

    #[test]
    fn test_a_stale_lock_handle_dropping_keeps_the_new_holders_lock() {
        let files = MemFiles::new();
        let old = files.lock().unwrap();
        files.unlock();
        let new = files.lock().unwrap();
        drop(old);
        assert!(files.lock().is_err());
        drop(new);
        files.lock().unwrap();
    }

    #[test]
    fn test_crash_drops_the_unsynced_tail_and_keeps_the_synced_prefix() {
        let files = MemFiles::new();
        let name = FileId::Log(FileNum::new(3).unwrap());
        let handle = files.create(name).unwrap();
        files.append(&handle, b"synced ".to_vec()).unwrap();
        files.sync(&handle).unwrap();
        files.append(&handle, b"tail".to_vec()).unwrap();
        assert_eq!(files.read_file(name), Some(b"synced tail".to_vec()));
        let crashed = files.crash();
        assert_eq!(crashed.read_file(name), Some(b"synced ".to_vec()));
        assert_eq!(files.read_file(name), Some(b"synced tail".to_vec()));
        files.sync(&handle).unwrap();
        assert_eq!(files.crash().read_file(name), Some(b"synced tail".to_vec()));
    }

    #[test]
    fn test_crash_keeps_a_file_created_but_never_synced_empty() {
        let files = MemFiles::new();
        let name = FileId::Table(FileNum::new(7).unwrap());
        let handle = files.create(name).unwrap();
        files.append(&handle, b"lost".to_vec()).unwrap();
        assert_eq!(files.crash().read_file(name), Some(Vec::new()));
    }

    #[test]
    fn test_crash_keeps_the_durable_length_across_a_rename_and_frees_the_lock() {
        let files = MemFiles::new();
        let name = FileId::Table(FileNum::new(8).unwrap());
        let _lock = files.lock().unwrap();
        let handle = files.create(name).unwrap();
        files.append(&handle, b"ab".to_vec()).unwrap();
        files.sync(&handle).unwrap();
        files.append(&handle, b"cd".to_vec()).unwrap();
        files.rename(name, FileId::Current).unwrap();
        let crashed = files.crash();
        assert_eq!(crashed.read_file(FileId::Current), Some(b"ab".to_vec()));
        assert_eq!(crashed.read_file(name), None);
        crashed.lock().unwrap();
    }
}
