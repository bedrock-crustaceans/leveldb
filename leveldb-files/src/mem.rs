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

type Names = HashMap<FileId, Arc<MemFile>>;

#[derive(Default)]
struct Shared {
    files: ArcSwap<Names>,
    durable: ArcSwap<Names>,
    lost: boxcar::Vec<(FileId, Vec<u8>)>,
    holder: AtomicU64,
    issued: AtomicU64,
    open: AtomicUsize,
}

enum Kind {
    Reader(Arc<MemFile>, Arc<Shared>),
    Writer(Arc<MemFile>),
}

/// The lock on in-memory files. Dropping it releases the lock.
pub struct MemLock {
    shared: Arc<Shared>,
    generation: u64,
}

impl std::fmt::Debug for MemLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemLock").finish_non_exhaustive()
    }
}

impl Drop for MemLock {
    fn drop(&mut self) {
        let _ = self.shared.holder.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// An open file of [`MemFiles`].
pub struct MemHandle {
    kind: Kind,
}

impl std::fmt::Debug for MemHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemHandle").finish_non_exhaustive()
    }
}

impl MemHandle {
    fn file(&self) -> &MemFile {
        match &self.kind {
            Kind::Reader(file, _) | Kind::Writer(file) => file,
        }
    }
}

impl Drop for MemHandle {
    fn drop(&mut self) {
        match &self.kind {
            Kind::Reader(_, shared) => {
                shared.open.fetch_sub(1, Ordering::AcqRel);
            }
            Kind::Writer(_) => {}
        }
    }
}

/// Files that live in memory only. Clones share the same files, so a test can keep one to inspect
/// or change what the database wrote.
///
/// It models power loss, see [`crash`](MemFiles::crash): a file is durable up to its length at the
/// last [`sync`](Files::sync). A created or renamed file is durable under its name from the next
/// [`sync_dir`](Files::sync_dir). A removal is durable at once.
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

pub(crate) fn database_file(name: impl AsRef<Path>) -> Option<FileId> {
    match parse_file_name(name) {
        Ok(FileId::Lock | FileId::InfoLog) | Err(_) => None,
        Ok(file) => Some(file),
    }
}

fn missing(file: FileId) -> Error {
    Error::new(ErrorKind::NotFound, format!("{file:?} does not exist"))
}

fn update<R>(names: &ArcSwap<Names>, mut change: impl FnMut(&mut Names) -> R) -> R {
    loop {
        let current = names.load_full();
        let mut next = Names::clone(&current);
        let result = change(&mut next);
        let previous = names.compare_and_swap(&current, Arc::new(next));
        if Arc::ptr_eq(&previous, &current) {
            return result;
        }
    }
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
        let files: Names = files
            .into_iter()
            .map(|(id, contents)| (id, Arc::new(MemFile::with(contents))))
            .collect();
        let files = Arc::new(files);
        let memory = MemFiles::new();
        memory.shared.durable.store(files.clone());
        memory.shared.files.store(files);
        memory
    }

    /// Creates files from `(name, contents)` pairs, where each name is a database file name such
    /// as `CURRENT` or `000005.ldb`.
    ///
    /// `LOCK`, the informational `LOG` files and names that are not database files are skipped, so
    /// the result is empty if no name is a database file.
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
            let Some(file) = database_file(name) else {
                continue;
            };
            if files.insert(file, contents).is_some() {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    format!("two entries are the file {file:?}"),
                ));
            }
        }
        Ok(MemFiles::from_files(files))
    }

    pub(crate) fn from_found<N: AsRef<Path>>(
        entries: Vec<(N, Vec<u8>)>,
        place: impl FnOnce() -> String,
    ) -> Result<MemFiles> {
        if entries.is_empty() {
            return Err(Error::new(
                ErrorKind::NotFound,
                format!("there is no database in {}", place()),
            ));
        }
        MemFiles::from_named(entries)
    }

    /// Reads the database in directory `dir` into memory, ignoring other files and
    /// subdirectories.
    ///
    /// # Errors
    ///
    /// Fails with `NotFound` if the directory does not exist or holds no database file, and with an
    /// I/O error if it or one of its files cannot be read.
    pub fn load(dir: impl AsRef<Path>) -> Result<MemFiles> {
        let dir = dir.as_ref();
        let mut entries = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            if database_file(entry.file_name()).is_some() && entry.file_type()?.is_file() {
                entries.push((entry.file_name(), std::fs::read(entry.path())?));
            }
        }
        MemFiles::from_found(entries, || dir.display().to_string())
    }

    /// Writes the files into directory `dir`, creating it if needed. A crash leaves either no
    /// database or a complete one.
    ///
    /// Files in `dir` that are not database files are left alone.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` if `dir` already holds database files, and with an I/O error
    /// if writing fails, after removing what was written.
    pub fn save(&self, dir: impl AsRef<Path>) -> Result<()> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        for entry in std::fs::read_dir(dir)? {
            let name = entry?.file_name();
            if database_file(&name).is_some() {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    "the directory already holds a database",
                ));
            }
        }
        let mut files: Vec<_> = self.files().into_iter().collect();
        files.sort_by_key(|(file, _)| *file == FileId::Current);
        let saved = save_files(dir, &files);
        if saved.is_err() {
            for (file, _) in files.iter().rev() {
                let name = file.file_name();
                let _ = std::fs::remove_file(dir.join(&name));
                let _ = std::fs::remove_file(dir.join(format!("{name}.saving")));
            }
        }
        saved
    }

    fn update<R>(&self, change: impl FnMut(&mut Names) -> R) -> R {
        update(&self.shared.files, change)
    }

    fn take(&self, file: FileId) -> Option<Arc<MemFile>> {
        let taken = self.update(|files| files.remove(&file));
        if taken.is_some() && self.shared.durable.load().contains_key(&file) {
            update(&self.shared.durable, |files| files.remove(&file));
        }
        taken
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
        update(&self.shared.durable, |files| {
            files.insert(file, replacement.clone())
        });
    }

    /// Removes `file`, returning its contents if it existed.
    #[must_use]
    pub fn remove_file(&self, file: FileId) -> Option<Vec<u8>> {
        self.take(file).map(|file| file.contents())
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

    /// Releases the lock, as a process that died while holding it would.
    pub fn unlock(&self) {
        self.shared.holder.store(0, Ordering::Release);
    }

    /// Returns the files as a power loss at this moment would leave them: the names that existed at
    /// the last [`sync_dir`](Files::sync_dir) and were not removed since, each holding only what was
    /// synced. Nothing is open and the lock is free.
    ///
    /// Call it while no other thread works on the files, or the copy can mix several moments.
    #[must_use]
    pub fn crash(&self) -> MemFiles {
        let files = self
            .shared
            .durable
            .load()
            .iter()
            .map(|(id, file)| (*id, file.durable_contents()))
            .collect();
        MemFiles::from_files(files)
    }
}

impl Files for MemFiles {
    type Handle = MemHandle;
    type Lock = MemLock;

    fn lock(&self) -> Result<MemLock> {
        let generation = self.shared.issued.fetch_add(1, Ordering::AcqRel) + 1;
        self.shared
            .holder
            .compare_exchange(0, generation, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::new(ErrorKind::Locked, "the database is locked"))?;
        Ok(MemLock {
            shared: self.shared.clone(),
            generation,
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
        Ok(Bytes::from(handle.file().read(offset, len)))
    }

    fn append(&self, handle: &MemHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        handle.file().append(data);
        Ok(None)
    }

    fn sync(&self, handle: &MemHandle) -> Result<()> {
        handle.file().sync();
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
        self.take(file).map(drop).ok_or_else(|| missing(file))
    }

    fn archive(&self, file: FileId) -> Result<()> {
        let data = self.take(file).ok_or_else(|| missing(file))?;
        self.shared.lost.push((file, data.contents()));
        Ok(())
    }

    fn sync_dir(&self) -> Result<()> {
        self.shared.durable.rcu(|_| self.shared.files.load_full());
        Ok(())
    }
}

fn save_files(dir: &Path, files: &[(FileId, Vec<u8>)]) -> Result<()> {
    for (file, contents) in files {
        if *file == FileId::Current {
            crate::files::sync_dir(dir)?;
        }
        let name = file.file_name();
        let temporary = dir.join(format!("{name}.saving"));
        let mut out = std::fs::File::create(&temporary)?;
        out.write_all(contents)?;
        out.sync_all()?;
        drop(out);
        std::fs::rename(&temporary, dir.join(&name))?;
    }
    crate::files::sync_dir(dir)
}

#[cfg(test)]
mod tests;
