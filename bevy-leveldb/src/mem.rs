use crate::files::Files;
use leveldb::engine::{FileId, parse_file_name};
use leveldb::{Error, ErrorKind, Result};

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

enum Kind {
    Lock(Arc<AtomicBool>),
    Reader(FileId, Arc<AtomicUsize>),
    Writer(FileId),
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
    fn file(&self) -> Result<FileId> {
        match &self.kind {
            Kind::Reader(file, _) | Kind::Writer(file) => Ok(*file),
            Kind::Lock(_) => Err(Error::new(
                ErrorKind::Internal,
                "the lock handle is not a file",
            )),
        }
    }
}

impl Drop for MemHandle {
    fn drop(&mut self) {
        match &self.kind {
            Kind::Lock(locked) => locked.store(false, Ordering::Release),
            Kind::Reader(_, open) => {
                open.fetch_sub(1, Ordering::AcqRel);
            }
            Kind::Writer(_) => {}
        }
    }
}

#[derive(Default)]
struct Contents {
    chunks: Vec<Vec<u8>>,
    ends: Vec<usize>,
}

impl Contents {
    fn from_bytes(bytes: Vec<u8>) -> Contents {
        let mut contents = Contents::default();
        contents.push(bytes);
        contents
    }

    fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }

    fn push(&mut self, data: Vec<u8>) {
        if data.is_empty() {
            return;
        }
        self.ends.push(self.len() + data.len());
        self.chunks.push(data);
    }

    fn read(&self, offset: usize, len: usize) -> Vec<u8> {
        let start = offset.min(self.len());
        let end = start.saturating_add(len).min(self.len());
        let mut out = Vec::with_capacity(end - start);
        let mut index = self.ends.partition_point(|&chunk_end| chunk_end <= start);
        let mut position = start;
        while position < end {
            let chunk_start = if index == 0 { 0 } else { self.ends[index - 1] };
            let chunk = &self.chunks[index];
            let from = position - chunk_start;
            let to = (end - chunk_start).min(chunk.len());
            out.extend_from_slice(&chunk[from..to]);
            position = chunk_start + to;
            index += 1;
        }
        out
    }

    fn into_bytes(mut self) -> Vec<u8> {
        if self.chunks.len() == 1 {
            return self.chunks.pop().unwrap_or_default();
        }
        self.read(0, self.len())
    }
}

/// Files that live in memory only, owned by the database that runs on them.
#[derive(Default)]
pub struct MemFiles {
    files: HashMap<FileId, Contents>,
    lost: Vec<(FileId, Vec<u8>)>,
    locked: Arc<AtomicBool>,
    open: Arc<AtomicUsize>,
}

impl std::fmt::Debug for MemFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemFiles")
            .field("files", &self.files.len())
            .field("locked", &self.locked.load(Ordering::Acquire))
            .finish_non_exhaustive()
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

    /// Creates files holding `files`.
    #[must_use]
    pub fn from_files(files: HashMap<FileId, Vec<u8>>) -> MemFiles {
        MemFiles {
            files: files
                .into_iter()
                .map(|(file, bytes)| (file, Contents::from_bytes(bytes)))
                .collect(),
            ..MemFiles::default()
        }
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
        crate::files::sync_dir(dir);
        Ok(())
    }

    /// Reads the database stored under `prefix` in the zip archive `bytes`, such as `"db/"` in a
    /// Minecraft `.mcworld`; an empty prefix means the archive root. Only files directly in that
    /// directory are read.
    ///
    /// ```ignore
    /// let files = MemFiles::from_zip(include_bytes!("world.mcworld"), "db/")?;
    /// let db = Db::open_with(files, Options::default()).await?;
    /// ```
    ///
    /// # Errors
    ///
    /// Fails with `Corruption` if `bytes` is not a readable zip archive.
    #[cfg(feature = "zip")]
    pub fn from_zip(bytes: &[u8], prefix: &str) -> Result<MemFiles> {
        use std::io::Read;
        let corrupt = |e: zip::result::ZipError| {
            Error::new(ErrorKind::Corruption, &format!("bad zip archive: {e}"))
        };
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).map_err(corrupt)?;
        let mut entries = Vec::new();
        for index in 0..archive.len() {
            let mut entry = archive.by_index(index).map_err(corrupt)?;
            if !entry.is_file() {
                continue;
            }
            let full = entry.name().map_err(corrupt)?.into_owned();
            let Some(name) = full.strip_prefix(prefix) else {
                continue;
            };
            if name.contains('/') {
                continue;
            }
            let mut contents = Vec::new();
            entry.read_to_end(&mut contents)?;
            entries.push((name.to_owned(), contents));
        }
        MemFiles::from_named(entries)
    }

    /// Returns a copy of every file.
    #[must_use]
    pub fn files(&self) -> HashMap<FileId, Vec<u8>> {
        self.files
            .iter()
            .map(|(file, contents)| (*file, contents.read(0, contents.len())))
            .collect()
    }

    /// Returns the files that were archived instead of deleted, with their former names.
    #[must_use]
    pub fn archived(&self) -> &[(FileId, Vec<u8>)] {
        &self.lost
    }

    /// Returns how many files are open for reading.
    #[must_use]
    pub fn open_handles(&self) -> usize {
        self.open.load(Ordering::Acquire)
    }
}

impl Files for MemFiles {
    type Handle = MemHandle;

    fn lock(&mut self) -> Result<MemHandle> {
        if self.locked.swap(true, Ordering::AcqRel) {
            return Err(Error::new(ErrorKind::Locked, "the database is locked"));
        }
        Ok(MemHandle {
            kind: Kind::Lock(self.locked.clone()),
        })
    }

    fn list(&self) -> Result<Vec<FileId>> {
        Ok(self.files.keys().copied().collect())
    }

    fn open(&mut self, file: FileId) -> Result<MemHandle> {
        if !self.files.contains_key(&file) {
            return Err(missing(file));
        }
        self.open.fetch_add(1, Ordering::AcqRel);
        Ok(MemHandle {
            kind: Kind::Reader(file, self.open.clone()),
        })
    }

    fn create(&mut self, file: FileId) -> Result<MemHandle> {
        self.files.insert(file, Contents::default());
        Ok(MemHandle {
            kind: Kind::Writer(file),
        })
    }

    fn open_append(&mut self, file: FileId) -> Result<MemHandle> {
        if !self.files.contains_key(&file) {
            return Err(missing(file));
        }
        Ok(MemHandle {
            kind: Kind::Writer(file),
        })
    }

    fn read_all(&self, file: FileId) -> Result<Vec<u8>> {
        self.files
            .get(&file)
            .map(|contents| contents.read(0, contents.len()))
            .ok_or_else(|| missing(file))
    }

    fn read(&self, handle: &MemHandle, offset: u64, len: usize) -> Result<Vec<u8>> {
        let file = handle.file()?;
        let contents = self.files.get(&file).ok_or_else(|| missing(file))?;
        Ok(contents.read(usize::try_from(offset).unwrap_or(usize::MAX), len))
    }

    fn append(&mut self, handle: &MemHandle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let file = handle.file()?;
        self.files
            .get_mut(&file)
            .ok_or_else(|| missing(file))?
            .push(data);
        Ok(None)
    }

    fn sync(&self, handle: &MemHandle) -> Result<()> {
        handle.file().map(drop)
    }

    fn rename(&mut self, from: FileId, to: FileId) -> Result<()> {
        let data = self.files.remove(&from).ok_or_else(|| missing(from))?;
        self.files.insert(to, data);
        Ok(())
    }

    fn remove(&mut self, file: FileId) -> Result<()> {
        self.files
            .remove(&file)
            .map(drop)
            .ok_or_else(|| missing(file))
    }

    fn archive(&mut self, file: FileId) -> Result<()> {
        let data = self.files.remove(&file).ok_or_else(|| missing(file))?;
        self.lost.push((file, data.into_bytes()));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use leveldb::FileNum;

    #[test]
    fn test_mem_files_append_read_and_rename() {
        let mut files = MemFiles::new();
        let name = FileId::Log(FileNum::new(3).unwrap());
        let handle = files.create(name).unwrap();
        files.append(&handle, "hello ".as_bytes().to_vec()).unwrap();
        files.append(&handle, "world".as_bytes().to_vec()).unwrap();
        assert_eq!(files.read(&handle, 6, 100).unwrap(), b"world".to_vec());
        assert_eq!(files.read(&handle, 3, 5).unwrap(), b"lo wo");
        assert_eq!(files.read(&handle, 99, 5).unwrap(), b"");
        files.rename(name, FileId::Current).unwrap();
        assert_eq!(files.read_all(FileId::Current).unwrap(), b"hello world");
        assert!(files.read_all(name).is_err());
    }

    #[test]
    fn test_mem_files_read_spans_three_chunks() {
        let mut files = MemFiles::new();
        let name = FileId::Log(FileNum::new(4).unwrap());
        let handle = files.create(name).unwrap();
        files.append(&handle, "abcd".as_bytes().to_vec()).unwrap();
        files.append(&handle, Vec::new()).unwrap();
        files.append(&handle, "efg".as_bytes().to_vec()).unwrap();
        files.append(&handle, "hijk".as_bytes().to_vec()).unwrap();
        assert_eq!(files.read(&handle, 2, 7).unwrap(), b"cdefghi");
        assert_eq!(files.read(&handle, 4, 3).unwrap(), b"efg");
        assert_eq!(files.read(&handle, 0, 100).unwrap(), b"abcdefghijk");
        files.archive(name).unwrap();
        assert_eq!(files.archived()[0].1, b"abcdefghijk");
    }

    #[test]
    fn test_mem_files_lock_is_exclusive_until_the_handle_drops() {
        let mut files = MemFiles::new();
        let lock = files.lock().unwrap();
        assert!(files.lock().is_err());
        drop(lock);
        files.lock().unwrap();
    }

    #[test]
    fn test_mem_files_count_open_read_handles() {
        let mut files = MemFiles::new();
        let name = FileId::Table(FileNum::new(5).unwrap());
        let writer = files.create(name).unwrap();
        files.append(&writer, "abc".as_bytes().to_vec()).unwrap();
        let handle = files.open(name).unwrap();
        assert_eq!(files.open_handles(), 1);
        drop(handle);
        assert_eq!(files.open_handles(), 0);
        assert!(files.open(FileId::Table(FileNum::new(6).unwrap())).is_err());
    }
}
