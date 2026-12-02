use crate::files::Files;
use leveldb::engine::{FileId, IoDone, IoRequest, IoResult};
use leveldb::{Error, ErrorKind};

use rustc_hash::FxHashMap;

pub(crate) trait Execute: Send + Sync {
    fn execute(&mut self, request: IoRequest) -> IoResult;
}

pub(crate) struct Executor<F: Files> {
    files: F,
    readers: FxHashMap<FileId, F::Handle>,
    writers: FxHashMap<FileId, F::Handle>,
    lock: Option<F::Handle>,
}

impl<F: Files> Executor<F> {
    pub(crate) fn new(files: F) -> Executor<F> {
        Executor {
            files,
            readers: FxHashMap::default(),
            writers: FxHashMap::default(),
            lock: None,
        }
    }
}

fn unheld(file: FileId) -> Error {
    Error::new(ErrorKind::Internal, &format!("{file:?} has no handle"))
}

impl<F: Files> Execute for Executor<F> {
    fn execute(&mut self, request: IoRequest) -> IoResult {
        match request {
            IoRequest::Lock => {
                self.lock = Some(self.files.lock()?);
                Ok(IoDone::Done)
            }
            IoRequest::Unlock => {
                self.lock = None;
                Ok(IoDone::Done)
            }
            IoRequest::List => self.files.list().map(IoDone::Listing),
            IoRequest::Open(file) => {
                let handle = self.files.open(file)?;
                self.readers.insert(file, handle);
                Ok(IoDone::Done)
            }
            IoRequest::OpenAppend(file) => {
                let handle = self.files.open_append(file)?;
                self.writers.insert(file, handle);
                Ok(IoDone::Done)
            }
            IoRequest::Close(file) => {
                let reader = self.readers.remove(&file);
                let writer = self.writers.remove(&file);
                if reader.is_some() || writer.is_some() {
                    Ok(IoDone::Done)
                } else {
                    Err(unheld(file))
                }
            }
            IoRequest::ReadAll(file) => self.files.read_all(file).map(IoDone::Data),
            IoRequest::Read { file, offset, len } => {
                let handle = self.readers.get(&file).ok_or_else(|| unheld(file))?;
                self.files.read(handle, offset, len).map(IoDone::Data)
            }
            IoRequest::Create(file) => {
                let handle = self.files.create(file)?;
                self.writers.insert(file, handle);
                Ok(IoDone::Done)
            }
            IoRequest::Append(file, data) => {
                let handle = self.writers.get(&file).ok_or_else(|| unheld(file))?;
                Ok(match self.files.append(handle, data)? {
                    Some(data) => IoDone::Appended(data),
                    None => IoDone::Done,
                })
            }
            IoRequest::Sync(file) => {
                let handle = self.writers.get(&file).ok_or_else(|| unheld(file))?;
                self.files.sync(handle)?;
                Ok(IoDone::Done)
            }
            IoRequest::Rename { from, to } => {
                self.files.rename(from, to)?;
                Ok(IoDone::Done)
            }
            IoRequest::Remove(file) => {
                self.files.remove(file)?;
                Ok(IoDone::Done)
            }
            IoRequest::Archive(file) => {
                self.files.archive(file)?;
                Ok(IoDone::Done)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mem::MemFiles;
    use leveldb::FileNum;

    fn table() -> FileId {
        FileId::Table(FileNum::new(5).unwrap())
    }

    #[test]
    fn test_operations_on_a_file_without_a_handle_fail_instead_of_opening_one() {
        let mut executor = Executor::new(MemFiles::new());
        executor.execute(IoRequest::Create(table())).unwrap();
        executor.execute(IoRequest::Close(table())).unwrap();
        for request in [
            IoRequest::Append(table(), vec![1]),
            IoRequest::Sync(table()),
            IoRequest::Read {
                file: table(),
                offset: 0,
                len: 1,
            },
            IoRequest::Close(table()),
        ] {
            assert!(executor.execute(request).is_err());
        }
    }

    #[test]
    fn test_close_drops_a_write_handle_and_a_read_handle() {
        let mut executor = Executor::new(MemFiles::new());
        executor.execute(IoRequest::Create(table())).unwrap();
        executor
            .execute(IoRequest::Append(table(), vec![1, 2]))
            .unwrap();
        executor.execute(IoRequest::Close(table())).unwrap();
        executor.execute(IoRequest::Open(table())).unwrap();
        assert!(executor.writers.is_empty());
        assert_eq!(executor.readers.len(), 1);
        executor.execute(IoRequest::Close(table())).unwrap();
        assert!(executor.readers.is_empty());
    }
}
