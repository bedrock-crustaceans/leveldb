use crate::files::Files;
use leveldb::engine::{FileId, IoDone, IoRequest, IoResult};
use leveldb::{Error, ErrorKind, Result};

use rustc_hash::FxHashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// A handle a finished operation produced, to be put into the table with [`Handles::absorb`].
#[derive(Debug)]
pub enum Gained<H, L> {
    /// The operation opened nothing.
    Nothing,
    /// A file opened for reading.
    Reader(FileId, Arc<H>),
    /// A file opened for writing.
    Writer(FileId, Arc<H>),
    /// The database lock.
    Lock(L),
}

#[derive(Debug)]
enum Step<H> {
    Lock,
    List,
    Open(FileId),
    ReadAll(FileId),
    OpenAppend(FileId),
    Read {
        handle: Arc<H>,
        offset: u64,
        len: usize,
    },
    Create(FileId),
    Append {
        handle: Arc<H>,
        data: Vec<u8>,
    },
    Sync(Arc<H>),
    Rename {
        from: FileId,
        to: FileId,
    },
    Remove(FileId),
    Archive(FileId),
    SyncDir,
}

/// One file operation with the handle it needs, detached from the table so it can run on another
/// thread.
#[derive(Debug)]
pub struct Work<H>(Step<H>);

/// What [`Handles::prepare`] makes of a request: an answer that needs no file operation, or the
/// operation to run.
#[derive(Debug)]
pub enum Prepared<H> {
    /// The result, with no file operation needed.
    Answered(IoResult),
    /// The file operation to run.
    Run(Work<H>),
}

fn unheld(file: FileId) -> Error {
    Error::new(ErrorKind::Internal, format!("{file:?} has no handle"))
}

fn opened<T, H, L>(
    result: Result<T>,
    gain: impl FnOnce(T) -> Gained<H, L>,
) -> (IoResult, Gained<H, L>) {
    match result {
        Ok(handle) => (Ok(IoDone::Done), gain(handle)),
        Err(e) => (Err(e), Gained::Nothing),
    }
}

fn plain<H, L, T>(result: Result<T>, done: impl FnOnce(T) -> IoDone) -> (IoResult, Gained<H, L>) {
    (result.map(done), Gained::Nothing)
}

impl<H> Work<H> {
    /// Carries out the operation on `files`.
    pub fn run<F: Files<Handle = H>>(self, files: &F) -> (IoResult, Gained<H, F::Lock>) {
        match self.0 {
            Step::Lock => opened(files.lock(), Gained::Lock),
            Step::List => plain(files.list(), IoDone::Listing),
            Step::Open(file) => opened(files.open(file), |h| Gained::Reader(file, Arc::new(h))),
            Step::ReadAll(file) => plain(files.read_all(file), IoDone::Data),
            Step::OpenAppend(file) => opened(files.open_append(file), |h| {
                Gained::Writer(file, Arc::new(h))
            }),
            Step::Read {
                handle,
                offset,
                len,
            } => plain(files.read(&handle, offset, len), IoDone::Data),
            Step::Create(file) => opened(files.create(file), |h| Gained::Writer(file, Arc::new(h))),
            Step::Append { handle, data } => {
                plain(files.append(&handle, data), |data| match data {
                    Some(data) => IoDone::Appended(data),
                    None => IoDone::Done,
                })
            }
            Step::Sync(handle) => plain(files.sync(&handle), |()| IoDone::Done),
            Step::Rename { from, to } => plain(files.rename(from, to), |()| IoDone::Done),
            Step::Remove(file) => plain(files.remove(file), |()| IoDone::Done),
            Step::Archive(file) => plain(files.archive(file), |()| IoDone::Done),
            Step::SyncDir => plain(files.sync_dir(), |()| IoDone::Done),
        }
    }

    /// Like [`run`](Work::run), and a panic in the file operation fails it with
    /// [`ErrorKind::Internal`] instead of unwinding into the caller.
    pub fn run_caught<F: Files<Handle = H>>(self, files: &F) -> (IoResult, Gained<H, F::Lock>) {
        catch_unwind(AssertUnwindSafe(|| self.run(files))).unwrap_or_else(|_| {
            let panicked = Error::new(ErrorKind::Internal, "a file operation panicked");
            (Err(panicked), Gained::Nothing)
        })
    }
}

/// The handles a database holds open: the readers and writers by file, and the lock.
///
/// A host either calls [`execute`](Handles::execute) to run a request on the calling thread, or
/// calls [`prepare`](Handles::prepare), runs the [`Work`] elsewhere and passes the handle it
/// gained to [`absorb`](Handles::absorb). A request for a file that is not open fails.
#[derive(Debug)]
pub struct Handles<H, L> {
    readers: FxHashMap<FileId, Arc<H>>,
    writers: FxHashMap<FileId, Arc<H>>,
    lock: Option<L>,
}

impl<H, L> Default for Handles<H, L> {
    fn default() -> Handles<H, L> {
        Handles {
            readers: FxHashMap::default(),
            writers: FxHashMap::default(),
            lock: None,
        }
    }
}

impl<H, L> Handles<H, L> {
    /// Creates a table holding nothing.
    #[must_use]
    pub fn new() -> Handles<H, L> {
        Handles::default()
    }

    /// Answers `request` if it only touches the table, and otherwise returns the operation to run.
    /// `Unlock` and `Close` drop their handles right away.
    pub fn prepare(&mut self, request: IoRequest) -> Prepared<H> {
        let step = match request {
            IoRequest::Unlock => {
                self.lock = None;
                return Prepared::Answered(Ok(IoDone::Done));
            }
            IoRequest::Close(file) => {
                let reader = self.readers.remove(&file);
                let writer = self.writers.remove(&file);
                return Prepared::Answered(if reader.is_some() || writer.is_some() {
                    Ok(IoDone::Done)
                } else {
                    Err(unheld(file))
                });
            }
            IoRequest::Lock => Step::Lock,
            IoRequest::List => Step::List,
            IoRequest::Open(file) => Step::Open(file),
            IoRequest::OpenAppend(file) => Step::OpenAppend(file),
            IoRequest::ReadAll(file) => Step::ReadAll(file),
            IoRequest::Create(file) => Step::Create(file),
            IoRequest::Rename { from, to } => Step::Rename { from, to },
            IoRequest::Remove(file) => Step::Remove(file),
            IoRequest::Archive(file) => Step::Archive(file),
            IoRequest::SyncDir => Step::SyncDir,
            IoRequest::Read { file, offset, len } => match self.readers.get(&file) {
                Some(handle) => Step::Read {
                    handle: handle.clone(),
                    offset,
                    len,
                },
                None => return Prepared::Answered(Err(unheld(file))),
            },
            IoRequest::Append(file, data) => match self.writers.get(&file) {
                Some(handle) => Step::Append {
                    handle: handle.clone(),
                    data,
                },
                None => return Prepared::Answered(Err(unheld(file))),
            },
            IoRequest::Sync(file) => match self.writers.get(&file) {
                Some(handle) => Step::Sync(handle.clone()),
                None => return Prepared::Answered(Err(unheld(file))),
            },
        };
        Prepared::Run(Work(step))
    }

    /// Keeps the handle a finished operation produced.
    pub fn absorb(&mut self, gained: Gained<H, L>) {
        match gained {
            Gained::Nothing => {}
            Gained::Reader(file, handle) => {
                self.readers.insert(file, handle);
            }
            Gained::Writer(file, handle) => {
                self.writers.insert(file, handle);
            }
            Gained::Lock(handle) => self.lock = Some(handle),
        }
    }

    /// Answers `request` from the table, or runs it on `files` right away when `inline` and
    /// absorbs the handle it gained, or hands back the [`Work`] to run elsewhere. A panic in an
    /// inline file operation fails the request with [`ErrorKind::Internal`].
    pub fn dispatch<F: Files<Handle = H, Lock = L>>(
        &mut self,
        files: &F,
        request: IoRequest,
        inline: bool,
    ) -> Dispatched<H> {
        match self.prepare(request) {
            Prepared::Answered(result) => Dispatched::Done(result),
            Prepared::Run(work) if inline => Dispatched::Done(self.finish(files, work)),
            Prepared::Run(work) => Dispatched::Deferred(work),
        }
    }

    fn finish<F: Files<Handle = H, Lock = L>>(&mut self, files: &F, work: Work<H>) -> IoResult {
        let (result, gained) = work.run_caught(files);
        self.absorb(gained);
        result
    }

    /// Carries out `request` on `files` and returns its result. A panic in `files` fails the
    /// request with `Internal` instead of unwinding.
    ///
    /// # Errors
    ///
    /// Fails with the error of the file operation, and with `Internal` if the request names a
    /// file without the handle it needs.
    pub fn execute<F: Files<Handle = H, Lock = L>>(
        &mut self,
        files: &F,
        request: IoRequest,
    ) -> IoResult {
        match self.dispatch(files, request, true) {
            Dispatched::Done(result) => result,
            Dispatched::Deferred(work) => self.finish(files, work),
        }
    }
}

/// What [`Handles::dispatch`] did with a request.
#[derive(Debug)]
pub enum Dispatched<H> {
    /// The request is answered.
    Done(IoResult),
    /// The request needs this file operation, to run on any thread; pass the [`Gained`] handle to
    /// [`Handles::absorb`] afterwards.
    Deferred(Work<H>),
}

#[cfg(test)]
pub(crate) struct Panicking;

#[cfg(test)]
impl Files for Panicking {
    type Handle = u8;
    type Lock = u8;

    fn lock(&self) -> Result<u8> {
        panic!("lock")
    }
    fn list(&self) -> Result<Vec<FileId>> {
        panic!("list")
    }
    fn open(&self, _: FileId) -> Result<u8> {
        panic!("open")
    }
    fn read_all(&self, _: FileId) -> Result<leveldb::engine::Bytes> {
        panic!("read_all")
    }
    fn open_append(&self, _: FileId) -> Result<u8> {
        panic!("open_append")
    }
    fn read(&self, _: &u8, _: u64, _: usize) -> Result<leveldb::engine::Bytes> {
        panic!("read")
    }
    fn create(&self, _: FileId) -> Result<u8> {
        panic!("create")
    }
    fn append(&self, _: &u8, _: Vec<u8>) -> Result<Option<Vec<u8>>> {
        panic!("append")
    }
    fn sync(&self, _: &u8) -> Result<()> {
        panic!("sync")
    }
    fn rename(&self, _: FileId, _: FileId) -> Result<()> {
        panic!("rename")
    }
    fn remove(&self, _: FileId) -> Result<()> {
        panic!("remove")
    }
    fn archive(&self, _: FileId) -> Result<()> {
        panic!("archive")
    }
    fn sync_dir(&self) -> Result<()> {
        panic!("sync_dir")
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
    fn operations_on_a_file_without_a_handle_fail_instead_of_opening_one() {
        let files = MemFiles::new();
        let mut handles = Handles::new();
        handles.execute(&files, IoRequest::Create(table())).unwrap();
        handles.execute(&files, IoRequest::Close(table())).unwrap();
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
            assert!(handles.execute(&files, request).is_err());
        }
    }

    #[test]
    fn close_drops_a_write_handle_and_a_read_handle() {
        let files = MemFiles::new();
        let mut handles = Handles::new();
        handles.execute(&files, IoRequest::Create(table())).unwrap();
        handles
            .execute(&files, IoRequest::Append(table(), vec![1, 2]))
            .unwrap();
        handles.execute(&files, IoRequest::Close(table())).unwrap();
        handles.execute(&files, IoRequest::Open(table())).unwrap();
        assert!(handles.writers.is_empty());
        assert_eq!(handles.readers.len(), 1);
        handles.execute(&files, IoRequest::Close(table())).unwrap();
        assert!(handles.readers.is_empty());
    }

    #[test]
    fn unlock_drops_the_lock_handle_and_a_second_lock_then_succeeds() {
        let files = MemFiles::new();
        let mut handles = Handles::new();
        handles.execute(&files, IoRequest::Lock).unwrap();
        assert!(handles.execute(&files, IoRequest::Lock).is_err());
        handles.execute(&files, IoRequest::Unlock).unwrap();
        handles.execute(&files, IoRequest::Lock).unwrap();
    }

    #[test]
    fn a_panicking_files_fails_the_request_instead_of_unwinding() {
        let mut handles = Handles::new();
        let error = handles.execute(&Panicking, IoRequest::List).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
    }

    #[test]
    fn dispatch_defers_file_operations_unless_inline() {
        let files = MemFiles::new();
        let mut handles = Handles::new();
        assert!(matches!(
            handles.dispatch(&files, IoRequest::List, false),
            Dispatched::Deferred(_)
        ));
        assert!(matches!(
            handles.dispatch(&files, IoRequest::List, true),
            Dispatched::Done(Ok(_))
        ));
    }
}
