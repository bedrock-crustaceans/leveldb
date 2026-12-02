use crate::files::{Files, StdFiles};
use leveldb::engine::{FileId, IoDone, IoRequest, IoResult};
use leveldb::{
    Destroy, Error, ErrorKind, Maintenance, MaintenanceInput, MaintenanceOutput, Options, Repair,
    Result,
};

use rustc_hash::FxHashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;

struct Inline<F: Files> {
    files: F,
    readers: FxHashMap<FileId, F::Handle>,
    writers: FxHashMap<FileId, F::Handle>,
    lock: Option<F::Handle>,
}

fn unheld(file: FileId) -> Error {
    Error::new(ErrorKind::Internal, &format!("{file:?} has no handle"))
}

impl<F: Files> Inline<F> {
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
                self.files.sync(handle).map(|()| IoDone::Done)
            }
            IoRequest::Rename { from, to } => self.files.rename(from, to).map(|()| IoDone::Done),
            IoRequest::Remove(file) => self.files.remove(file).map(|()| IoDone::Done),
            IoRequest::Archive(file) => self.files.archive(file).map(|()| IoDone::Done),
        }
    }
}

fn run(files: impl Files, mut machine: impl Maintenance) -> Result<()> {
    let mut inline = Inline {
        files,
        readers: FxHashMap::default(),
        writers: FxHashMap::default(),
        lock: None,
    };
    loop {
        match machine.poll() {
            Some(MaintenanceOutput::Io(id, request)) => {
                let result = catch_unwind(AssertUnwindSafe(|| inline.execute(request)))
                    .unwrap_or_else(|_| {
                        Err(Error::new(ErrorKind::Internal, "a file operation panicked"))
                    });
                machine.handle(MaintenanceInput::Completed(id, result));
            }
            Some(MaintenanceOutput::Working) => {}
            Some(MaintenanceOutput::Finished(result)) => return result,
            None => return Err(Error::new(ErrorKind::Corruption, "the maintenance stalled")),
        }
    }
}

async fn run_blocking(files: impl Files, machine: impl Maintenance + Send + 'static) -> Result<()> {
    tokio::task::spawn_blocking(move || run(files, machine))
        .await
        .unwrap_or_else(|_| Err(Error::new(ErrorKind::Internal, "the maintenance panicked")))
}

/// Repairs the database in the directory `path`, recovering as much data as possible. The whole
/// repair runs on tokio's blocking pool.
///
/// # Errors
///
/// Fails as [`repair_with`] does.
pub async fn repair(path: impl AsRef<Path>, options: Options) -> Result<()> {
    repair_with(StdFiles::new(path.as_ref()), options).await
}

/// Like [`repair`], on `files`: it drives a [`Repair`] machine, carrying out its requests with
/// `files`.
///
/// # Errors
///
/// Fails with `InvalidArgument` if `options` names a compressor missing from its
/// `compressor_list`, with the error of listing, reading or archiving the files or of writing
/// and installing the new MANIFEST. Logs and tables that fail with `Corruption` are skipped or
/// archived rather than failing the repair.
pub async fn repair_with(files: impl Files, options: Options) -> Result<()> {
    run_blocking(files, Repair::new(options)?).await
}

/// Deletes the database in the directory `path`, and the directory too if nothing else is in it.
/// The whole deletion runs on tokio's blocking pool.
///
/// # Errors
///
/// Fails as [`destroy_with`] does.
pub async fn destroy(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref().to_path_buf();
    if !path.exists() {
        return Ok(());
    }
    destroy_with(StdFiles::new(path.clone())).await?;
    let _ = tokio::task::spawn_blocking(move || {
        let _ = std::fs::remove_file(path.join("LOG.old"));
        let _ = std::fs::remove_dir(path);
    })
    .await;
    Ok(())
}

/// Like [`destroy`], on `files`: it drives a [`Destroy`] machine, carrying out its requests with
/// `files`.
///
/// # Errors
///
/// Fails with the lock error if the database is open, and otherwise with the first error of
/// deleting a file.
pub async fn destroy_with(files: impl Files) -> Result<()> {
    run_blocking(files, Destroy::new()).await
}
