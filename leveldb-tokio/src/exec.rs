use crate::files::Files;
use leveldb::engine::{FileId, IoDone, IoId, IoRequest, IoResult};
use leveldb::{Error, ErrorKind, Result};

use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use tokio::task::{Id, JoinSet};

enum Gained<H> {
    Nothing,
    Reader(FileId, Arc<H>),
    Writer(FileId, Arc<H>),
    Lock(H),
}

struct Finished<H> {
    id: IoId,
    result: IoResult,
    gained: Gained<H>,
}

type Outcome<H> = (IoResult, Gained<H>);

fn plain<H, T>(result: Result<T>, done: impl FnOnce(T) -> IoDone) -> Outcome<H> {
    (result.map(done), Gained::Nothing)
}

fn appended<H>(result: Result<Option<Vec<u8>>>) -> Outcome<H> {
    plain(result, |data| match data {
        Some(data) => IoDone::Appended(data),
        None => IoDone::Done,
    })
}

fn lone<H>(result: Result<()>) -> Outcome<H> {
    (result.map(|()| IoDone::Done), Gained::Nothing)
}

pub(crate) struct Executor<F: Files> {
    files: Arc<F>,
    readers: FxHashMap<FileId, Arc<F::Handle>>,
    writers: FxHashMap<FileId, Arc<F::Handle>>,
    lock: Option<F::Handle>,
    running: JoinSet<Finished<F::Handle>>,
    tasks: FxHashMap<Id, IoId>,
    ready: VecDeque<(IoId, IoResult)>,
}

impl<F: Files> Executor<F> {
    pub(crate) fn new(files: F) -> Executor<F> {
        Executor {
            files: Arc::new(files),
            readers: FxHashMap::default(),
            writers: FxHashMap::default(),
            lock: None,
            running: JoinSet::new(),
            tasks: FxHashMap::default(),
            ready: VecDeque::new(),
        }
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.ready.is_empty() && self.running.is_empty()
    }

    fn inline(&mut self, id: IoId) {
        self.ready.push_back((id, Ok(IoDone::Done)));
    }

    fn reject(&mut self, id: IoId, file: FileId) {
        self.ready.push_back((id, Err(unheld(file))));
    }

    fn spawn(&mut self, id: IoId, work: impl FnOnce(&F) -> Outcome<F::Handle> + Send + 'static) {
        let files = self.files.clone();
        let task = self.running.spawn_blocking(move || {
            let (result, gained) =
                catch_unwind(AssertUnwindSafe(|| work(&files))).unwrap_or_else(|_| {
                    let panicked = Error::new(ErrorKind::Internal, "a file operation panicked");
                    (Err(panicked), Gained::Nothing)
                });
            Finished { id, result, gained }
        });
        self.tasks.insert(task.id(), id);
    }

    pub(crate) fn submit(&mut self, id: IoId, request: IoRequest) {
        match request {
            IoRequest::Unlock => {
                self.lock = None;
                self.inline(id);
            }
            IoRequest::Close(file) => {
                let reader = self.readers.remove(&file);
                let writer = self.writers.remove(&file);
                if reader.is_some() || writer.is_some() {
                    self.inline(id);
                } else {
                    self.reject(id, file);
                }
            }
            IoRequest::Lock => self.spawn(id, |files| match files.lock() {
                Ok(handle) => (Ok(IoDone::Done), Gained::Lock(handle)),
                Err(e) => (Err(e), Gained::Nothing),
            }),
            IoRequest::List => self.spawn(id, |files| plain(files.list(), IoDone::Listing)),
            IoRequest::Open(file) => self.spawn(id, move |files| match files.open(file) {
                Ok(handle) => (Ok(IoDone::Done), Gained::Reader(file, Arc::new(handle))),
                Err(e) => (Err(e), Gained::Nothing),
            }),
            IoRequest::ReadAll(file) => {
                self.spawn(id, move |files| plain(files.read_all(file), IoDone::Data));
            }
            IoRequest::OpenAppend(file) => {
                self.spawn(id, move |files| match files.open_append(file) {
                    Ok(handle) => (Ok(IoDone::Done), Gained::Writer(file, Arc::new(handle))),
                    Err(e) => (Err(e), Gained::Nothing),
                });
            }
            IoRequest::Read { file, offset, len } => match self.readers.get(&file).cloned() {
                Some(handle) => self.spawn(id, move |files| {
                    plain(files.read(&handle, offset, len), IoDone::Data)
                }),
                None => self.reject(id, file),
            },
            IoRequest::Create(file) => {
                self.spawn(id, move |files| match files.create(file) {
                    Ok(handle) => (Ok(IoDone::Done), Gained::Writer(file, Arc::new(handle))),
                    Err(e) => (Err(e), Gained::Nothing),
                });
            }
            IoRequest::Append(file, data) => match self.writers.get(&file).cloned() {
                Some(handle) => self.spawn(id, move |files| appended(files.append(&handle, data))),
                None => self.reject(id, file),
            },
            IoRequest::Sync(file) => match self.writers.get(&file).cloned() {
                Some(handle) => self.spawn(id, move |files| lone(files.sync(&handle))),
                None => self.reject(id, file),
            },
            IoRequest::Rename { from, to } => {
                self.spawn(id, move |files| lone(files.rename(from, to)));
            }
            IoRequest::Remove(file) => {
                self.spawn(id, move |files| lone(files.remove(file)));
            }
            IoRequest::Archive(file) => {
                self.spawn(id, move |files| lone(files.archive(file)));
            }
        }
    }

    fn absorb(&mut self, gained: Gained<F::Handle>) {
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

    pub(crate) async fn next(&mut self) -> Option<(IoId, IoResult)> {
        if let Some(done) = self.ready.pop_front() {
            return Some(done);
        }
        loop {
            match self.running.join_next_with_id().await? {
                Ok((task, finished)) => {
                    self.tasks.remove(&task);
                    self.absorb(finished.gained);
                    return Some((finished.id, finished.result));
                }
                Err(e) => {
                    let Some(id) = self.tasks.remove(&e.id()) else {
                        continue;
                    };
                    let lost = Error::new(ErrorKind::Internal, "a file operation was lost");
                    return Some((id, Err(lost)));
                }
            }
        }
    }
}

fn unheld(file: FileId) -> Error {
    Error::new(ErrorKind::Internal, &format!("{file:?} has no handle"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mem::MemFiles;
    use std::sync::mpsc;

    #[test]
    fn test_a_lost_file_operation_completes_with_an_error_instead_of_vanishing() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (unblock, gate) = mpsc::channel::<()>();
            let sleeper = tokio::task::spawn_blocking(move || gate.recv());
            let mut exec = Executor::new(MemFiles::new());
            exec.submit(IoId(7), IoRequest::List);
            exec.running.abort_all();
            unblock.send(()).unwrap();
            sleeper.await.unwrap().unwrap();
            let (id, result) = exec.next().await.unwrap();
            assert_eq!(id, IoId(7));
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Internal);
            assert!(exec.next().await.is_none());
            assert!(exec.is_idle());
        });
    }
}
