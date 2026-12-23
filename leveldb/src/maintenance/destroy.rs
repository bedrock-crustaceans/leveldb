use crate::engine::io::{FileId, IoDone, IoId, IoRequest, IoResult};
use crate::util::error::{Error, ErrorKind, Result};
use rustc_hash::FxHashSet;

use std::collections::VecDeque;

use super::{Maintenance, MaintenanceInput, MaintenanceOutput, SerialIo};

enum DestroyStage {
    Locking(IoId),
    Listing(IoId),
    Removing {
        pending: FxHashSet<IoId>,
        first_error: Option<Error>,
    },
    Syncing(IoId),
    Unlocking(IoId, Result<()>),
    RemovingLock(IoId, Result<()>),
    Done,
}

/// Deletes every file of a database and leaves other files alone.
///
/// The MANIFESTs go first, `CURRENT` goes last, and the directory is synced after each step. A
/// destroy cut short by an error, a crash or power loss leaves the old database whole, a
/// `CURRENT` without its MANIFEST that fails to open, or nothing. Destroying again finishes it.
///
/// Take messages with [`poll`](Maintenance::poll), report results with
/// [`handle`](Maintenance::handle), and stop at [`MaintenanceOutput::Finished`]. Its result is
/// the lock error if the database is open, otherwise the first error from deleting a file or
/// syncing the directory.
pub struct Destroy {
    io: SerialIo,
    steps: VecDeque<Vec<FileId>>,
    stage: DestroyStage,
}

impl std::fmt::Debug for Destroy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Destroy").finish_non_exhaustive()
    }
}

impl Default for Destroy {
    fn default() -> Destroy {
        Destroy::new()
    }
}

impl Destroy {
    /// Starts destroying the database.
    #[must_use]
    pub fn new() -> Destroy {
        let mut io = SerialIo::new();
        let lock = io.issue(IoRequest::Lock);
        Destroy {
            io,
            steps: VecDeque::new(),
            stage: DestroyStage::Locking(lock),
        }
    }
}

impl Maintenance for Destroy {
    fn poll(&mut self) -> Option<MaintenanceOutput> {
        self.io.emit.out.pop_front()
    }

    fn handle(&mut self, input: MaintenanceInput) {
        let MaintenanceInput::Completed(id, result) = input;
        if !self.io.finish(id, result.is_ok()) {
            tracing::warn!("Ignored a completion for {id:?}, which is not an outstanding request");
            return;
        }
        let stage = std::mem::replace(&mut self.stage, DestroyStage::Done);
        self.stage = match stage {
            DestroyStage::Locking(lock) if lock == id => match result {
                Ok(_) => DestroyStage::Listing(self.io.issue(IoRequest::List)),
                Err(e) => {
                    self.io.finished(Err(e));
                    DestroyStage::Done
                }
            },
            DestroyStage::Listing(list) if list == id => {
                match result.and_then(IoDone::into_listing) {
                    Ok(files) => {
                        self.plan(files);
                        self.next_step()
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => self.unlock(Ok(())),
                    Err(e) => self.unlock(Err(e)),
                }
            }
            DestroyStage::Removing {
                pending,
                first_error,
            } => self.removed(id, result, pending, first_error),
            DestroyStage::Syncing(sync) if sync == id => match result {
                Ok(_) => self.next_step(),
                Err(e) => self.unlock(Err(e)),
            },
            DestroyStage::Unlocking(unlock, outcome) if unlock == id => match result {
                Ok(_) => DestroyStage::RemovingLock(
                    self.io.issue(IoRequest::Remove(FileId::Lock)),
                    outcome,
                ),
                Err(e) => {
                    self.io.finished(Err(e));
                    DestroyStage::Done
                }
            },
            DestroyStage::RemovingLock(remove, outcome) if remove == id => {
                self.io.finished(outcome);
                DestroyStage::Done
            }
            other => other,
        };
    }
}

impl Destroy {
    fn removed(
        &mut self,
        id: IoId,
        result: IoResult,
        mut pending: FxHashSet<IoId>,
        mut first_error: Option<Error>,
    ) -> DestroyStage {
        if !pending.remove(&id) {
            return DestroyStage::Removing {
                pending,
                first_error,
            };
        }
        if let Err(e) = result
            && e.kind() != ErrorKind::NotFound
        {
            first_error.get_or_insert(e);
        }
        match first_error {
            Some(e) if pending.is_empty() => self.unlock(Err(e)),
            None if pending.is_empty() => self.sync(),
            first_error => DestroyStage::Removing {
                pending,
                first_error,
            },
        }
    }

    fn plan(&mut self, files: Vec<FileId>) {
        let (mut manifests, mut current, mut others) = (Vec::new(), Vec::new(), Vec::new());
        for file in files {
            match file {
                FileId::Lock => {}
                FileId::Manifest(_) => manifests.push(file),
                FileId::Current => current.push(file),
                _ => others.push(file),
            }
        }
        self.steps = [manifests, others, current].into();
    }

    fn next_step(&mut self) -> DestroyStage {
        let Some(files) = self.steps.pop_front() else {
            return self.unlock(Ok(()));
        };
        if files.is_empty() {
            return self.sync();
        }
        let pending = files
            .into_iter()
            .map(|file| self.io.issue(IoRequest::Remove(file)))
            .collect();
        DestroyStage::Removing {
            pending,
            first_error: None,
        }
    }

    fn sync(&mut self) -> DestroyStage {
        DestroyStage::Syncing(self.io.issue(IoRequest::SyncDir))
    }

    fn unlock(&mut self, outcome: Result<()>) -> DestroyStage {
        DestroyStage::Unlocking(self.io.issue(IoRequest::Unlock), outcome)
    }
}

#[cfg(test)]
mod tests;
