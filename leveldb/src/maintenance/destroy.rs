use crate::engine::io::{FileId, IoDone, IoId, IoRequest, IoResult};
use crate::util::error::{Error, ErrorKind, Result};
use rustc_hash::FxHashSet;

use super::{Maintenance, MaintenanceInput, MaintenanceOutput, SerialIo};

enum DestroyStage {
    Locking(IoId),
    Listing(IoId),
    Removing {
        pending: FxHashSet<IoId>,
        first_error: Option<Error>,
    },
    Unlocking(IoId, Result<()>),
    RemovingLock(IoId, Result<()>),
    Done,
}

/// Deletes every file of a database and leaves other files alone.
///
/// Take messages with [`poll`](Maintenance::poll), report results with
/// [`handle`](Maintenance::handle), and stop at [`MaintenanceOutput::Finished`]. Its result is
/// the lock error if the database is open, otherwise the first error from deleting a file.
pub struct Destroy {
    io: SerialIo,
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
                    Ok(files) => self.remove_all(files),
                    Err(e) if e.kind() == ErrorKind::NotFound => self.unlock(Ok(())),
                    Err(e) => self.unlock(Err(e)),
                }
            }
            DestroyStage::Removing {
                pending,
                first_error,
            } => self.removed(id, result, pending, first_error),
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
        if pending.is_empty() {
            self.unlock(first_error.map_or(Ok(()), Err))
        } else {
            DestroyStage::Removing {
                pending,
                first_error,
            }
        }
    }

    fn remove_all(&mut self, files: Vec<FileId>) -> DestroyStage {
        let mut pending = FxHashSet::default();
        for file in files {
            if file != FileId::Lock {
                pending.insert(self.io.issue(IoRequest::Remove(file)));
            }
        }
        if pending.is_empty() {
            return self.unlock(Ok(()));
        }
        DestroyStage::Removing {
            pending,
            first_error: None,
        }
    }

    fn unlock(&mut self, outcome: Result<()>) -> DestroyStage {
        DestroyStage::Unlocking(self.io.issue(IoRequest::Unlock), outcome)
    }
}

#[cfg(test)]
mod tests;
