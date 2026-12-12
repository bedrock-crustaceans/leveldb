use crate::engine::core::Core;
use crate::engine::io::FileId;
use crate::engine::io::{FileScript, IoResult, Syncs};
use crate::engine::outbox::{Outbox, Waiting};
use crate::log::LogWriter;
use crate::options::Durability;
use crate::util::error::Result;
use crate::versions::Staged;
use crate::versions::edit::VersionEdit;

use std::collections::VecDeque;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Committer {
    Flush,
    Compaction,
}

struct Active {
    committer: Committer,
    staged: Staged,
    write: FileScript,
}

pub(super) struct ManifestCommit {
    writer: LogWriter,
    queue: VecDeque<Committer>,
    active: Option<Active>,
}

impl ManifestCommit {
    pub(super) fn new(writer: LogWriter) -> ManifestCommit {
        ManifestCommit {
            writer,
            queue: VecDeque::new(),
            active: None,
        }
    }

    pub(super) fn is_committing(&self, committer: Committer) -> bool {
        self.active
            .as_ref()
            .is_some_and(|active| active.committer == committer)
    }
}

impl Core {
    pub(super) fn submit_manifest(&mut self, ox: &mut Outbox, committer: Committer) {
        self.commit.queue.push_back(committer);
        self.start_manifest(ox);
    }

    pub(super) fn start_manifest(&mut self, ox: &mut Outbox) {
        while self.commit.active.is_none() {
            let Some(committer) = self.commit.queue.pop_front() else {
                return;
            };
            let edit = match committer {
                Committer::Flush => Ok(self.flush_edit()),
                Committer::Compaction => self.compaction_edit(),
            };
            let edit = match edit {
                Ok(edit) => edit,
                Err(e) => {
                    self.latch_failure(ox, &e);
                    return;
                }
            };
            let Some(edit) = edit else {
                continue;
            };
            if let Err(e) = self.append_manifest(ox, committer, edit) {
                self.latch_failure(ox, &e);
            }
            return;
        }
    }

    fn append_manifest(
        &mut self,
        ox: &mut Outbox,
        committer: Committer,
        edit: VersionEdit,
    ) -> Result<()> {
        let staged = self.versions.stage(edit)?;
        self.commit.writer.add_record(staged.record());
        let spare = self.write.buffers.take();
        let bytes = self.commit.writer.swap_buffer(spare);
        let manifest = FileId::Manifest(self.versions.manifest_number());
        let durable = self.opt.durability == Durability::Full;
        let mut write = FileScript::new(manifest, bytes)
            .syncing(Syncs::at_end(durable))
            .syncing_dir_first(durable);
        if let Some(request) = write.next_request() {
            ox.issue(Waiting::Manifest, request);
        }
        self.commit.active = Some(Active {
            committer,
            staged,
            write,
        });
        Ok(())
    }

    pub(super) fn manifest_io_done(&mut self, ox: &mut Outbox, result: IoResult) {
        if let Err(e) = self.write.buffers.absorb(result) {
            self.latch_failure(ox, &e);
            return;
        }
        if self.failed.is_some() {
            return;
        }
        let Some(active) = self.commit.active.as_mut() else {
            return;
        };
        if let Some(request) = active.write.next_request() {
            ox.issue(Waiting::Manifest, request);
            return;
        }
        let Some(Active {
            committer, staged, ..
        }) = self.commit.active.take()
        else {
            return;
        };
        match committer {
            Committer::Flush => self.flush_committed(ox, staged),
            Committer::Compaction => self.compaction_committed(ox, staged),
        }
    }
}

#[cfg(test)]
mod tests;
