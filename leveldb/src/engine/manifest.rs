use crate::engine::core::{Core, Outbox, Waiting};
use crate::engine::io::{FileScript, IoResult, Syncs};
use crate::log::LogWriter;
use crate::options::Durability;
use crate::util::error::Result;
use crate::versions::Staged;
use crate::versions::edit::VersionEdit;
use crate::versions::filename::ParsedName;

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
        let manifest = ParsedName::Descriptor(self.versions.manifest_number());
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
mod tests {
    use crate::engine::Time;
    use crate::engine::core::{Engine, Input, OpId, Output, Request};
    use crate::engine::driver::{MemHost, call, open, opts, put};
    use crate::options::Durability;
    use crate::util::error::ErrorKind;

    fn kinds(driver: &MemHost) -> Vec<&'static str> {
        driver
            .trace
            .iter()
            .filter_map(|line| {
                if line.ends_with("SyncDir") {
                    Some("dir")
                } else if line.contains("Append(Descriptor") {
                    Some("manifest")
                } else if line.contains("to: Current") {
                    Some("current")
                } else {
                    None
                }
            })
            .collect()
    }

    #[test]
    fn test_a_durable_database_syncs_the_directory_before_naming_new_files() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        assert_eq!(kinds(&driver), ["manifest", "dir", "current", "dir"]);
        driver.trace.clear();
        call(&mut driver, &mut engine, 1, put(b"k", b"v")).unwrap();
        call(&mut driver, &mut engine, 2, Request::Flush).unwrap();
        assert_eq!(kinds(&driver), ["dir", "manifest"]);
    }

    #[test]
    fn test_without_durability_the_directory_is_never_synced() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts().durability(Durability::None));
        call(&mut driver, &mut engine, 1, put(b"k", b"v")).unwrap();
        call(&mut driver, &mut engine, 2, Request::Flush).unwrap();
        assert_eq!(driver.dir_syncs, 0);
    }

    #[test]
    fn test_a_failed_directory_sync_fails_the_open() {
        let mut driver = MemHost::new();
        driver.fail_dir_syncs = true;
        let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
        let outputs = driver.run(&mut engine);
        assert!(
            matches!(outputs.first(), Some(Output::Ready(Err(e))) if e.kind() == ErrorKind::Io),
            "{outputs:?}"
        );
    }

    #[test]
    fn test_a_failed_directory_sync_latches_the_engine() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        driver.fail_dir_syncs = true;
        call(&mut driver, &mut engine, 1, put(b"k", b"v")).unwrap();
        let flushed = call(&mut driver, &mut engine, 2, Request::Flush);
        assert_eq!(flushed.unwrap_err().kind(), ErrorKind::Io);
        assert_eq!(
            engine.failure().map(crate::util::error::Error::kind),
            Some(ErrorKind::Io)
        );
        let put = call(&mut driver, &mut engine, 3, put(b"k", b"w"));
        assert_eq!(put.unwrap_err().kind(), ErrorKind::Io);
    }

    #[test]
    fn test_a_failed_directory_sync_fails_the_first_sync_write_after_a_switch() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        driver.hold = Some(crate::engine::work::JobKind::Flush);
        engine.handle(Time::ZERO, Input::Request(OpId(2), Request::Flush));
        driver.run(&mut engine);
        assert!(!driver.held.is_empty());
        driver.fail_dir_syncs = true;
        let written = call(&mut driver, &mut engine, 3, put(b"b", b"2"));
        assert_eq!(written.unwrap_err().kind(), ErrorKind::Io);
    }
}
