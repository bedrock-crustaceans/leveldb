use crate::options::{Durability, Options};
use crate::util::types::FileNum;

use super::{Chunks, FileId, IoRequest};
use std::collections::VecDeque;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Syncs {
    Never,
    AtEnd,
    EachChunk,
}

impl Syncs {
    pub(crate) fn at_end(durable: bool) -> Syncs {
        if durable { Syncs::AtEnd } else { Syncs::Never }
    }

    pub(crate) fn of_table(opt: &Options) -> Syncs {
        match (opt.durability, opt.sync_each_chunk) {
            (Durability::None, _) => Syncs::Never,
            (Durability::Full, false) => Syncs::AtEnd,
            (Durability::Full, true) => Syncs::EachChunk,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Handle {
    Create,
    OpenAppend,
    Opening,
    Open,
    Held,
    Closed,
}

pub(crate) struct FileScript {
    file: FileId,
    handle: Handle,
    chunks: VecDeque<Vec<u8>>,
    syncs: Syncs,
    sync_due: bool,
    close: bool,
    head: VecDeque<IoRequest>,
    tail: VecDeque<IoRequest>,
}

impl FileScript {
    pub(crate) fn new(file: FileId, bytes: impl Into<Chunks>) -> FileScript {
        FileScript {
            file,
            handle: Handle::Held,
            chunks: bytes.into().parts.into(),
            syncs: Syncs::Never,
            sync_due: false,
            close: false,
            head: VecDeque::new(),
            tail: VecDeque::new(),
        }
    }

    pub(crate) fn sync_existing(file: FileId) -> FileScript {
        FileScript {
            sync_due: true,
            ..FileScript::new(file, Vec::new())
        }
        .appending()
        .closing()
    }

    pub(crate) fn table(number: FileNum, bytes: impl Into<Chunks>, opt: &Options) -> FileScript {
        FileScript::new(FileId::Table(number), bytes)
            .creating()
            .syncing(Syncs::of_table(opt))
            .closing()
    }

    pub(crate) fn current(manifest: FileNum, durable: bool) -> FileScript {
        let temp = FileId::Temp(manifest);
        let script = FileScript::new(
            temp,
            format!(
                "MANIFEST-{manifest:06}
"
            )
            .into_bytes(),
        )
        .creating()
        .syncing(Syncs::at_end(durable))
        .closing()
        .then(IoRequest::Rename {
            from: temp,
            to: FileId::Current,
        });
        if durable {
            script
                .preceded_by(IoRequest::SyncDir)
                .then(IoRequest::SyncDir)
        } else {
            script
        }
    }

    pub(crate) fn preceded_by(mut self, request: IoRequest) -> FileScript {
        self.head.push_back(request);
        self
    }

    pub(crate) fn syncing_dir_first(self, durable: bool) -> FileScript {
        if durable {
            self.preceded_by(IoRequest::SyncDir)
        } else {
            self
        }
    }

    pub(crate) fn creating(mut self) -> FileScript {
        self.handle = Handle::Create;
        self
    }

    pub(crate) fn appending(mut self) -> FileScript {
        self.handle = Handle::OpenAppend;
        self
    }

    pub(crate) fn syncing(mut self, syncs: Syncs) -> FileScript {
        self.syncs = syncs;
        self
    }

    pub(crate) fn closing(mut self) -> FileScript {
        self.close = true;
        self
    }

    pub(crate) fn then(mut self, request: IoRequest) -> FileScript {
        self.tail.push_back(request);
        self
    }

    pub(crate) fn next_request(&mut self) -> Option<IoRequest> {
        if let Some(request) = self.head.pop_front() {
            return Some(request);
        }
        match self.handle {
            Handle::Create => {
                self.handle = Handle::Opening;
                return Some(IoRequest::Create(self.file));
            }
            Handle::OpenAppend => {
                self.handle = Handle::Opening;
                return Some(IoRequest::OpenAppend(self.file));
            }
            Handle::Opening => self.handle = Handle::Open,
            Handle::Open | Handle::Held | Handle::Closed => {}
        }
        if std::mem::take(&mut self.sync_due) {
            return Some(IoRequest::Sync(self.file));
        }
        if let Some(piece) = self.chunks.pop_front() {
            return Some(self.next_append(piece));
        }
        if std::mem::take(&mut self.close) {
            self.handle = Handle::Closed;
            return Some(IoRequest::Close(self.file));
        }
        self.tail.pop_front()
    }

    fn next_append(&mut self, piece: Vec<u8>) -> IoRequest {
        let last = self.chunks.is_empty();
        self.sync_due = match self.syncs {
            Syncs::Never => false,
            Syncs::AtEnd => last,
            Syncs::EachChunk => true,
        };
        IoRequest::Append(self.file, piece)
    }

    pub(crate) fn abort(&mut self) -> Option<IoRequest> {
        if self.handle != Handle::Open {
            return None;
        }
        self.handle = Handle::Closed;
        Some(IoRequest::Close(self.file))
    }
}
