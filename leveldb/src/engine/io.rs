use crate::engine::core::Output;
use crate::options::{Durability, Options};
use crate::util::error::Result;
use crate::util::types::FileNum;
use crate::versions::filename::ParsedName;
use rustc_hash::{FxHashMap, FxHashSet};

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

/// A file of a database directory.
pub type FileId = ParsedName;

/// Identifies an [`IoRequest`] so its result can be matched to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IoId(pub u64);

/// Where a host should carry out an [`IoRequest`], decided by the engine. The class is advice
/// for scheduling only: a host that runs every request in one place stays correct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum IoClass {
    /// Cheap enough to run on the thread that drives the engine: an append to a log or a
    /// MANIFEST, a close or an unlock, and a read when
    /// [`Options::inline_reads`](crate::Options::inline_reads) is set.
    Inline,
    /// May block for a long time, such as a sync, a read from disk or writing out a table: run it
    /// off the thread that drives the engine.
    Pooled,
}

impl IoClass {
    pub(crate) fn of(request: &IoRequest, inline_reads: bool) -> IoClass {
        match request {
            IoRequest::Append(FileId::Table(_), _) => IoClass::Pooled,
            IoRequest::Append(..) | IoRequest::Close(_) | IoRequest::Unlock => IoClass::Inline,
            IoRequest::Read { .. } if inline_reads => IoClass::Inline,
            _ => IoClass::Pooled,
        }
    }
}

/// A file operation the engine asks the caller to carry out.
///
/// The engine emits a request only when it may run at the same time as every request it emitted
/// earlier and has not yet seen completed, so a host may carry out the requests it has been given
/// in any order and concurrently. Requests that must not overlap, such as an append and the sync
/// that follows it, are emitted one after the other, each after the previous completed.
#[derive(Debug)]
pub enum IoRequest {
    /// Takes the exclusive lock on the database, creating the directory if needed. Fails if
    /// another process or handle holds it.
    Lock,
    /// Releases the lock taken by [`IoRequest::Lock`].
    Unlock,
    /// Lists the database files present. Answered with [`IoDone::Listing`].
    List,
    /// Opens a file for reading and keeps the handle until [`IoRequest::Close`]. The engine opens
    /// a table before its first [`IoRequest::Read`] and closes the least recently read one before
    /// it opens more tables than the table cache holds, before it removes the file and when the
    /// database closes, so a host needs no eviction policy of its own. The logs and the manifest
    /// are opened the same way for the one pass that replays them. Never more reading handles
    /// than the table cache holds are open at once: an open is not emitted before the close that
    /// makes room for it has completed. Handles opened for writing are not counted against that
    /// budget: the engine closes them as soon as it is done with them, a table right after its
    /// last append or sync, so only the WAL, the MANIFEST and the tables being written are open
    /// at any time.
    Open(FileId),
    /// Opens an existing file for appending and keeps the handle until [`IoRequest::Close`]. The
    /// engine uses it to continue a reused log or MANIFEST.
    OpenAppend(FileId),
    /// Drops the handle the host holds for a file, whether [`IoRequest::Open`],
    /// [`IoRequest::OpenAppend`] or [`IoRequest::Create`] made it. Every handle the host holds was
    /// opened by one of those and is closed by exactly one `Close`, and no handle outlives
    /// [`IoRequest::Unlock`]. A host fails a `Close` of a file it holds no handle for; the engine
    /// treats the handle as gone either way.
    Close(FileId),
    /// Reads a whole file without a handle. Answered with [`IoDone::Data`].
    ReadAll(FileId),
    /// Reads up to `len` bytes of a file from `offset` through the handle of
    /// [`IoRequest::Open`]; fewer if the file ends first. Answered with [`IoDone::Data`]. A host
    /// fails the request if it holds no handle for the file.
    Read {
        /// The file to read.
        file: FileId,
        /// The position of the first byte to read.
        offset: u64,
        /// The most bytes to read.
        len: usize,
    },
    /// Creates an empty file, replacing any existing one, and opens it for appending. The handle
    /// is kept until [`IoRequest::Close`].
    Create(FileId),
    /// Appends bytes to the end of a file through the handle of [`IoRequest::Create`] or
    /// [`IoRequest::OpenAppend`]. A host fails the request if it holds no handle for the file.
    Append(FileId, Vec<u8>),
    /// Makes everything appended to a file durable. A host fails the request if it holds no
    /// handle for the file.
    Sync(FileId),
    /// Renames a file, replacing the target. The engine closes both files first.
    Rename {
        /// The file to rename.
        from: FileId,
        /// The new name.
        to: FileId,
    },
    /// Deletes a file. The engine closes it first.
    Remove(FileId),
    /// Moves a file out of the way into the `lost` directory instead of deleting it. The engine
    /// closes it first.
    Archive(FileId),
    /// Makes the directory entries of the database durable: the files created, renamed and
    /// removed so far survive a power loss with the names they have now. The engine sends it
    /// under [`Durability::Full`] before a MANIFEST record or `CURRENT` can name a new file,
    /// and after `CURRENT` is renamed into place. A host whose files have no directory to sync,
    /// such as one in memory, answers [`IoDone::Done`].
    SyncDir,
}

/// What a successful [`IoRequest`] returns.
#[derive(Debug)]
pub enum IoDone {
    /// The request succeeded and has nothing to return.
    Done,
    /// The files found by [`IoRequest::List`].
    Listing(Vec<FileId>),
    /// The bytes read by [`IoRequest::ReadAll`] or [`IoRequest::Read`].
    Data(bytes::Bytes),
    /// The request was an [`IoRequest::Append`]. Hand back the buffer it carried, once it is
    /// written and no longer needed, so the engine can reuse it for later writes. Answering with
    /// [`IoDone::Done`] instead is valid and only costs the reuse, which is right for a host that
    /// keeps the buffer itself.
    Appended(Vec<u8>),
}

pub(crate) const POOLED_BUFFERS: usize = 4;
pub(crate) const POOLED_BUFFER_CAPACITY: usize = 1 << 20;

#[derive(Default)]
pub(crate) struct BufferPool {
    spare: Vec<Vec<u8>>,
    reused: u64,
}

impl BufferPool {
    pub(crate) fn take(&mut self) -> Vec<u8> {
        match self.spare.pop() {
            Some(buffer) => {
                self.reused += 1;
                buffer
            }
            None => Vec::new(),
        }
    }

    pub(crate) fn give(&mut self, mut buffer: Vec<u8>) {
        if buffer.capacity() == 0
            || buffer.capacity() > POOLED_BUFFER_CAPACITY
            || self.spare.len() >= POOLED_BUFFERS
        {
            return;
        }
        buffer.clear();
        self.spare.push(buffer);
    }

    pub(crate) fn absorb(&mut self, result: IoResult) -> Result<()> {
        match result {
            Ok(IoDone::Appended(buffer)) => {
                self.give(buffer);
                Ok(())
            }
            Ok(_) => Ok(()),
            Err(e) => Err(e),
        }
    }

    #[cfg(test)]
    pub(crate) fn reused(&self) -> u64 {
        self.reused
    }

    #[cfg(test)]
    pub(crate) fn pooled(&self) -> usize {
        self.spare.len()
    }
}

/// The outcome of an [`IoRequest`].
pub type IoResult = Result<IoDone>;

pub(crate) const IO_CHUNK: usize = 256 * 1024;

pub(crate) struct ChunkSink {
    full: Vec<Vec<u8>>,
    current: Vec<u8>,
    len: usize,
}

impl ChunkSink {
    pub(crate) fn new(hint: usize) -> ChunkSink {
        ChunkSink {
            full: Vec::new(),
            current: Vec::with_capacity(hint.min(IO_CHUNK)),
            len: 0,
        }
    }

    pub(crate) fn into_chunks(mut self) -> Chunks {
        if !self.current.is_empty() {
            self.full.push(self.current);
        }
        Chunks {
            parts: self.full,
            len: self.len,
        }
    }
}

impl std::io::Write for ChunkSink {
    fn write(&mut self, mut data: &[u8]) -> std::io::Result<usize> {
        let written = data.len();
        while !data.is_empty() {
            if self.current.len() == IO_CHUNK {
                let next = Vec::with_capacity(IO_CHUNK);
                self.full.push(std::mem::replace(&mut self.current, next));
            }
            let room = IO_CHUNK - self.current.len();
            let (head, rest) = data.split_at(room.min(data.len()));
            self.current.extend_from_slice(head);
            data = rest;
        }
        self.len += written;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) struct Chunks {
    parts: Vec<Vec<u8>>,
    len: usize,
}

impl Chunks {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[cfg(test)]
    pub(crate) fn concat(&self) -> Vec<u8> {
        self.parts.concat()
    }
}

impl From<Vec<u8>> for Chunks {
    fn from(bytes: Vec<u8>) -> Chunks {
        let len = bytes.len();
        Chunks {
            parts: if bytes.is_empty() {
                Vec::new()
            } else {
                vec![bytes]
            },
            len,
        }
    }
}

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Touch {
    Shared(FileId),
    Exclusive(FileId),
    Free,
    Barrier,
}

impl Touch {
    fn of(request: &IoRequest) -> Touch {
        match request {
            IoRequest::ReadAll(file) | IoRequest::Read { file, .. } => Touch::Shared(*file),
            IoRequest::Open(file)
            | IoRequest::OpenAppend(file)
            | IoRequest::Close(file)
            | IoRequest::Create(file)
            | IoRequest::Append(file, _)
            | IoRequest::Sync(file)
            | IoRequest::Remove(file) => Touch::Exclusive(*file),
            IoRequest::Lock
            | IoRequest::Unlock
            | IoRequest::List
            | IoRequest::Rename { .. }
            | IoRequest::Archive(_) => Touch::Barrier,
            IoRequest::SyncDir => Touch::Free,
        }
    }

    #[cfg(test)]
    fn conflicts(self, other: Touch) -> bool {
        match (self, other) {
            (Touch::Barrier, _) | (_, Touch::Barrier) => true,
            (Touch::Free, _) | (_, Touch::Free) | (Touch::Shared(_), Touch::Shared(_)) => false,
            (Touch::Shared(a) | Touch::Exclusive(a), Touch::Shared(b) | Touch::Exclusive(b)) => {
                a == b
            }
        }
    }
}

#[derive(Default)]
struct FileUse {
    shared: usize,
    exclusive: usize,
}

impl FileUse {
    fn idle(&self) -> bool {
        self.shared == 0 && self.exclusive == 0
    }
}

#[derive(Clone, Copy)]
enum Opened {
    Reader(FileId),
    Writer(FileId),
}

struct Running<T> {
    touch: Touch,
    closes: bool,
    opened: Option<Opened>,
    payload: T,
}

struct Held<T> {
    seq: u64,
    id: IoId,
    request: IoRequest,
    touch: Touch,
    payload: T,
}

const IDLE_FILES_KEPT: usize = 64;

struct Candidate {
    seq: u64,
    file: FileId,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Candidate) -> bool {
        self.seq == other.seq
    }
}

impl Eq for Candidate {}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Candidate) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Candidate {
    fn cmp(&self, other: &Candidate) -> std::cmp::Ordering {
        self.seq.cmp(&other.seq)
    }
}

type Started = Vec<(u64, IoId, IoRequest)>;

struct Segment<T> {
    files: FxHashMap<FileId, VecDeque<Held<T>>>,
    free: VecDeque<Held<T>>,
    count: usize,
    barrier: Option<Held<T>>,
}

impl<T> Segment<T> {
    fn new() -> Segment<T> {
        Segment {
            files: FxHashMap::default(),
            free: VecDeque::new(),
            count: 0,
            barrier: None,
        }
    }

    fn head(&self, file: &FileId) -> Option<&Held<T>> {
        self.files.get(file).and_then(|queue| queue.front())
    }
}

pub(crate) struct IoGate<T = ()> {
    front: Segment<T>,
    behind: VecDeque<Segment<T>>,
    held_len: usize,
    next_seq: u64,
    ready: BinaryHeap<Reverse<Candidate>>,
    waiting: BinaryHeap<Reverse<Candidate>>,
    started: Started,
    running: FxHashMap<IoId, Running<T>>,
    files: FxHashMap<FileId, FileUse>,
    barrier: bool,
    handles: usize,
    max_handles: usize,
    inline_reads: bool,
    readers: FxHashSet<FileId>,
    writers: FxHashSet<FileId>,
    #[cfg(test)]
    steps: u64,
}

impl<T> IoGate<T> {
    pub(crate) fn new(max_handles: usize) -> IoGate<T> {
        IoGate {
            front: Segment::new(),
            behind: VecDeque::new(),
            held_len: 0,
            next_seq: 0,
            ready: BinaryHeap::new(),
            waiting: BinaryHeap::new(),
            started: Vec::new(),
            running: FxHashMap::default(),
            files: FxHashMap::default(),
            barrier: false,
            handles: 0,
            max_handles,
            inline_reads: false,
            readers: FxHashSet::default(),
            writers: FxHashSet::default(),
            #[cfg(test)]
            steps: 0,
        }
    }

    pub(crate) fn set_inline_reads(&mut self, inline_reads: bool) {
        self.inline_reads = inline_reads;
    }

    pub(crate) fn pending(&self) -> usize {
        self.held_len + self.running.len()
    }

    pub(crate) fn submit(&mut self, id: IoId, request: IoRequest, payload: T) {
        let touch = Touch::of(&request);
        let seq = self.next_seq;
        self.next_seq += 1;
        self.held_len += 1;
        let item = Held {
            seq,
            id,
            request,
            touch,
            payload,
        };
        let is_front = self.behind.is_empty();
        let segment = match self.behind.back_mut() {
            Some(segment) => segment,
            None => &mut self.front,
        };
        match touch {
            Touch::Barrier => {
                segment.barrier = Some(item);
                self.behind.push_back(Segment::new());
            }
            Touch::Free => {
                segment.count += 1;
                segment.free.push_back(item);
            }
            Touch::Shared(file) | Touch::Exclusive(file) => {
                segment.count += 1;
                let queue = segment.files.entry(file).or_default();
                queue.push_back(item);
                if is_front && queue.len() == 1 {
                    self.ready.push(Reverse(Candidate { seq, file }));
                }
            }
        }
    }

    pub(crate) fn issue(
        &mut self,
        id: IoId,
        request: IoRequest,
        payload: T,
        out: &mut VecDeque<Output>,
    ) {
        let touch = Touch::of(&request);
        if self.held_len == 0 && self.can_start(&request, touch) {
            self.start(id, &request, touch, payload);
            let class = IoClass::of(&request, self.inline_reads);
            out.push_back(Output::Io(id, request, class));
        } else {
            self.submit(id, request, payload);
            self.release(out);
        }
    }

    pub(crate) fn finish(&mut self, id: IoId, succeeded: bool) -> Option<T> {
        let Running {
            touch,
            closes,
            opened,
            payload,
        } = self.running.remove(&id)?;
        if closes {
            self.handles = self.handles.saturating_sub(1);
        }
        if !succeeded {
            match opened {
                Some(Opened::Reader(file)) => {
                    if self.readers.remove(&file) {
                        self.handles = self.handles.saturating_sub(1);
                    }
                }
                Some(Opened::Writer(file)) => {
                    self.writers.remove(&file);
                }
                None => {}
            }
        }
        match touch {
            Touch::Barrier => self.barrier = false,
            Touch::Free => {}
            Touch::Shared(file) | Touch::Exclusive(file) => {
                if let Some(used) = self.files.get_mut(&file) {
                    match touch {
                        Touch::Shared(_) => used.shared -= 1,
                        _ => used.exclusive -= 1,
                    }
                    if used.idle() && self.files.len() > IDLE_FILES_KEPT {
                        self.files.remove(&file);
                    }
                }
                if let Some(head) = self.front.head(&file) {
                    self.ready.push(Reverse(Candidate {
                        seq: head.seq,
                        file,
                    }));
                }
            }
        }
        Some(payload)
    }

    fn can_start(&self, request: &IoRequest, touch: Touch) -> bool {
        let over_budget = matches!(request, IoRequest::Open(_)) && self.handles >= self.max_handles;
        !over_budget && !self.blocked_by_running(touch)
    }

    fn blocked_by_running(&self, touch: Touch) -> bool {
        if self.barrier {
            return true;
        }
        match touch {
            Touch::Barrier => !self.running.is_empty(),
            Touch::Free => false,
            Touch::Shared(file) => self.files.get(&file).is_some_and(|used| used.exclusive > 0),
            Touch::Exclusive(file) => self.files.get(&file).is_some_and(|used| !used.idle()),
        }
    }

    fn start(&mut self, id: IoId, request: &IoRequest, touch: Touch, payload: T) {
        let mut closes = false;
        let mut opened = None;
        match request {
            IoRequest::Open(file) => {
                self.handles += 1;
                self.readers.insert(*file);
                opened = Some(Opened::Reader(*file));
            }
            IoRequest::Create(file) | IoRequest::OpenAppend(file) => {
                self.writers.insert(*file);
                opened = Some(Opened::Writer(*file));
            }
            IoRequest::Close(file) => {
                closes = self.readers.remove(file);
                self.writers.remove(file);
            }
            _ => {}
        }
        match touch {
            Touch::Barrier => self.barrier = true,
            Touch::Free => {}
            Touch::Shared(file) => self.files.entry(file).or_default().shared += 1,
            Touch::Exclusive(file) => self.files.entry(file).or_default().exclusive += 1,
        }
        self.running.insert(
            id,
            Running {
                touch,
                closes,
                opened,
                payload,
            },
        );
    }

    pub(crate) fn open_handles(&self) -> Vec<FileId> {
        self.readers.iter().chain(&self.writers).copied().collect()
    }

    pub(crate) fn open_failed(&mut self, file: FileId) -> (Vec<(IoId, T)>, bool) {
        let mut cancelled = Vec::new();
        let mut reopened = false;
        let mut is_front = true;
        for segment in std::iter::once(&mut self.front).chain(self.behind.iter_mut()) {
            if let Some(queue) = segment.files.get_mut(&file) {
                let before = queue.len();
                for item in std::mem::take(queue) {
                    reopened |= matches!(&item.request, IoRequest::Open(f) if *f == file);
                    let drop = !reopened
                        && matches!(
                            &item.request,
                            IoRequest::Read { file: f, .. } | IoRequest::Close(f) if *f == file
                        );
                    if drop {
                        cancelled.push((item.id, item.payload));
                    } else {
                        queue.push_back(item);
                    }
                }
                let removed = before - queue.len();
                segment.count -= removed;
                self.held_len -= removed;
                if queue.is_empty() {
                    segment.files.remove(&file);
                } else if is_front
                    && removed > 0
                    && let Some(head) = segment.head(&file)
                {
                    self.ready.push(Reverse(Candidate {
                        seq: head.seq,
                        file,
                    }));
                }
            }
            is_front = false;
        }
        (cancelled, reopened)
    }

    pub(crate) fn release(&mut self, out: &mut VecDeque<Output>) {
        self.release_with(|id, request, class| out.push_back(Output::Io(id, request, class)));
    }

    pub(crate) fn release_with(&mut self, mut emit: impl FnMut(IoId, IoRequest, IoClass)) {
        if self.barrier {
            return;
        }
        let mut started = std::mem::take(&mut self.started);
        while let Some(item) = self.front.free.pop_front() {
            self.front.count -= 1;
            self.held_len -= 1;
            self.start(item.id, &item.request, item.touch, item.payload);
            started.push((item.seq, item.id, item.request));
        }
        while let Some(candidate) = self.next_candidate() {
            self.try_start(candidate, &mut started);
        }
        self.start_barrier(&mut started);
        started.sort_unstable_by_key(|(seq, _, _)| *seq);
        for (_, id, request) in started.drain(..) {
            let class = IoClass::of(&request, self.inline_reads);
            emit(id, request, class);
        }
        self.started = started;
    }

    fn next_candidate(&mut self) -> Option<Candidate> {
        #[cfg(test)]
        {
            self.steps += 1;
        }
        let ready = self.ready.peek().map(|c| c.0.seq);
        let waiting = if self.handles < self.max_handles {
            self.waiting.peek().map(|c| c.0.seq)
        } else {
            None
        };
        let heap = match (ready, waiting) {
            (Some(r), Some(w)) if w < r => &mut self.waiting,
            (Some(_), _) => &mut self.ready,
            (None, Some(_)) => &mut self.waiting,
            (None, None) => return None,
        };
        heap.pop().map(|c| c.0)
    }

    fn try_start(&mut self, candidate: Candidate, started: &mut Started) {
        let (is_open, touch) = match self.front.head(&candidate.file) {
            Some(head) if head.seq == candidate.seq => {
                (matches!(head.request, IoRequest::Open(_)), head.touch)
            }
            _ => return,
        };
        if is_open && self.handles >= self.max_handles {
            self.waiting.push(Reverse(candidate));
            return;
        }
        if self.blocked_by_running(touch) {
            return;
        }
        let Some(queue) = self.front.files.get_mut(&candidate.file) else {
            return;
        };
        let Some(item) = queue.pop_front() else {
            return;
        };
        match queue.front() {
            Some(next) => self.ready.push(Reverse(Candidate {
                seq: next.seq,
                file: candidate.file,
            })),
            None => {
                self.front.files.remove(&candidate.file);
            }
        }
        self.front.count -= 1;
        self.held_len -= 1;
        self.start(item.id, &item.request, item.touch, item.payload);
        started.push((item.seq, item.id, item.request));
    }

    fn start_barrier(&mut self, started: &mut Started) {
        if self.front.count != 0 {
            return;
        }
        let Some(barrier) = self.front.barrier.as_ref() else {
            return;
        };
        if !self.can_start(&barrier.request, barrier.touch) {
            return;
        }
        let next = self.behind.pop_front().unwrap_or_else(Segment::new);
        let Some(item) = std::mem::replace(&mut self.front, next).barrier else {
            return;
        };
        self.held_len -= 1;
        self.start(item.id, &item.request, item.touch, item.payload);
        started.push((item.seq, item.id, item.request));
        for (file, queue) in &self.front.files {
            if let Some(head) = queue.front() {
                self.ready.push(Reverse(Candidate {
                    seq: head.seq,
                    file: *file,
                }));
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn requests_conflict(a: &IoRequest, b: &IoRequest) -> bool {
    Touch::of(a).conflicts(Touch::of(b))
}

#[cfg(test)]
mod tests;
