use crate::engine::core::Output;
use crate::options::{Durability, Options};
use crate::util::error::Result;
use crate::util::types::FileNum;
use crate::versions::filename::ParsedName;
use rustc_hash::{FxHashMap, FxHashSet};

use std::collections::VecDeque;

/// A file of a database directory.
pub type FileId = ParsedName;

/// Identifies an [`IoRequest`] so its result can be matched to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IoId(pub u64);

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
}

/// What a successful [`IoRequest`] returns.
#[derive(Debug)]
pub enum IoDone {
    /// The request succeeded and has nothing to return.
    Done,
    /// The files found by [`IoRequest::List`].
    Listing(Vec<FileId>),
    /// The bytes read by [`IoRequest::ReadAll`] or [`IoRequest::Read`].
    Data(Vec<u8>),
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

/// The bytes of a built table as owned chunks of at most [`IO_CHUNK`], in file order.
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

/// A lazy sequence of the requests that write one file: an optional `Create` or `OpenAppend`,
/// the bytes as one `Append` per chunk (each moved, never copied), `Sync`s by policy, an optional `Close`
/// and trailing requests such as a `Rename`. The caller asks for the next request after the previous one completed.
pub(crate) struct FileScript {
    file: FileId,
    handle: Handle,
    chunks: VecDeque<Vec<u8>>,
    syncs: Syncs,
    sync_due: bool,
    close: bool,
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
        FileScript::new(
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
        })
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
        }
    }

    #[cfg(test)]
    fn conflicts(self, other: Touch) -> bool {
        match (self, other) {
            (Touch::Barrier, _) | (_, Touch::Barrier) => true,
            (Touch::Shared(_), Touch::Shared(_)) => false,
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
    id: IoId,
    request: IoRequest,
    touch: Touch,
    payload: T,
}

const IDLE_FILES_KEPT: usize = 64;

pub(crate) struct IoGate<T = ()> {
    held: VecDeque<Held<T>>,
    running: FxHashMap<IoId, Running<T>>,
    files: FxHashMap<FileId, FileUse>,
    barrier: bool,
    handles: usize,
    max_handles: usize,
    readers: FxHashSet<FileId>,
    writers: FxHashSet<FileId>,
    dirty: bool,
}

#[derive(Default)]
struct Passed {
    any: bool,
    barrier: bool,
    shared: FxHashSet<FileId>,
    exclusive: FxHashSet<FileId>,
}

impl Passed {
    fn blocks(&self, touch: Touch) -> bool {
        if self.barrier {
            return true;
        }
        match touch {
            Touch::Barrier => self.any,
            Touch::Shared(file) => self.exclusive.contains(&file),
            Touch::Exclusive(file) => self.exclusive.contains(&file) || self.shared.contains(&file),
        }
    }

    fn pass(&mut self, touch: Touch) {
        self.any = true;
        match touch {
            Touch::Barrier => self.barrier = true,
            Touch::Shared(file) => {
                self.shared.insert(file);
            }
            Touch::Exclusive(file) => {
                self.exclusive.insert(file);
            }
        }
    }
}

impl<T> IoGate<T> {
    pub(crate) fn new(max_handles: usize) -> IoGate<T> {
        IoGate {
            held: VecDeque::new(),
            running: FxHashMap::default(),
            files: FxHashMap::default(),
            barrier: false,
            handles: 0,
            max_handles,
            readers: FxHashSet::default(),
            writers: FxHashSet::default(),
            dirty: false,
        }
    }

    pub(crate) fn pending(&self) -> usize {
        self.held.len() + self.running.len()
    }

    pub(crate) fn submit(&mut self, id: IoId, request: IoRequest, payload: T) {
        let touch = Touch::of(&request);
        self.held.push_back(Held {
            id,
            request,
            touch,
            payload,
        });
        self.dirty = true;
    }

    pub(crate) fn issue(
        &mut self,
        id: IoId,
        request: IoRequest,
        payload: T,
        out: &mut VecDeque<Output>,
    ) {
        let touch = Touch::of(&request);
        if self.held.is_empty() && self.can_start(&request, touch) {
            self.start(id, &request, touch, payload);
            out.push_back(Output::Io(id, request));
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
        self.dirty = true;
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
            Touch::Shared(file) | Touch::Exclusive(file) => {
                if let Some(used) = self.files.get_mut(&file) {
                    match touch {
                        Touch::Shared(_) => used.shared -= 1,
                        _ => used.exclusive -= 1,
                    }
                }
                if self.files.len() > IDLE_FILES_KEPT {
                    self.files.retain(|_, used| !used.idle());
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

    pub(crate) fn open_failed(&mut self, file: FileId) -> Vec<(IoId, T)> {
        let mut cancelled = Vec::new();
        let held = std::mem::take(&mut self.held);
        for item in held {
            let drop = matches!(
                &item.request,
                IoRequest::Read { file: f, .. } | IoRequest::Close(f) if *f == file
            );
            if drop {
                cancelled.push((item.id, item.payload));
            } else {
                self.held.push_back(item);
            }
        }
        self.dirty = true;
        cancelled
    }

    pub(crate) fn release(&mut self, out: &mut VecDeque<Output>) {
        self.release_with(|id, request| out.push_back(Output::Io(id, request)));
    }

    pub(crate) fn release_with(&mut self, mut emit: impl FnMut(IoId, IoRequest)) {
        if !self.dirty || self.held.is_empty() {
            self.dirty = false;
            return;
        }
        self.dirty = false;
        let mut passed = Passed::default();
        let mut scan = std::mem::take(&mut self.held);
        while let Some(item) = scan.pop_front() {
            if passed.barrier {
                self.held.push_back(item);
                self.held.extend(scan);
                return;
            }
            if self.can_start(&item.request, item.touch) && !passed.blocks(item.touch) {
                self.start(item.id, &item.request, item.touch, item.payload);
                emit(item.id, item.request);
            } else {
                passed.pass(item.touch);
                self.held.push_back(item);
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn requests_conflict(a: &IoRequest, b: &IoRequest) -> bool {
    Touch::of(a).conflicts(Touch::of(b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::core::{Engine, Input, OpId, Request, Response};
    use crate::engine::driver::{MemHost, call, get, open, opts, put};
    use crate::options::NUM_NON_TABLE_CACHE_FILES;
    use crate::util::types::FileNum;
    use std::collections::HashMap;
    use std::time::Instant;

    fn log(n: u64) -> FileId {
        FileId::Log(FileNum::of(n))
    }

    fn emitted(out: &mut VecDeque<Output>) -> Vec<u64> {
        out.drain(..)
            .map(|output| match output {
                Output::Io(id, _) => id.0,
                _ => unreachable!(),
            })
            .collect()
    }

    #[test]
    fn test_gate_holds_conflicting_requests_in_order_and_overlaps_the_rest() {
        let mut gate = IoGate::<()>::new(8);
        let mut out = VecDeque::new();
        gate.submit(
            IoId(1),
            IoRequest::Read {
                file: log(1),
                offset: 0,
                len: 1,
            },
            (),
        );
        gate.submit(IoId(2), IoRequest::ReadAll(log(1)), ());
        gate.submit(IoId(3), IoRequest::Close(log(1)), ());
        gate.submit(
            IoId(4),
            IoRequest::Read {
                file: log(1),
                offset: 0,
                len: 1,
            },
            (),
        );
        gate.submit(IoId(5), IoRequest::Append(log(2), vec![1]), ());
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [1, 2, 5]);
        gate.finish(IoId(1), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), Vec::<u64>::new());
        gate.finish(IoId(2), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [3]);
        gate.finish(IoId(3), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [4]);
    }

    #[test]
    fn test_gate_releases_many_reads_queued_behind_one_open_in_order() {
        let mut gate = IoGate::<()>::new(8);
        let mut out = VecDeque::new();
        gate.submit(IoId(1), IoRequest::Open(log(1)), ());
        for id in 2..=5001 {
            let request = IoRequest::Read {
                file: log(1),
                offset: id,
                len: 1,
            };
            gate.submit(IoId(id), request, ());
        }
        gate.submit(IoId(6000), IoRequest::Close(log(1)), ());
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [1]);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), Vec::<u64>::new());
        gate.finish(IoId(1), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), (2..=5001).collect::<Vec<u64>>());
        for id in 2..=5001 {
            gate.finish(IoId(id), true);
        }
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [6000]);
    }

    #[test]
    fn test_gate_runs_a_barrier_alone_and_in_order() {
        let mut gate = IoGate::<()>::new(8);
        let mut out = VecDeque::new();
        gate.submit(IoId(1), IoRequest::Append(log(1), vec![1]), ());
        gate.submit(IoId(2), IoRequest::List, ());
        gate.submit(IoId(3), IoRequest::Append(log(2), vec![1]), ());
        gate.submit(IoId(4), IoRequest::Append(log(3), vec![1]), ());
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [1]);
        gate.finish(IoId(1), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [2]);
        gate.finish(IoId(2), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [3, 4]);
    }

    fn settle(
        driver: &mut MemHost,
        engine: &mut Engine,
        done: &mut HashMap<OpId, Result<Response>>,
        reversed: bool,
    ) {
        loop {
            for output in driver.run(engine) {
                if let Output::Done(op, result) = output {
                    done.insert(op, result);
                }
            }
            if driver.deferred.is_empty() {
                return;
            }
            let index = if reversed {
                driver.deferred.len() - 1
            } else {
                0
            };
            for output in driver.complete_deferred(engine, index) {
                if let Output::Done(op, result) = output {
                    done.insert(op, result);
                }
            }
        }
    }

    fn open_reversed(driver: &mut MemHost, opt: Options) -> Engine {
        let mut engine = Engine::open(opt, Instant::now()).unwrap();
        let mut done = HashMap::new();
        settle(driver, &mut engine, &mut done, true);
        engine
    }

    fn submit_all(
        driver: &mut MemHost,
        engine: &mut Engine,
        requests: Vec<(u64, Request)>,
    ) -> HashMap<OpId, Result<Response>> {
        for (id, request) in requests {
            engine.handle(Instant::now(), Input::Request(OpId(id), request));
        }
        let mut done = HashMap::new();
        settle(driver, engine, &mut done, true);
        done
    }

    fn key(i: usize) -> Vec<u8> {
        format!("key{i:05}").into_bytes()
    }

    #[test]
    fn test_everything_works_when_the_host_completes_requests_in_reverse() {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        let mut driver = MemHost::new();
        driver.defer = true;
        let mut engine = open_reversed(&mut driver, opt.clone());
        let writes = (0..300)
            .map(|i| (i as u64, put(&key(i), &[b'v'; 64])))
            .collect();
        let done = submit_all(&mut driver, &mut engine, writes);
        assert!(
            done.values()
                .all(|result| matches!(result, Ok(Response::Written)))
        );
        let done = submit_all(
            &mut driver,
            &mut engine,
            vec![
                (1000, Request::Flush),
                (
                    1001,
                    Request::CompactRange {
                        from: None,
                        to: None,
                    },
                ),
            ],
        );
        assert!(matches!(done[&OpId(1000)], Ok(Response::Flushed)));
        assert!(matches!(done[&OpId(1001)], Ok(Response::Compacted)));
        let reads = (0..300).map(|i| (2000 + i as u64, get(&key(i)))).collect();
        let done = submit_all(&mut driver, &mut engine, reads);
        for i in 0..300_u64 {
            assert!(
                matches!(&done[&OpId(2000 + i)], Ok(Response::Value(Some(v))) if v == &[b'v'; 64]),
                "key {i}"
            );
        }
        let done = submit_all(
            &mut driver,
            &mut engine,
            vec![(3000, Request::Close { flush: true })],
        );
        assert!(matches!(done[&OpId(3000)], Ok(Response::Closed)));
        assert!(driver.open.is_empty());
        let mut engine = open_reversed(&mut driver, opt);
        let reads = (0..300).map(|i| (i as u64, get(&key(i)))).collect();
        let done = submit_all(&mut driver, &mut engine, reads);
        for i in 0..300_u64 {
            assert!(
                matches!(&done[&OpId(i)], Ok(Response::Value(Some(_)))),
                "key {i}"
            );
        }
        let done = submit_all(
            &mut driver,
            &mut engine,
            vec![(3000, Request::Close { flush: false })],
        );
        assert!(matches!(done[&OpId(3000)], Ok(Response::Closed)));
        assert!(driver.open.is_empty());
    }

    #[test]
    fn test_open_handles_stay_within_the_table_cache_and_are_balanced() {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        opt.max_file_size = 4096;
        opt.max_open_files = NUM_NON_TABLE_CACHE_FILES + 64;
        let mut driver = MemHost::new();
        let mut engine = Engine::open(opt.clone(), Instant::now()).unwrap();
        let mut done = HashMap::new();
        settle(&mut driver, &mut engine, &mut done, false);
        for i in 0..3000 {
            call(
                &mut driver,
                &mut engine,
                i as u64,
                put(&key(i), &[b'v'; 64]),
            )
            .unwrap();
        }
        call(&mut driver, &mut engine, 1, Request::Close { flush: true }).unwrap();
        driver.locked = false;
        let mut engine = Engine::open(opt.clone(), Instant::now()).unwrap();
        settle(&mut driver, &mut engine, &mut done, false);
        let reads = (0..3000).map(|i| (5000 + i as u64, get(&key(i)))).collect();
        let done = submit_all(&mut driver, &mut engine, reads);
        assert!(
            done.values()
                .all(|result| matches!(result, Ok(Response::Value(Some(_)))))
        );
        assert!(
            driver.opens > 64,
            "{} opens {} files",
            driver.opens,
            engine.level_file_count()
        );
        assert!(
            driver.max_open <= 64,
            "{} handles were open",
            driver.max_open
        );
        let done = submit_all(
            &mut driver,
            &mut engine,
            vec![(9000, Request::Close { flush: false })],
        );
        assert!(matches!(done[&OpId(9000)], Ok(Response::Closed)));
        assert_eq!(driver.opens, driver.closes);
        assert!(driver.open.is_empty());
    }

    #[test]
    fn test_every_open_create_and_open_append_is_matched_by_a_close() {
        let mut opt = opts();
        opt.write_buffer_size = 4096;
        opt.max_file_size = 4096;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt.clone());
        for i in 0..400 {
            call(
                &mut driver,
                &mut engine,
                i as u64,
                put(&key(i), &[b'v'; 64]),
            )
            .unwrap();
        }
        call(&mut driver, &mut engine, 1000, Request::Flush).unwrap();
        call(
            &mut driver,
            &mut engine,
            1001,
            Request::CompactRange {
                from: None,
                to: None,
            },
        )
        .unwrap();
        assert!(driver.opens > 4);
        assert!(
            driver
                .open
                .iter()
                .all(|file| matches!(file, FileId::Log(_) | FileId::Descriptor(_))),
            "{:?}",
            driver.open
        );
        call(
            &mut driver,
            &mut engine,
            1002,
            Request::Close { flush: true },
        )
        .unwrap();
        assert!(driver.open.is_empty());
        assert_eq!(driver.opens, driver.closes);
    }

    #[test]
    fn test_reused_logs_and_manifests_are_opened_for_appending_and_closed() {
        let mut opt = opts();
        opt.reuse_logs = true;
        opt.reuse_manifest = true;
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opt.clone());
        call(&mut driver, &mut engine, 1, put(b"a", b"1")).unwrap();
        call(&mut driver, &mut engine, 2, Request::Close { flush: false }).unwrap();
        let before = driver.opens;
        let mut engine = open(&mut driver, opt);
        assert!(driver.opens > before);
        call(&mut driver, &mut engine, 3, put(b"b", b"2")).unwrap();
        call(&mut driver, &mut engine, 4, Request::Close { flush: false }).unwrap();
        assert!(driver.open.is_empty());
        assert_eq!(driver.opens, driver.closes);
    }

    #[test]
    fn test_gate_counts_only_reading_handles_against_the_budget() {
        let mut gate = IoGate::<()>::new(1);
        let mut out = VecDeque::new();
        gate.submit(IoId(1), IoRequest::Create(log(1)), ());
        gate.submit(IoId(2), IoRequest::Open(log(2)), ());
        gate.submit(IoId(3), IoRequest::Close(log(1)), ());
        gate.submit(IoId(4), IoRequest::Open(log(3)), ());
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [1, 2]);
        gate.finish(IoId(1), true);
        gate.finish(IoId(2), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [3]);
        gate.finish(IoId(3), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), Vec::<u64>::new());
        gate.submit(IoId(5), IoRequest::Close(log(2)), ());
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [5]);
        gate.finish(IoId(5), true);
        gate.release(&mut out);
        assert_eq!(emitted(&mut out), [4]);
    }

    fn script_requests(mut script: FileScript) -> Vec<String> {
        let mut seen = Vec::new();
        while let Some(request) = script.next_request() {
            seen.push(match request {
                IoRequest::Create(_) => "create".to_string(),
                IoRequest::OpenAppend(_) => "open_append".to_string(),
                IoRequest::Append(_, bytes) => format!("append {}", bytes.len()),
                IoRequest::Sync(_) => "sync".to_string(),
                IoRequest::Close(_) => "close".to_string(),
                IoRequest::Rename { .. } => "rename".to_string(),
                _ => "other".to_string(),
            });
        }
        seen
    }

    fn chunks(sizes: &[usize]) -> Chunks {
        Chunks {
            parts: sizes.iter().map(|size| vec![0; *size]).collect(),
            len: sizes.iter().sum(),
        }
    }

    #[test]
    fn test_chunk_sink_emits_owned_chunks_of_at_most_the_chunk_size() {
        use std::io::Write;
        let mut sink = ChunkSink::new(16);
        sink.write_all(&vec![1; IO_CHUNK / 2]).unwrap();
        sink.write_all(&vec![2; IO_CHUNK * 2]).unwrap();
        sink.write_all(&[3; 7]).unwrap();
        let chunks = sink.into_chunks();
        let sizes: Vec<usize> = chunks.parts.iter().map(Vec::len).collect();
        assert_eq!(sizes, [IO_CHUNK, IO_CHUNK, IO_CHUNK / 2 + 7]);
        assert_eq!(chunks.len(), IO_CHUNK * 5 / 2 + 7);
        assert!(chunks.concat()[IO_CHUNK / 2..].starts_with(&[2]));
    }

    #[test]
    fn test_file_script_syncs_once_at_the_end_and_closes_before_the_rename() {
        let script = FileScript::new(log(1), vec![0; IO_CHUNK + 5])
            .creating()
            .syncing(Syncs::AtEnd)
            .closing()
            .then(IoRequest::Rename {
                from: log(1),
                to: log(2),
            });
        let expected = [
            "create".to_string(),
            format!("append {}", IO_CHUNK + 5),
            "sync".to_string(),
            "close".to_string(),
            "rename".to_string(),
        ];
        assert_eq!(script_requests(script), expected);
    }

    #[test]
    fn test_file_script_syncs_after_every_chunk_when_asked() {
        let script = FileScript::new(log(1), chunks(&[IO_CHUNK, 5]))
            .syncing(Syncs::EachChunk)
            .closing();
        let expected = [
            format!("append {IO_CHUNK}"),
            "sync".to_string(),
            "append 5".to_string(),
            "sync".to_string(),
            "close".to_string(),
        ];
        assert_eq!(script_requests(script), expected);
    }

    #[test]
    fn test_file_script_sends_each_chunk_as_its_own_append_without_syncs() {
        let script = FileScript::new(log(1), chunks(&[IO_CHUNK, IO_CHUNK, 3]))
            .appending()
            .syncing(Syncs::Never);
        assert_eq!(
            script_requests(script),
            [
                "open_append".to_string(),
                format!("append {IO_CHUNK}"),
                format!("append {IO_CHUNK}"),
                "append 3".to_string()
            ]
        );
    }

    #[test]
    fn test_file_script_never_syncs_without_durability_and_sends_data_whole() {
        let script = FileScript::new(log(1), vec![0; IO_CHUNK * 2])
            .appending()
            .syncing(Syncs::Never);
        assert_eq!(
            script_requests(script),
            [
                "open_append".to_string(),
                format!("append {}", IO_CHUNK * 2)
            ]
        );
    }
}
