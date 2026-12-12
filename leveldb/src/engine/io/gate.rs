use crate::engine::core::Output;
use rustc_hash::{FxHashMap, FxHashSet};

use super::{FileId, IoClass, IoId, IoRequest};
use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, VecDeque};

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
    fn partial_cmp(&self, other: &Candidate) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Candidate {
    fn cmp(&self, other: &Candidate) -> Ordering {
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
    pub(super) inline_reads: bool,
    readers: FxHashSet<FileId>,
    writers: FxHashSet<FileId>,
    #[cfg(test)]
    pub(super) steps: u64,
}

impl<T> IoGate<T> {
    pub(crate) fn new(max_handles: usize, inline_reads: bool) -> IoGate<T> {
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
            inline_reads,
            readers: FxHashSet::default(),
            writers: FxHashSet::default(),
            #[cfg(test)]
            steps: 0,
        }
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
