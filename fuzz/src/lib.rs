use leveldb::cursor::{Bounds, IterReply, Scan, ScanInput, Scanned};
use leveldb::engine::{
    Bytes,
    Engine, FileId, FromResponse, Input, IoDone, IoRequest, IoResult, IterId, OpId, Output,
    Request, Response, Time,
};
use leveldb::{
    Error, ErrorKind, FileNum, Options, ReadOptions, Result, WriteBatch,
    compressor::{RawDeflateCompressor, SnappyCompressor, ZlibCompressor, ZstdCompressor},
};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::Instant;

fn clock() -> Time {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    Time::from_duration(EPOCH.get_or_init(Instant::now).elapsed())
}

#[derive(Default)]
pub struct Mem {
    pub files: HashMap<FileId, Vec<u8>>,
    open: HashSet<FileId>,
    locked: bool,
    pub ops: usize,
    pub max_read: usize,
}

fn missing(file: FileId) -> Error {
    Error::new(ErrorKind::NotFound, &format!("{file:?} does not exist"))
}

impl Mem {
    pub fn execute(&mut self, request: IoRequest) -> IoResult {
        self.ops += 1;
        assert!(
            self.ops < 2_000_000,
            "io op budget exceeded: the engine does not settle"
        );
        match request {
            IoRequest::Lock => {
                assert!(!self.locked, "locked twice");
                self.locked = true;
                Ok(IoDone::Done)
            }
            IoRequest::Unlock => {
                assert!(self.open.is_empty(), "handles open at unlock");
                self.locked = false;
                Ok(IoDone::Done)
            }
            IoRequest::List => Ok(IoDone::Listing(self.files.keys().copied().collect())),
            IoRequest::Open(file) | IoRequest::OpenAppend(file) => {
                if !self.files.contains_key(&file) {
                    return Err(missing(file));
                }
                assert!(self.open.insert(file), "{file:?} is opened twice");
                Ok(IoDone::Done)
            }
            IoRequest::Close(file) => {
                if self.open.remove(&file) {
                    Ok(IoDone::Done)
                } else {
                    Err(Error::new(ErrorKind::Internal, "close without handle"))
                }
            }
            IoRequest::ReadAll(file) => self
                .files
                .get(&file)
                .map(|d| IoDone::Data(Bytes::copy_from_slice(d)))
                .ok_or_else(|| missing(file)),
            IoRequest::Read { file, offset, len } => {
                assert!(self.open.contains(&file), "read of unopened {file:?}");
                self.max_read = self.max_read.max(len);
                let data = self.files.get(&file).ok_or_else(|| missing(file))?;
                let start = usize::try_from(offset)
                    .unwrap_or(usize::MAX)
                    .min(data.len());
                let end = start.saturating_add(len).min(data.len());
                Ok(IoDone::Data(Bytes::copy_from_slice(&data[start..end])))
            }
            IoRequest::Create(file) => {
                assert!(self.open.insert(file), "{file:?} is opened twice");
                self.files.insert(file, Vec::new());
                Ok(IoDone::Done)
            }
            IoRequest::Append(file, data) => {
                assert!(self.open.contains(&file), "append to unopened {file:?}");
                self.files
                    .get_mut(&file)
                    .ok_or_else(|| missing(file))?
                    .extend_from_slice(&data);
                Ok(IoDone::Done)
            }
            IoRequest::Sync(file) => {
                assert!(self.open.contains(&file), "sync of unopened {file:?}");
                Ok(IoDone::Done)
            }
            IoRequest::SyncDir => Ok(IoDone::Done),
            IoRequest::Rename { from, to } => {
                assert!(
                    !self.open.contains(&from) && !self.open.contains(&to),
                    "rename while open"
                );
                let d = self.files.remove(&from).ok_or_else(|| missing(from))?;
                self.files.insert(to, d);
                Ok(IoDone::Done)
            }
            IoRequest::Remove(file) | IoRequest::Archive(file) => {
                assert!(!self.open.contains(&file), "{file:?} removed while open");
                self.files.remove(&file).ok_or_else(|| missing(file))?;
                Ok(IoDone::Done)
            }
        }
    }
}

pub struct Host {
    pub mem: Mem,
    pub engine: Engine,
    next_op: u64,
    answers: HashMap<OpId, Result<Response>>,
    pub ready: Option<Result<()>>,
}

impl Host {
    pub fn start(mem: Mem, options: Options) -> Option<Host> {
        let engine = Engine::open(options, clock()).ok()?;
        let mut h = Host {
            mem,
            engine,
            next_op: 0,
            answers: HashMap::new(),
            ready: None,
        };
        h.pump();
        Some(h)
    }

    pub fn pump(&mut self) {
        let mut ticks = 0usize;
        loop {
            let mut batch = Vec::new();
            let mut cont = false;
            loop {
                let Some(output) = self.engine.poll() else {
                    match self.engine.deadline() {
                        Some(at) => {
                            ticks += 1;
                            assert!(ticks < 100_000, "tick budget exceeded");
                            self.engine.handle(at.max(clock()), Input::Tick);
                            continue;
                        }
                        None => break,
                    }
                };
                match output {
                    Output::Io(id, request, _) => batch.push((id, request)),
                    Output::Ready(r) => self.ready = Some(r),
                    Output::Done(op, r) => {
                        self.answers.insert(op, r);
                    }
                    Output::Abandon(_) => {}
                    Output::Continue => cont = true,
                    Output::Work(id, job) => {
                        self.engine
                            .handle(clock(), Input::Work(id, job.run()));
                    }
                }
            }
            if batch.is_empty() && !cont {
                return;
            }
            if cont {
                self.engine.handle(clock(), Input::Continue);
            }
            for (id, request) in batch {
                let result = self.mem.execute(request);
                self.engine
                    .handle(clock(), Input::Completed(id, result));
            }
        }
    }

    pub fn call(&mut self, request: Request) -> Option<Result<Response>> {
        let op = OpId(self.next_op);
        self.next_op += 1;
        self.engine
            .handle(clock(), Input::Request(op, request));
        self.pump();
        self.answers.remove(&op)
    }
}

pub fn scan_all(host: &mut Host, reverse: bool) -> usize {
    let mut scan = Scan::new(Bounds::all());
    if reverse {
        scan = scan.rev();
    }
    let mut id = None;
    let mut count = 0usize;
    let mut input = ScanInput::Next;
    loop {
        match scan.poll(std::mem::replace(&mut input, ScanInput::Next)) {
            Scanned::Open(request) => match host
                .call(request)
                .map(|r| r.and_then(IterId::from_response))
            {
                Some(Ok(opened)) => {
                    id = Some(opened);
                    input = ScanInput::Opened;
                }
                Some(Err(e)) => input = ScanInput::Reply(Err(e)),
                None => return count,
            },
            Scanned::Send(step) => {
                let reply = match host.call(Request::step(id.unwrap(), step)) {
                    Some(r) => r.and_then(IterReply::from_response),
                    None => return count,
                };
                input = ScanInput::Reply(reply);
            }
            Scanned::Item(_) => {
                count += 1;
                assert!(count < 50_000_000, "scan does not end");
            }
            Scanned::Failed(_) | Scanned::End => break,
        }
    }
    if let Some(id) = id {
        let _ = host.call(Request::CloseIterator(id));
    }
    count
}

fn take<'a>(data: &mut &'a [u8]) -> &'a [u8] {
    if data.len() < 4 {
        let all = *data;
        *data = &[];
        return all;
    }
    let n = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
    let rest = &data[4..];
    let n = n.min(rest.len());
    let (a, b) = rest.split_at(n);
    *data = b;
    a
}

pub fn pack(
    flags: u8,
    nums: [u8; 3],
    manifest: &[u8],
    current: &[u8],
    log: &[u8],
    table: &[u8],
) -> Vec<u8> {
    let mut v = vec![flags, nums[0], nums[1], nums[2]];
    for part in [manifest, current, log, table] {
        v.extend_from_slice(&(part.len() as u32).to_le_bytes());
        v.extend_from_slice(part);
    }
    v
}

pub fn run_image(data: &[u8]) {
    if data.len() < 4 {
        return;
    }
    let flags = data[0];
    let (m, l, t) = (
        u64::from(data[1]).max(1),
        u64::from(data[2]).max(1),
        u64::from(data[3]).max(1),
    );
    let mut rest = &data[4..];
    let mut mem = Mem::default();
    use leveldb::engine::FileId as F;
    let n = |x: u64| FileNum::new(x).unwrap();
    let mut put = |id: F, bytes: &[u8]| {
        mem.files.insert(id, bytes.to_vec());
    };
    let mut manifest = take(&mut rest).to_vec();
    if flags & 64 != 0 {
        manifest = leveldb::fuzzing::fixup_log(&manifest);
    }
    put(F::Descriptor(n(m)), &manifest);
    put(F::Current, take(&mut rest));
    let mut log = take(&mut rest).to_vec();
    if flags & 128 != 0 {
        log = leveldb::fuzzing::fixup_log(&log);
    }
    put(F::Log(n(l)), &log);
    put(F::Table(n(t)), take(&mut rest));

    let mut o = Options::default().register_compressor(SnappyCompressor);
    o = if flags & 1 == 0 {
        o.register_compressor(ZstdCompressor)
    } else {
        o.register_compressor(ZlibCompressor::new(6))
    };
    o = o.register_compressor(RawDeflateCompressor::new(6));
    o = o
        .paranoid_checks(flags & 2 != 0)
        .verify_checksums(flags & 4 != 0);
    if flags & 8 != 0 {
        o = o.bloom_filter(10);
    }
    o = o
        .write_buffer_size(64 * 1024)
        .reuse_logs(flags & 16 != 0)
        .reuse_manifest(flags & 32 != 0);
    let Some(mut host) = Host::start(mem, o) else {
        return;
    };
    if !matches!(host.ready, Some(Ok(()))) {
        return;
    }
    for i in [0usize, 1, 5, 17, 99, 255, 1000] {
        let key = format!("key{i:05}");
        let _ = host.call(Request::get(key.as_bytes(), None, ReadOptions::default()));
    }
    let _ = host.call(Request::get(b"missing", None, ReadOptions::default()));
    scan_all(&mut host, false);
    scan_all(&mut host, true);
    let mut b = WriteBatch::new();
    b.put(b"zzz-new", b"v");
    let _ = host.call(Request::Write {
        batch: b,
        sync: false,
    });
    let _ = host.call(Request::Flush);
    scan_all(&mut host, false);
    let _ = host.call(Request::Close { flush: false });
}
