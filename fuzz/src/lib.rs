use leveldb::cursor::{Bounds, IterReply, Scan, ScanInput, Scanned};
use leveldb::engine::{
    Bytes, Engine, FileId, FromResponse, Input, IoDone, IoRequest, IoResult, IterId, IterStep,
    OpId, Output, Request, Response, Snapshot, Time,
};
use leveldb::maintenance::{Maintenance, MaintenanceInput, MaintenanceOutput, Repair};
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
                        self.engine.handle(clock(), Input::Work(id, job.run()));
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
                self.engine.handle(clock(), Input::Completed(id, result));
            }
        }
    }

    pub fn call(&mut self, request: Request) -> Option<Result<Response>> {
        let op = OpId(self.next_op);
        self.next_op += 1;
        self.engine.handle(clock(), Input::Request(op, request));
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

fn point_reads(host: &mut Host, snapshot: Option<Snapshot>) {
    for key in [
        "key00000", "key00003", "key00017", "key00150", "key00299", "zzz-new",
    ] {
        let _ = host.call(Request::get(
            key.as_bytes(),
            snapshot,
            ReadOptions::default(),
        ));
    }
}

fn seek_around(host: &mut Host, snapshot: Option<Snapshot>) {
    let Some(Ok(id)) = host
        .call(Request::new_iterator(snapshot))
        .map(|r| r.and_then(IterId::from_response))
    else {
        return;
    };
    for key in ["", "key00017", "key00100", "key00299", "zzz"] {
        let _ = host.call(Request::seek(id, key));
        for step in [
            IterStep::Next1,
            IterStep::Next1,
            IterStep::Prev1,
            IterStep::Next {
                max_entries: 7,
                max_bytes: 256,
            },
            IterStep::Prev {
                max_entries: 5,
                max_bytes: 1 << 20,
            },
        ] {
            let _ = host.call(Request::step(id, step));
        }
    }
    let _ = host.call(Request::step(id, IterStep::SeekLast));
    let _ = host.call(Request::step(id, IterStep::Prev1));
    let _ = host.call(Request::step(id, IterStep::SeekFirst));
    let _ = host.call(Request::CloseIterator(id));
}

fn write_round(host: &mut Host, round: usize) {
    let mut b = WriteBatch::new();
    for i in 0..60 {
        let key = format!("key{:05}", round * 40 + i);
        b.put(
            key.as_bytes(),
            format!("round-{round}-{}", "v".repeat(i)).as_bytes(),
        );
    }
    b.delete(format!("key{:05}", round * 40 + 3).as_bytes());
    let _ = host.call(Request::Write {
        batch: b,
        sync: false,
    });
    let _ = host.call(Request::Flush);
}

fn exercise(host: &mut Host) {
    let snapshot = host
        .call(Request::snapshot(ReadOptions::default()))
        .and_then(|r| r.and_then(Snapshot::from_response).ok());
    for round in 0..4 {
        write_round(host, round);
    }
    seek_around(host, None);
    seek_around(host, snapshot);
    point_reads(host, snapshot);
    let _ = host.call(Request::compact_range(None, None));
    let _ = host.call(Request::compact_range(Some(b"key00010"), Some(b"key00100")));
    let _ = host.call(Request::compact_range(Some(b"key00100"), None));
    let _ = host.call(Request::compact_range(None, Some(b"key00005")));
    point_reads(host, None);
    point_reads(host, snapshot);
    seek_around(host, snapshot);
    let _ = host.call(Request::approximate_sizes(&[
        (b"a", b"z"),
        (b"key00010", b"key00100"),
        (b"zzz", b"a"),
    ]));
    for name in [
        "leveldb.stats",
        "leveldb.sstables",
        "leveldb.num-files-at-level0",
        "leveldb.num-files-at-level1",
        "leveldb.block-cache",
        "leveldb.approximate-memory-usage",
        "leveldb.unknown",
    ] {
        let _ = host.call(Request::property_raw(name));
    }
    if let Some(snapshot) = snapshot {
        let _ = host.call(Request::ReleaseSnapshot(snapshot));
    }
    let _ = host.call(Request::compact_range(None, None));
    scan_all(host, false);
    scan_all(host, true);
}

fn load(data: &[u8]) -> Option<(u8, Mem, &[u8])> {
    if data.len() < 4 {
        return None;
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
    put(F::Manifest(n(m)), &manifest);
    put(F::Current, take(&mut rest));
    let mut log = take(&mut rest).to_vec();
    if flags & 128 != 0 {
        log = leveldb::fuzzing::fixup_log(&log);
    }
    put(F::Log(n(l)), &log);
    put(F::Table(n(t)), take(&mut rest));
    Some((flags, mem, rest))
}

fn options(flags: u8, extra: u8) -> Options {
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
    o = match extra & 3 {
        1 => o.compressor(SnappyCompressor),
        2 => o.compressor(ZstdCompressor),
        3 => o.compressor(RawDeflateCompressor::new(6)),
        _ => o,
    };
    if extra & 4 != 0 {
        o = o.compaction_parts(2).flush_parts(2);
    }
    if extra & 8 != 0 {
        o = o.max_file_size(4 * 1024).block_size(256);
    }
    if extra & 16 != 0 {
        o = o.level_base_bytes(8 * 1024).level_size_multiplier(2);
    }
    o
}

pub fn run_repair(data: &[u8]) {
    let Some((flags, mut mem, mut rest)) = load(data) else {
        return;
    };
    use leveldb::engine::FileId as F;
    let numbers = [data[1], data[2], data[3]].map(|x| u64::from(x).max(1));
    let n = |x: u64| FileNum::new(x.saturating_add(1)).unwrap();
    let mut second_log = take(&mut rest).to_vec();
    if flags & 128 != 0 {
        second_log = leveldb::fuzzing::fixup_log(&second_log);
    }
    mem.files.insert(F::Log(n(numbers[1])), second_log);
    mem.files
        .insert(F::Table(n(numbers[2])), take(&mut rest).to_vec());
    let mut second_manifest = take(&mut rest).to_vec();
    if flags & 64 != 0 {
        second_manifest = leveldb::fuzzing::fixup_log(&second_manifest);
    }
    mem.files
        .insert(F::Manifest(n(numbers[0])), second_manifest);
    let extra = rest.first().copied().unwrap_or(0);
    let Ok(mut repair) = Repair::new(options(flags, extra)) else {
        return;
    };
    let mut budget = 0usize;
    loop {
        budget += 1;
        assert!(budget < 2_000_000, "repair does not finish");
        match repair.poll() {
            Some(MaintenanceOutput::Io(id, request)) => {
                let result = mem.execute(request);
                repair.handle(MaintenanceInput::Completed(id, result));
            }
            Some(MaintenanceOutput::Working) => {}
            Some(MaintenanceOutput::Finished(result)) => {
                if result.is_err() {
                    return;
                }
                break;
            }
            None => return,
        }
    }
    let Some(mut host) = Host::start(mem, options(flags, extra)) else {
        return;
    };
    if !matches!(host.ready, Some(Ok(()))) {
        return;
    }
    point_reads(&mut host, None);
    scan_all(&mut host, false);
    scan_all(&mut host, true);
    let _ = host.call(Request::compact_range(None, None));
    scan_all(&mut host, false);
    let _ = host.call(Request::Close { flush: false });
}

pub fn run_image(data: &[u8]) {
    let Some((flags, mem, rest)) = load(data) else {
        return;
    };
    let extra = rest.first().copied().unwrap_or(0);
    let o = options(flags, extra);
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
    if extra & 0x20 != 0 {
        exercise(&mut host);
    }
    let _ = host.call(Request::Close { flush: false });
}
