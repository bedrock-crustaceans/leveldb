#![allow(clippy::all, clippy::pedantic)]

use bytes::Bytes;
use leveldb::cursor::Bounds;
use leveldb::engine::{
    Engine, FileId, Input, IoDone, IoId, IoRequest, IoResult, IterId, IterStep, Job, JobKind,
    JobReport, JobStep, OpId, Output, Request, Response, Snapshot, Time, WorkId,
};
use leveldb::{Durability, Error, ErrorKind, Options, ReadOptions, WriteBatch};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::rc::Rc;
use std::time::{Duration, Instant};

type St = BTreeMap<Vec<u8>, Vec<u8>>;
type Kv = (Vec<u8>, Vec<u8>);

thread_local! {
    static TRACE: RefCell<VecDeque<String>> = RefCell::new(VecDeque::new());
    static PANIC: RefCell<String> = RefCell::new(String::new());
}

fn esc(b: &[u8]) -> String {
    String::from_utf8_lossy(b).escape_debug().to_string()
}

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        let mut r = Rng(seed.wrapping_mul(0x2545F4914F6CDD1D) ^ 0x9E3779B97F4A7C15);
        r.next();
        r
    }
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % (n.max(1) as u64)) as usize
    }
    fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + self.below(hi - lo + 1)
    }
    fn chance(&mut self, per_mille: u32) -> bool {
        self.below(1000) < per_mille as usize
    }
    fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
        &v[self.below(v.len())]
    }
}

#[derive(Clone)]
struct Cfg {
    scale: f64,
    max_epochs: usize,
    faults: bool,
    step_jobs: bool,
    cancel: bool,
    iters: bool,
    snaps: bool,
    compact_range: bool,
    crashes: bool,
    strict_close_order: bool,
    strict_file_leak: bool,
    strict_overlap_latch: bool,
    trace: bool,
    allow_none_durability: bool,
    foreign_lock: bool,
    early_close: bool,
    wait_reads: bool,
}

impl Cfg {
    fn from_env() -> Cfg {
        let flag = |k: &str| std::env::var(k).map(|v| v == "1").unwrap_or(false);
        Cfg {
            scale: std::env::var("SIM_SCALE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1.0),
            max_epochs: std::env::var("SIM_EPOCHS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(4),
            faults: !flag("SIM_NO_FAULTS"),
            step_jobs: !flag("SIM_NO_STEP_JOBS"),
            cancel: !flag("SIM_NO_CANCEL"),
            iters: !flag("SIM_NO_ITERS"),
            snaps: !flag("SIM_NO_SNAPS"),
            compact_range: !flag("SIM_NO_COMPACT_RANGE"),
            crashes: !flag("SIM_NO_CRASH"),
            strict_close_order: flag("SIM_STRICT_CLOSE_ORDER"),
            strict_file_leak: flag("SIM_STRICT_FILE_LEAK"),
            strict_overlap_latch: flag("SIM_STRICT_OVERLAP_LATCH"),
            trace: flag("SIM_TRACE"),
            allow_none_durability: !flag("SIM_NO_DURABILITY_NONE"),
            foreign_lock: !flag("SIM_NO_FOREIGN_LOCK"),
            early_close: !flag("SIM_NO_EARLY_CLOSE"),
            wait_reads: !flag("SIM_NO_WAIT_READS"),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum HKind {
    Read,
    Write,
}

struct FileData {
    id: FileId,
    data: Vec<u8>,
    synced: usize,
}

struct Fs {
    files: BTreeMap<String, FileData>,
    handles: BTreeMap<String, HKind>,
    locked: bool,
    unlock_failed: bool,
    notes: Vec<(String, String)>,
}

fn fname(id: FileId) -> String {
    format!("{id:?}")
}

fn io_err(msg: &str) -> Error {
    Error::new(ErrorKind::Io, msg)
}

impl Fs {
    fn new() -> Fs {
        Fs {
            files: BTreeMap::new(),
            handles: BTreeMap::new(),
            locked: false,
            unlock_failed: false,
            notes: Vec::new(),
        }
    }

    fn note(&mut self, code: &str, msg: String) {
        self.notes.push((code.to_string(), msg));
    }

    fn crash(&mut self, power_loss: bool, garbage_logs: bool, rng: &mut Rng) {
        self.handles.clear();
        self.locked = false;
        self.unlock_failed = false;
        for f in self.files.values_mut() {
            if power_loss {
                let len = f.data.len();
                let keep = match rng.below(3) {
                    0 => f.synced,
                    1 => len,
                    _ => f.synced + rng.below(len - f.synced + 1),
                };
                f.data.truncate(keep.max(f.synced.min(len)));
                if garbage_logs
                    && matches!(f.id, FileId::Log(_))
                    && f.data.len() > f.synced
                    && rng.chance(350)
                {
                    let from = f.synced;
                    let zeros = rng.chance(500);
                    for b in &mut f.data[from..] {
                        *b = if zeros { 0 } else { rng.next() as u8 };
                    }
                }
            }
            f.synced = f.data.len();
        }
    }

    fn execute(&mut self, req: IoRequest, fail: bool, rng: &mut Rng) -> IoResult {
        match req {
            IoRequest::Lock => {
                if fail {
                    return Err(io_err("injected lock failure"));
                }
                if self.locked {
                    return Err(Error::new(ErrorKind::Locked, "locked"));
                }
                self.locked = true;
                Ok(IoDone::Done)
            }
            IoRequest::Unlock => {
                if !self.handles.is_empty() {
                    let open: Vec<_> = self.handles.keys().cloned().collect();
                    self.note("HANDLES-OPEN-AT-UNLOCK", format!("{open:?}"));
                }
                if fail {
                    self.unlock_failed = true;
                    return Err(io_err("injected unlock failure"));
                }
                self.locked = false;
                Ok(IoDone::Done)
            }
            IoRequest::List => {
                if fail {
                    return Err(io_err("injected list failure"));
                }
                Ok(IoDone::Listing(self.files.values().map(|f| f.id).collect()))
            }
            IoRequest::Open(file) | IoRequest::OpenAppend(file) => {
                let kind = if matches!(req, IoRequest::OpenAppend(_)) {
                    HKind::Write
                } else {
                    HKind::Read
                };
                let n = fname(file);
                if fail {
                    return Err(io_err("injected open failure"));
                }
                if !self.files.contains_key(&n) {
                    return Err(Error::new(ErrorKind::NotFound, &format!("{n} missing")));
                }
                if self.handles.contains_key(&n) {
                    self.note("DOUBLE-OPEN", n.clone());
                    return Err(Error::new(ErrorKind::Internal, "opened twice"));
                }
                self.handles.insert(n, kind);
                Ok(IoDone::Done)
            }
            IoRequest::Close(file) => {
                let n = fname(file);
                let held = self.handles.remove(&n).is_some();
                if !held {
                    self.note("CLOSE-UNHELD", n);
                    return Err(Error::new(ErrorKind::Internal, "no handle"));
                }
                if fail {
                    return Err(io_err("injected close failure"));
                }
                Ok(IoDone::Done)
            }
            IoRequest::ReadAll(file) => {
                let n = fname(file);
                if fail {
                    return Err(io_err("injected read failure"));
                }
                match self.files.get(&n) {
                    Some(f) => Ok(IoDone::Data(Bytes::copy_from_slice(&f.data))),
                    None => Err(Error::new(ErrorKind::NotFound, &format!("{n} missing"))),
                }
            }
            IoRequest::Read { file, offset, len } => {
                let n = fname(file);
                if !self.handles.contains_key(&n) {
                    self.note("READ-UNHELD", n);
                    return Err(Error::new(ErrorKind::Internal, "no handle"));
                }
                if fail {
                    return Err(io_err("injected read failure"));
                }
                let f = self
                    .files
                    .get(&n)
                    .ok_or_else(|| Error::new(ErrorKind::NotFound, "missing"))?;
                let start = (offset as usize).min(f.data.len());
                let end = start.saturating_add(len).min(f.data.len());
                Ok(IoDone::Data(Bytes::copy_from_slice(&f.data[start..end])))
            }
            IoRequest::Create(file) => {
                let n = fname(file);
                if fail {
                    if rng.chance(500) {
                        self.files.insert(
                            n,
                            FileData {
                                id: file,
                                data: Vec::new(),
                                synced: 0,
                            },
                        );
                    }
                    return Err(io_err("injected create failure"));
                }
                if self.handles.contains_key(&n) {
                    self.note("DOUBLE-OPEN", format!("create {n}"));
                    return Err(Error::new(ErrorKind::Internal, "opened twice"));
                }
                self.files.insert(
                    n.clone(),
                    FileData {
                        id: file,
                        data: Vec::new(),
                        synced: 0,
                    },
                );
                self.handles.insert(n, HKind::Write);
                Ok(IoDone::Done)
            }
            IoRequest::Append(file, data) => {
                let n = fname(file);
                if self.handles.get(&n) != Some(&HKind::Write) {
                    self.note(
                        "APPEND-NO-WRITE-HANDLE",
                        format!("{n} {:?}", self.handles.get(&n)),
                    );
                    return Err(Error::new(ErrorKind::Internal, "no write handle"));
                }
                let Some(f) = self.files.get_mut(&n) else {
                    return Err(Error::new(ErrorKind::NotFound, "missing"));
                };
                if fail {
                    let part = rng.below(data.len() + 1);
                    f.data.extend_from_slice(&data[..part]);
                    return Err(io_err("injected append failure"));
                }
                f.data.extend_from_slice(&data);
                if rng.chance(500) {
                    Ok(IoDone::Appended(data))
                } else {
                    Ok(IoDone::Done)
                }
            }
            IoRequest::Sync(file) => {
                let n = fname(file);
                if self.handles.get(&n) != Some(&HKind::Write) {
                    self.note(
                        "SYNC-NO-WRITE-HANDLE",
                        format!("{n} {:?}", self.handles.get(&n)),
                    );
                    return Err(Error::new(ErrorKind::Internal, "no write handle"));
                }
                if fail {
                    return Err(io_err("injected sync failure"));
                }
                match self.files.get_mut(&n) {
                    Some(f) => {
                        f.synced = f.data.len();
                        Ok(IoDone::Done)
                    }
                    None => Err(Error::new(ErrorKind::NotFound, "missing")),
                }
            }
            IoRequest::Rename { from, to } => {
                let (a, b) = (fname(from), fname(to));
                if self.handles.contains_key(&a) || self.handles.contains_key(&b) {
                    self.note("RENAME-WHILE-OPEN", format!("{a} -> {b}"));
                }
                if fail {
                    return Err(io_err("injected rename failure"));
                }
                match self.files.remove(&a) {
                    Some(mut f) => {
                        f.id = to;
                        self.files.insert(b, f);
                        Ok(IoDone::Done)
                    }
                    None => Err(Error::new(ErrorKind::NotFound, "missing")),
                }
            }
            IoRequest::Remove(file) | IoRequest::Archive(file) => {
                let n = fname(file);
                if self.handles.contains_key(&n) {
                    self.note("REMOVE-WHILE-OPEN", n.clone());
                }
                if fail {
                    return Err(io_err("injected remove failure"));
                }
                match self.files.remove(&n) {
                    Some(_) => Ok(IoDone::Done),
                    None => Err(Error::new(ErrorKind::NotFound, "missing")),
                }
            }
            IoRequest::SyncDir => {
                if fail {
                    return Err(io_err("injected directory sync failure"));
                }
                Ok(IoDone::Done)
            }
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
enum Touch {
    Shared(String),
    Exclusive(String),
    Free,
    Barrier,
}

fn touch_of(r: &IoRequest) -> Touch {
    match r {
        IoRequest::ReadAll(f) | IoRequest::Read { file: f, .. } => Touch::Shared(fname(*f)),
        IoRequest::Open(f)
        | IoRequest::OpenAppend(f)
        | IoRequest::Close(f)
        | IoRequest::Create(f)
        | IoRequest::Append(f, _)
        | IoRequest::Sync(f)
        | IoRequest::Remove(f) => Touch::Exclusive(fname(*f)),
        IoRequest::Lock
        | IoRequest::Unlock
        | IoRequest::List
        | IoRequest::Rename { .. }
        | IoRequest::Archive(_) => Touch::Barrier,
        IoRequest::SyncDir => Touch::Free,
    }
}

fn conflicts(a: &Touch, b: &Touch) -> bool {
    match (a, b) {
        (Touch::Barrier, _) | (_, Touch::Barrier) => true,
        (Touch::Free, _) | (_, Touch::Free) | (Touch::Shared(_), Touch::Shared(_)) => false,
        (Touch::Shared(x) | Touch::Exclusive(x), Touch::Shared(y) | Touch::Exclusive(y)) => x == y,
    }
}

fn req_name(r: &IoRequest) -> &'static str {
    match r {
        IoRequest::Lock => "Lock",
        IoRequest::Unlock => "Unlock",
        IoRequest::List => "List",
        IoRequest::Open(_) => "Open",
        IoRequest::OpenAppend(_) => "OpenAppend",
        IoRequest::Close(_) => "Close",
        IoRequest::ReadAll(_) => "ReadAll",
        IoRequest::Read { .. } => "Read",
        IoRequest::Create(_) => "Create",
        IoRequest::Append(..) => "Append",
        IoRequest::Sync(_) => "Sync",
        IoRequest::Rename { .. } => "Rename",
        IoRequest::Remove(_) => "Remove",
        IoRequest::Archive(_) => "Archive",
        IoRequest::SyncDir => "SyncDir",
    }
}

struct Pend {
    id: IoId,
    req: Option<IoRequest>,
    result: Option<IoResult>,
    touch: Touch,
    desc: String,
    is_open: bool,
    name: String,
}

struct JobSlot {
    id: WorkId,
    job: Option<Job>,
    step_mode: bool,
    outq: VecDeque<JobReport>,
}

#[derive(Clone, Debug)]
enum StepDesc {
    First,
    Last,
    Seek(Vec<u8>),
    Next(usize, usize),
    Prev(usize, usize),
}

#[derive(Clone, Debug, PartialEq)]
enum Pos {
    Before,
    At(Vec<u8>),
    Exhausted,
}

#[derive(Clone, Copy, Debug)]
struct Ex {
    acked: usize,
    writes_before: usize,
    wait: bool,
    opening: bool,
}

#[derive(Clone, Debug)]
enum Kind {
    Write(usize),
    Get {
        key: Vec<u8>,
        snap: Option<usize>,
        ex: Ex,
    },
    GetSnap {
        ex: Ex,
    },
    NewIter {
        snap: Option<usize>,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
        ex: Ex,
    },
    Step {
        iter: usize,
        step: StepDesc,
    },
    CloseIter(usize),
    Release,
    Cancel(u64),
    Close,
    Flush {
        writes_before: usize,
    },
    Compact,
    Property(String),
    WaitIdle,
    Sizes(usize),
    Probe,
    Verify,
    Extra,
}

struct Op {
    kind: Kind,
    answered: bool,
    cancel_req: bool,
    expect_err: bool,
    after_close: bool,
    label: &'static str,
}

#[derive(Clone, Debug)]
enum WS {
    Pending,
    Acked,
    Failed(ErrorKind),
}

struct W {
    ops: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    count: u64,
    sync: bool,
    status: WS,
}

struct Sn {
    snap: Snapshot,
    k: usize,
    refs: usize,
    released: bool,
}

struct It {
    id: Option<IterId>,
    snap: Option<usize>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    cands: Vec<usize>,
    pos: Pos,
    in_flight: VecDeque<u64>,
    dead: bool,
    closed: bool,
    create_op: u64,
    errored: bool,
    hist: Vec<String>,
}

struct Carry {
    states: Vec<Rc<St>>,
    lo: usize,
    label: String,
}

struct Sim {
    cfg: Cfg,
    rng: Rng,
    opts: Options,
    max_open_files: usize,
    durability: Durability,
    pool: Vec<Vec<u8>>,
    pad_max: usize,
    fs: Fs,
    base: Time,
    vt: Duration,
    fault_rate: u32,
    faults_injected: u64,
    fault_rate_cfg: u32,
    foreign_release: Option<Duration>,
    foreign_lock: bool,
    engine: Option<Engine>,
    pend: Vec<Pend>,
    cont_pending: bool,
    jobs: Vec<JobSlot>,
    ops: HashMap<u64, Op>,
    next_op: u64,
    writes: Vec<W>,
    applied: Vec<usize>,
    states: Vec<Rc<St>>,
    seqs: Vec<u64>,
    snaps: Vec<Sn>,
    iters: Vec<It>,
    ready: Option<Result<(), Error>>,
    open_err_kind: Option<ErrorKind>,
    closed_seen: bool,
    close_sub: bool,
    close_flush: bool,
    close_ok: bool,
    engine_readers: BTreeMap<String, ()>,
    flush_must: usize,
    wid: u64,
    viol: Option<(String, String)>,
    stats: BTreeMap<String, u64>,
    actions: u64,
    max_width: usize,
    max_readers: usize,
    after_close_subs: usize,
    raw: HashMap<u64, Result<Response, Error>>,
    next_expect_err: bool,
    job_modes: HashMap<u64, bool>,
    mix_job_modes: bool,
    reuse_errored: bool,
    opts_paranoid: bool,
    write_io_failures: usize,
    old_snaps: Vec<Snapshot>,
    next_nested: bool,
    nested_ops: std::collections::HashSet<u64>,
    open_faults: bool,
}

const CAP_TRACE: usize = 4000;

impl Sim {
    fn bug(&mut self, code: &str, msg: String) {
        let tolerated = match code {
            "FLUSH-BEFORE-WRITE-ACK-WHILE-CLOSING" => !self.cfg.strict_close_order,
            "FILE-LEAK-AT-IDLE" => !self.cfg.strict_file_leak,
            "KNOWN-OVERLAP-LATCH" => !self.cfg.strict_overlap_latch,
            _ => false,
        };
        if tolerated {
            self.stat(&format!("tolerated.{code}"));
            return;
        }
        if self.viol.is_none() {
            self.viol = Some((code.to_string(), msg));
        }
    }

    fn stat(&mut self, k: &str) {
        *self.stats.entry(k.to_string()).or_insert(0) += 1;
    }

    fn tr(&self, f: impl FnOnce() -> String) {
        if self.cfg.trace {
            let line = format!("[{:>6} t={:?}] {}", self.actions, self.vt, f());
            TRACE.with(|t| {
                let mut t = t.borrow_mut();
                if t.len() >= CAP_TRACE {
                    t.pop_front();
                }
                t.push_back(line);
            });
        }
    }

    fn now(&self) -> Time {
        self.base.saturating_add(self.vt)
    }

    fn advance(&mut self, d: Duration) {
        self.vt += d;
        if let Some(at) = self.foreign_release {
            if self.vt >= at {
                self.fs.locked = false;
                self.foreign_release = None;
            }
        }
    }

    fn feed(&mut self, input: Input) {
        let now = self.now();
        if let Some(e) = self.engine.as_mut() {
            e.handle(now, input);
        }
        self.drain();
    }

    fn drain(&mut self) {
        loop {
            let out = match self.engine.as_mut() {
                Some(e) => e.poll(),
                None => None,
            };
            let Some(out) = out else { break };
            if self.closed_seen {
                match &out {
                    Output::Io(_, r, _) => {
                        let m = format!("{r:?}");
                        self.bug("IO-AFTER-CLOSE", m);
                    }
                    Output::Work(..) => self.bug("WORK-AFTER-CLOSE", String::new()),
                    Output::Ready(_) => self.bug("READY-AFTER-CLOSE", String::new()),
                    _ => {}
                }
            }
            match out {
                Output::Io(id, req, _) => self.on_io(id, req),
                Output::Ready(r) => {
                    self.tr(|| format!("READY {r:?}"));
                    if self.ready.is_some() {
                        self.bug("DOUBLE-READY", String::new());
                    }
                    if let Err(e) = &r {
                        self.open_err_kind = Some(e.kind());
                    }
                    self.ready = Some(r);
                }
                Output::Done(op, res) => self.on_done(op.0, res),
                Output::Work(id, job) => self.on_work(id, job),
                Output::Continue => {
                    self.stat("continue");
                    if self.cont_pending {
                        self.bug("DOUBLE-CONTINUE", String::new());
                    }
                    self.cont_pending = true;
                }
                Output::Abandon(id) => {
                    self.stat("abandon");
                    self.tr(|| format!("ABANDON {id:?}"));
                    if let Some(i) = self.jobs.iter().position(|s| s.id == id) {
                        if self.rng.chance(500) {
                            self.jobs[i].job = None;
                            self.jobs[i].outq.clear();
                        } else {
                            self.jobs[i].job = None;
                        }
                    }
                }
            }
        }
    }

    fn slots(&self) -> usize {
        self.max_open_files
            .clamp(74, 50_000)
            .saturating_sub(10)
            .max(1)
    }

    fn on_io(&mut self, id: IoId, req: IoRequest) {
        let touch = touch_of(&req);
        let mut clash = None;
        for p in &self.pend {
            if conflicts(&touch, &p.touch) {
                clash = Some(format!("new {:?} {:?} vs outstanding {}", id, req, p.desc));
                break;
            }
        }
        if let Some(c) = clash {
            self.bug("IO-CONFLICT", c);
        }
        let is_open = matches!(req, IoRequest::Open(_));
        let name = match &req {
            IoRequest::Open(f) | IoRequest::Close(f) => fname(*f),
            _ => String::new(),
        };
        if is_open {
            if self.engine_readers.len() >= self.slots() {
                let m = format!(
                    "{} readers already held (slots {}), opening {name}",
                    self.engine_readers.len(),
                    self.slots()
                );
                self.bug("HANDLE-BUDGET", m);
            }
            self.engine_readers.insert(name.clone(), ());
            if self.engine_readers.len() == self.slots() {
                self.stat("budget.at-limit");
            }
            self.max_readers = self.max_readers.max(self.engine_readers.len());
        }
        self.stat(&format!("io.{}", req_name(&req)));
        let desc = match &req {
            IoRequest::Append(f, d) => format!("Append({f:?}, {}B)", d.len()),
            other => format!("{other:?}"),
        };
        self.tr(|| format!("IO emit {id:?} {desc}"));
        self.pend.push(Pend {
            id,
            req: Some(req),
            result: None,
            touch,
            desc,
            is_open,
            name,
        });
        let w = self.pend.len();
        self.max_width = self.max_width.max(w);
    }

    fn on_work(&mut self, id: WorkId, job: Job) {
        let kind = job.kind();
        self.stat(match kind {
            JobKind::Flush => "job.flush",
            JobKind::Compaction => "job.compaction",
            JobKind::Decode => "job.decode",
        });
        self.tr(|| format!("WORK {id:?} {kind:?}"));
        if let Some(slot) = self.jobs.iter_mut().find(|s| s.id == id && s.job.is_none()) {
            slot.job = Some(job);
            return;
        }
        let roll = self.cfg.step_jobs && self.rng.chance(600);
        let step_mode = if self.mix_job_modes {
            roll
        } else {
            *self.job_modes.entry(id.0).or_insert(roll)
        };
        self.jobs.push(JobSlot {
            id,
            job: Some(job),
            step_mode,
            outq: VecDeque::new(),
        });
    }

    fn range_of(&self, ex: &Ex) -> (usize, usize) {
        let hi = self.applied.len();
        if !ex.wait && !ex.opening {
            return (ex.acked.min(hi), ex.acked.min(hi));
        }
        let lo = if ex.wait {
            self.applied
                .iter()
                .filter(|&&i| i < ex.writes_before)
                .count()
        } else {
            ex.acked
        };
        (lo.min(hi), hi)
    }

    fn err_ok(&self, op: &Op, e: &Error) -> bool {
        match e.kind() {
            ErrorKind::Cancelled => op.cancel_req,
            ErrorKind::Closed => self.close_sub || self.closed_seen || op.after_close,
            ErrorKind::Busy => matches!(op.kind, Kind::Write(_)),
            ErrorKind::InvalidArgument => op.expect_err,
            ErrorKind::Io => self.faults_injected > 0,
            ErrorKind::Locked => self.foreign_lock,
            k => self.open_err_kind == Some(k),
        }
    }

    fn on_done(&mut self, id: u64, res: Result<Response, Error>) {
        let Some(op) = self.ops.get_mut(&id) else {
            self.bug("UNKNOWN-OP-ANSWER", format!("op {id} {res:?}"));
            return;
        };
        if op.answered {
            let m = format!("op {id} {:?} answered twice, again with {res:?}", op.kind);
            self.bug("DOUBLE-ANSWER", m);
            return;
        }
        op.answered = true;
        let kind = op.kind.clone();
        let label = op.label;
        self.stat(&format!("answer.{label}"));
        self.tr(|| format!("DONE op{id} {kind:?} -> {}", short(&res)));
        if let Err(e) = &res {
            self.stat(&format!("err.{label}.{:?}", e.kind()));
            let op = &self.ops[&id];
            if !matches!(kind, Kind::Verify) && !self.err_ok(op, e) {
                let m = format!("op {id} {kind:?} failed with {e} (kind {:?})", e.kind());
                let code = if e.to_string().contains("not in order or overlap") {
                    "KNOWN-OVERLAP-LATCH"
                } else {
                    "UNEXPECTED-ERROR"
                };
                self.bug(code, m);
            }
        } else if self.ops[&id].expect_err && !matches!(kind, Kind::Cancel(_)) {
            let m = format!("op {id} {kind:?} succeeded but should have failed: {res:?}");
            self.bug("EXPECTED-ERROR-GOT-OK", m);
        }
        if self.closed_seen
            && !matches!(kind, Kind::Extra | Kind::Close)
            && !self.ops[&id].after_close
        {
            let m = format!(
                "op {id} {kind:?} answered after Close was answered: {}",
                short(&res)
            );
            self.bug("ANSWER-AFTER-CLOSE", m);
        }
        match kind {
            Kind::Probe | Kind::GetSnap { .. } => {
                let ex = match kind {
                    Kind::GetSnap { ex } => ex,
                    _ => Ex {
                        acked: 0,
                        writes_before: 0,
                        wait: false,
                        opening: true,
                    },
                };
                match res {
                    Ok(Response::Snapshot(s)) => {
                        if matches!(kind, Kind::Probe) {
                            if !self.applied.is_empty() {
                                self.bug("PROBE-AFTER-WRITE", String::new());
                            }
                            self.seqs = vec![s.sequence().into()];
                            self.snaps.push(Sn {
                                snap: s,
                                k: 0,
                                refs: 0,
                                released: false,
                            });
                        } else {
                            let (lo, hi) = self.range_of(&ex);
                            let seq: u64 = s.sequence().into();
                            let k = (lo..=hi).find(|&k| self.seqs.get(k) == Some(&seq));
                            match k {
                                Some(k) => self.snaps.push(Sn {
                                    snap: s,
                                    k,
                                    refs: 0,
                                    released: false,
                                }),
                                None => {
                                    let m = format!(
                                        "snapshot seq {seq} not in seqs[{lo}..={hi}] = {:?}",
                                        &self.seqs[lo.min(self.seqs.len())
                                            ..(hi + 1).min(self.seqs.len())]
                                    );
                                    self.bug("SNAPSHOT-SEQ", m);
                                }
                            }
                        }
                    }
                    Ok(other) => self.wrong(id, "Snapshot", &other),
                    Err(_) => {}
                }
            }
            Kind::Verify => {
                self.raw.insert(id, res);
            }
            Kind::Extra => {}
            Kind::Write(i) => match res {
                Ok(Response::Written) => {
                    for j in 0..i {
                        if matches!(self.writes[j].status, WS::Pending) {
                            let m = format!("write {i} acked while write {j} still pending");
                            self.bug("WRITE-ORDER", m);
                        }
                    }
                    if let Some(&last) = self.applied.last() {
                        if last > i {
                            self.bug("WRITE-ORDER", format!("write {i} acked after {last}"));
                        }
                    }
                    if self.writes[..i]
                        .iter()
                        .any(|w| matches!(w.status, WS::Failed(k) if k != ErrorKind::Busy && k != ErrorKind::Closed))
                    {
                        self.bug("ACK-AFTER-FAIL", format!("write {i} acked after an earlier write failed"));
                    }
                    self.writes[i].status = WS::Acked;
                    self.applied.push(i);
                    let mut next = (**self.states.last().unwrap()).clone();
                    for (k, v) in &self.writes[i].ops {
                        match v {
                            Some(v) => {
                                next.insert(k.clone(), v.clone());
                            }
                            None => {
                                next.remove(k);
                            }
                        }
                    }
                    self.states.push(Rc::new(next));
                    let last = *self.seqs.last().unwrap_or(&0);
                    self.seqs.push(last + self.writes[i].count);
                }
                Ok(other) => self.wrong(id, "Written", &other),
                Err(e) => {
                    if e.kind() == ErrorKind::Io {
                        self.write_io_failures += 1;
                    }
                    self.writes[i].status = WS::Failed(e.kind())
                }
            },
            Kind::Get { key, snap, ex } => match res {
                Ok(Response::Value(v)) => {
                    let (lo, hi) = match snap {
                        Some(s) => (self.snaps[s].k, self.snaps[s].k),
                        None => self.range_of(&ex),
                    };
                    if let Some(s) = snap {
                        self.snaps[s].refs -= 1;
                    }
                    let ok = (lo..=hi).any(|k| self.states[k].get(&key) == v.as_ref());
                    if !ok {
                        let exp: Vec<_> = (lo..=hi)
                            .map(|k| self.states[k].get(&key).map(|v| esc(v)))
                            .collect();
                        let m = format!(
                            "Get({}) snap={snap:?} k in {lo}..={hi}: got {:?}, expected one of {exp:?}",
                            esc(&key),
                            v.as_ref().map(|v| esc(v))
                        );
                        self.bug("GET-MISMATCH", m);
                    }
                }
                Ok(other) => self.wrong(id, "Value", &other),
                Err(_) => {
                    if let Some(s) = snap {
                        self.snaps[s].refs -= 1;
                    }
                }
            },
            Kind::NewIter {
                snap,
                lower,
                upper,
                ex,
            } => {
                let idx = self.iters.iter().position(|i| i.create_op == id).unwrap();
                match res {
                    Ok(Response::Iterator(iid)) => {
                        let cands: Vec<usize> = match snap {
                            Some(s) => vec![self.snaps[s].k],
                            None => {
                                let (lo, hi) = self.range_of(&ex);
                                (lo..=hi).collect()
                            }
                        };
                        let it = &mut self.iters[idx];
                        it.id = Some(iid);
                        it.cands = cands;
                        let _ = (lower, upper);
                    }
                    Ok(other) => self.wrong(id, "Iterator", &other),
                    Err(_) => {
                        self.iters[idx].dead = true;
                        self.iters[idx].closed = true;
                        if let Some(s) = self.iters[idx].snap {
                            self.snaps[s].refs -= 1;
                        }
                    }
                }
            }
            Kind::Step { iter, step } => self.on_step_done(id, iter, step, res),
            Kind::CloseIter(i) => match res {
                Ok(Response::Closed) => {
                    let _ = i;
                }
                Ok(other) => self.wrong(id, "Closed", &other),
                Err(_) => {}
            },
            Kind::Release => match res {
                Ok(Response::Released) => {}
                Ok(other) => self.wrong(id, "Released", &other),
                Err(_) => {}
            },
            Kind::Cancel(target) => match res {
                Ok(Response::Cancelled) => {
                    let t = &self.ops[&target];
                    if !t.answered {
                        let lab = t.label;
                        self.stat(&format!("cancel.noop.{lab}"));
                    }
                }
                Ok(other) => self.wrong(id, "Cancelled", &other),
                Err(_) => {}
            },
            Kind::Close => {
                self.closed_seen = true;
                self.close_ok = res.is_ok();
                match res {
                    Ok(Response::Closed) => {}
                    Ok(other) => self.wrong(id, "Closed", &other),
                    Err(_) => {}
                }
                self.check_closed();
            }
            Kind::Flush { writes_before } => match res {
                Ok(Response::Flushed) => {
                    let mut must = 0;
                    for j in 0..writes_before {
                        match self.writes[j].status {
                            WS::Pending => {
                                let m = format!(
                                    "Flushed while write {j} (submitted before) is unanswered"
                                );
                                let code = if self.close_sub {
                                    "FLUSH-BEFORE-WRITE-ACK-WHILE-CLOSING"
                                } else {
                                    "FLUSH-BEFORE-WRITE-ACK"
                                };
                                self.bug(code, m);
                            }
                            WS::Acked => must = j + 1,
                            WS::Failed(_) => {}
                        }
                    }
                    self.flush_must = self.flush_must.max(must);
                }
                Ok(other) => self.wrong(id, "Flushed", &other),
                Err(_) => {}
            },
            Kind::Compact => match res {
                Ok(Response::Compacted) | Err(_) => {}
                Ok(other) => self.wrong(id, "Compacted", &other),
            },
            Kind::WaitIdle => match res {
                Ok(Response::Idle) | Err(_) => {}
                Ok(other) => self.wrong(id, "Idle", &other),
            },
            Kind::Property(name) => match res {
                Ok(Response::Property(p)) => {
                    let known = name.starts_with("leveldb.num-files-at-level")
                        || name == "leveldb.stats"
                        || name == "leveldb.sstables";
                    if known && p.is_none() {
                        self.bug("PROPERTY-MISSING", name);
                    } else if !known && p.is_some() {
                        self.bug("PROPERTY-BOGUS", name);
                    }
                }
                Ok(other) => self.wrong(id, "Property", &other),
                Err(_) => {}
            },
            Kind::Sizes(n) => match res {
                Ok(Response::Sizes(v)) => {
                    if v.len() != n {
                        self.bug("SIZES-LEN", format!("{} != {n}", v.len()));
                    }
                    if self.nested_ops.remove(&id) && v.len() == 2 && v[0] > v[1] {
                        self.bug("SIZES-NOT-MONOTONIC", format!("{v:?}"));
                    }
                }
                Ok(other) => self.wrong(id, "Sizes", &other),
                Err(_) => {}
            },
        }
    }

    fn wrong(&mut self, id: u64, want: &str, got: &Response) {
        let m = format!("op {id} wanted {want} got {got:?}");
        self.bug("WRONG-RESPONSE", m);
    }

    fn view(&self, k: usize, lower: &Option<Vec<u8>>, upper: &Option<Vec<u8>>) -> Vec<Kv> {
        self.states[k]
            .iter()
            .filter(|(key, _)| {
                lower.as_ref().map_or(true, |l| *key >= l)
                    && upper.as_ref().map_or(true, |u| *key < u)
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    fn on_step_done(&mut self, id: u64, iter: usize, step: StepDesc, res: Result<Response, Error>) {
        if self.iters[iter].in_flight.front() == Some(&id) {
            self.iters[iter].in_flight.pop_front();
        } else if self.ops[&id].expect_err {
            return;
        }
        self.iters[iter]
            .hist
            .push(format!("{step:?}->{}", short(&res)));
        let resp = match res {
            Err(e) => {
                if e.kind() != ErrorKind::Cancelled {
                    self.iters[iter].errored = true;
                }
                if e.kind() == ErrorKind::Cancelled {
                    self.iters[iter].dead = true;
                    if let Some(s) = self.iters[iter].snap.take() {
                        self.snaps[s].refs -= 1;
                    }
                }
                return;
            }
            Ok(r) => r,
        };
        let actual: (Option<Kv>, Vec<Kv>, bool, bool) = match (&step, resp) {
            (StepDesc::Next(..) | StepDesc::Prev(..), Response::Entries(p)) => {
                let v: Vec<Kv> = p.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
                (None, v, p.exhausted, true)
            }
            (StepDesc::Next(1, _) | StepDesc::Prev(1, _), Response::Entry(e)) => {
                let v: Vec<Kv> = e
                    .into_iter()
                    .map(|(k, v)| (k.to_vec(), v.to_vec()))
                    .collect();
                let exhausted = v.is_empty();
                (None, v, exhausted, true)
            }
            (_, Response::Entry(e)) if !matches!(step, StepDesc::Next(..) | StepDesc::Prev(..)) => {
                (
                    e.map(|(k, v)| (k.to_vec(), v.to_vec())),
                    Vec::new(),
                    false,
                    false,
                )
            }
            (_, other) => {
                self.wrong(id, "Entry/Entries", &other);
                return;
            }
        };
        let (lower, upper, pos, cands) = {
            let it = &self.iters[iter];
            (
                it.lower.clone(),
                it.upper.clone(),
                it.pos.clone(),
                it.cands.clone(),
            )
        };
        let mut keep = Vec::new();
        let mut newpos = Pos::Exhausted;
        let mut first_exp = String::new();
        for &k in &cands {
            let view = self.view(k, &lower, &upper);
            let (e, v, ex, np) = model_step(&view, &pos, &step);
            let matches = if actual.3 {
                v == actual.1 && ex == actual.2
            } else {
                e == actual.0
            };
            if first_exp.is_empty() {
                first_exp = format!(
                    "k={k} expects entry={:?} entries={:?} exhausted={ex}",
                    e.as_ref().map(|(a, _)| esc(a)),
                    v.iter().map(|(a, _)| esc(a)).collect::<Vec<_>>()
                );
            }
            if matches {
                if keep.is_empty() {
                    newpos = np;
                }
                keep.push(k);
            }
        }
        if keep.is_empty() && self.iters[iter].errored {
            if matches!(step, StepDesc::Next(..) | StepDesc::Prev(..))
                && actual.1.is_empty()
                && actual.2
            {
                let m = format!(
                    "iter{iter} {step:?} after a failed step answered Ok(empty, exhausted) from {pos:?}; {first_exp}"
                );
                self.bug("ITER-TRUNCATED-AFTER-ERROR", m);
                return;
            }
            let it = &mut self.iters[iter];
            it.errored = false;
            it.pos = match (&actual.0, actual.1.last()) {
                (Some((k, _)), _) => Pos::At(k.clone()),
                (None, Some((k, _))) if !actual.2 => Pos::At(k.clone()),
                _ => Pos::Exhausted,
            };
            return;
        }
        if keep.is_empty() {
            let m = format!(
                "iter{iter} {step:?} from {:?} bounds [{:?},{:?}) cands {cands:?}: got entry={:?} entries={:?} exhausted={}; {first_exp}",
                pos,
                lower.as_ref().map(|k| esc(k)),
                upper.as_ref().map(|k| esc(k)),
                actual.0.as_ref().map(|(a, _)| esc(a)),
                actual.1.iter().map(|(a, _)| esc(a)).collect::<Vec<_>>(),
                actual.2
            );
            let h = &self.iters[iter].hist;
            let m = format!("{m} HIST {:?}", &h[h.len().saturating_sub(8)..]);
            self.bug("ITER-MISMATCH", m);
            return;
        }
        let it = &mut self.iters[iter];
        it.cands = keep;
        it.pos = newpos;
        it.errored = false;
    }

    fn check_closed(&mut self) {
        if !self.pend.is_empty() {
            let d: Vec<_> = self.pend.iter().map(|p| p.desc.clone()).collect();
            self.bug("IO-OUTSTANDING-AT-CLOSE", format!("{d:?}"));
        }
        if !self.fs.handles.is_empty() && !self.fs.unlock_failed {
            let h: Vec<_> = self.fs.handles.keys().cloned().collect();
            self.bug("HANDLES-LEAKED-AT-CLOSE", format!("{h:?}"));
        }
        if self.fs.locked && !self.fs.unlock_failed && self.foreign_release.is_none() {
            self.bug("LOCK-HELD-AFTER-CLOSE", String::new());
        }
        let (is_closed, has_deadline) = match self.engine.as_ref() {
            Some(e) => (e.is_closed(), e.deadline().is_some()),
            None => (true, false),
        };
        if !is_closed && self.close_ok {
            self.bug("NOT-CLOSED", "is_closed() false after Closed answer".into());
        }
        if has_deadline {
            self.bug("DEADLINE-AFTER-CLOSE", String::new());
        }
        let unanswered: Vec<String> = self
            .ops
            .iter()
            .filter(|(_, o)| !o.answered && !matches!(o.kind, Kind::Close))
            .map(|(id, o)| format!("op{id} {:?}", o.kind))
            .collect();
        if !unanswered.is_empty() {
            self.bug("UNANSWERED-AT-CLOSE", format!("{unanswered:?}"));
        }
    }

    fn deliver(&mut self, i: usize) {
        let p = self.pend.remove(i);
        let result = p.result.unwrap();
        if p.is_open {
            if result.is_err() {
                self.engine_readers.remove(&p.name);
            }
        } else if p.name.len() > 0 {
            if self.engine_readers.contains_key(&p.name) && p.desc.starts_with("Close") {
                self.engine_readers.remove(&p.name);
            }
        }
        self.tr(|| format!("IO done {:?} {} -> {}", p.id, p.desc, short_io(&result)));
        let id = p.id;
        self.feed(Input::Completed(id, result));
        if self.cfg.faults && self.rng.chance(4) {
            self.stat("dup.completion");
            self.feed(Input::Completed(id, Ok(IoDone::Done)));
        }
        if self.rng.chance(2) {
            self.stat("bogus.completion");
            self.feed(Input::Completed(IoId(u64::MAX - 7), Ok(IoDone::Done)));
        }
    }

    fn exec(&mut self, i: usize) {
        let req = self.pend[i].req.take().unwrap();
        let fail = self.fault_rate > 0 && self.rng.chance(self.fault_rate);
        if fail {
            self.faults_injected += 1;
            self.stat(&format!("fault.{}", req_name(&req)));
        }
        let result = self.fs.execute(req, fail, &mut self.rng);
        self.pend[i].result = Some(result);
        self.tr(|| format!("IO exec {:?} {}", self.pend[i].id, self.pend[i].desc));
        let notes: Vec<_> = self.fs.notes.drain(..).collect();
        for (c, m) in notes {
            if c == "CLOSE-UNHELD" {
                self.stat("note.close-unheld");
            } else {
                self.bug(&c, m);
            }
        }
    }

    fn job_action(&mut self, i: usize) {
        let step_mode = self.jobs[i].step_mode;
        let Some(job) = self.jobs[i].job.take() else {
            return;
        };
        if step_mode {
            let mut job = job;
            self.stat("job.step");
            match job.step() {
                JobStep::More => self.jobs[i].job = Some(job),
                JobStep::Wait => {
                    self.stat("job.wait");
                    self.jobs[i].outq.push_back(JobReport::Wait(job));
                }
                other => {
                    let ra = matches!(other, JobStep::ReadAhead(_));
                    let out = matches!(other, JobStep::Output(_));
                    if ra {
                        self.stat("job.readahead");
                    }
                    if out {
                        self.stat("job.output");
                    }
                    let report = other.into_report().unwrap();
                    let done = matches!(report, JobReport::Done(_));
                    self.jobs[i].outq.push_back(report);
                    if !done {
                        self.jobs[i].job = Some(job);
                    }
                }
            }
        } else {
            self.stat("job.run");
            let report = job.run();
            self.jobs[i].outq.push_back(report);
        }
    }

    fn report_action(&mut self, i: usize) {
        let id = self.jobs[i].id;
        let report = self.jobs[i].outq.pop_front().unwrap();
        self.tr(|| format!("WORK report {id:?} {report:?}"));
        if self.jobs[i].job.is_none() && self.jobs[i].outq.is_empty() {
            self.jobs.remove(i);
        }
        self.feed(Input::Work(id, report));
    }

    fn tick_action(&mut self) {
        let d = self.engine.as_ref().and_then(|e| e.deadline());
        match d {
            Some(d) => {
                let now = self.now();
                if d > now && self.rng.chance(850) {
                    let need = d.saturating_since(self.base);
                    let jump = need.saturating_sub(self.vt);
                    self.advance(jump);
                } else {
                    let step = Duration::from_micros(self.rng.below(2000) as u64);
                    self.advance(step);
                }
            }
            None => {
                let step = Duration::from_micros(self.rng.below(5000) as u64);
                self.advance(step);
            }
        }
        self.stat("tick");
        self.feed(Input::Tick);
    }

    fn step_once(&mut self, allow_submit: bool) -> bool {
        self.actions += 1;
        let issued: Vec<usize> = (0..self.pend.len())
            .filter(|&i| self.pend[i].req.is_some())
            .collect();
        let executed: Vec<usize> = (0..self.pend.len())
            .filter(|&i| self.pend[i].result.is_some())
            .collect();
        let runnable: Vec<usize> = (0..self.jobs.len())
            .filter(|&i| self.jobs[i].job.is_some())
            .collect();
        let reports: Vec<usize> = (0..self.jobs.len())
            .filter(|&i| !self.jobs[i].outq.is_empty())
            .collect();
        let has_deadline = self.engine.as_ref().is_some_and(|e| e.deadline().is_some())
            || self.foreign_release.is_some() && self.ready.is_none();
        let mut acts: Vec<(u32, u8)> = Vec::new();
        if !issued.is_empty() {
            acts.push((6, 0));
        }
        if !executed.is_empty() {
            acts.push((6, 1));
        }
        if !runnable.is_empty() {
            acts.push((3, 2));
        }
        if !reports.is_empty() {
            acts.push((3, 3));
        }
        if has_deadline {
            acts.push((if allow_submit { 2 } else { 4 }, 4));
        }
        if self.cont_pending {
            acts.push((4, 6));
        }
        if allow_submit {
            acts.push((7, 5));
            acts.push((1, 4));
        }
        if acts.is_empty() {
            return false;
        }
        let total: u32 = acts.iter().map(|a| a.0).sum();
        let mut r = self.rng.below(total as usize) as u32;
        let mut chosen = acts[0].1;
        for (w, a) in &acts {
            if r < *w {
                chosen = *a;
                break;
            }
            r -= *w;
        }
        if allow_submit && self.rng.chance(150) {
            let d = Duration::from_micros(self.rng.below(300) as u64);
            self.advance(d);
        }
        match chosen {
            0 => {
                let i = *self.rng.pick(&issued);
                self.exec(i);
                if self.rng.chance(350) {
                    self.deliver(i);
                }
            }
            1 => {
                let i = *self.rng.pick(&executed);
                self.deliver(i);
            }
            2 => {
                let i = *self.rng.pick(&runnable);
                self.job_action(i);
            }
            3 => {
                let i = *self.rng.pick(&reports);
                self.report_action(i);
            }
            4 => self.tick_action(),
            6 => {
                self.cont_pending = false;
                self.feed(Input::Continue);
            }
            _ => self.submit_random(),
        }
        true
    }

    fn submit(&mut self, kind: Kind, request: Request, label: &'static str) -> u64 {
        let id = self.next_op;
        self.next_op += 1;
        let after_close = self.close_sub || self.closed_seen;
        self.ops.insert(
            id,
            Op {
                kind,
                answered: false,
                cancel_req: false,
                expect_err: std::mem::take(&mut self.next_expect_err),
                after_close,
                label,
            },
        );
        self.stat(&format!("submit.{label}"));
        self.tr(|| format!("SUBMIT op{id} {label}: {request:?}"));
        self.feed(Input::Request(OpId(id), request));
        id
    }

    fn gen_key(&mut self) -> Vec<u8> {
        if self.rng.chance(50) {
            let n = self.rng.range(0, 6);
            return (0..n)
                .map(|_| *self.rng.pick(&[0u8, 1, b'a', b'k', 0xff]))
                .collect();
        }
        self.rng.pick(&self.pool.clone()).clone()
    }

    fn read_opts(&mut self) -> ReadOptions {
        ReadOptions::default()
            .wait_for_pending_writes(self.cfg.wait_reads && self.rng.chance(250))
            .verify_checksums(self.rng.chance(300))
            .fill_cache(self.rng.chance(700))
    }

    fn ex(&self, wait: bool) -> Ex {
        Ex {
            acked: self.applied.len(),
            writes_before: self.writes.len(),
            wait,
            opening: self.ready.is_none(),
        }
    }

    fn value(&mut self, wid: u64, i: usize) -> Vec<u8> {
        let mut v = format!("w{wid}.{i}|").into_bytes();
        let pad = if self.rng.chance(15) {
            self.rng.range(2000, 6000)
        } else {
            self.rng.below(self.pad_max + 1)
        };
        let c = b'a' + self.rng.below(26) as u8;
        v.extend(std::iter::repeat(c).take(pad));
        v
    }

    fn submit_write(&mut self) {
        let n = if self.rng.chance(40) {
            0
        } else {
            self.rng.range(1, 4)
        };
        let mut batch = WriteBatch::new();
        let mut ops = Vec::new();
        let wid = self.wid;
        self.wid += 1;
        for i in 0..n {
            let k = self.gen_key();
            if self.rng.chance(300) {
                batch.delete(&k);
                ops.push((k, None));
            } else {
                let v = self.value(wid, i);
                batch.put(&k, &v);
                ops.push((k, Some(v)));
            }
        }
        let sync = self.rng.chance(300);
        let count = batch.count() as u64;
        let idx = self.writes.len();
        self.writes.push(W {
            ops,
            count,
            sync,
            status: WS::Pending,
        });
        self.submit(Kind::Write(idx), Request::Write { batch, sync }, "write");
    }

    fn live_snaps(&self) -> Vec<usize> {
        (0..self.snaps.len())
            .filter(|&i| !self.snaps[i].released)
            .collect()
    }

    fn submit_random(&mut self) {
        if self.close_sub || self.closed_seen {
            if self.after_close_subs < 6 && self.rng.chance(200) {
                self.after_close_subs += 1;
                let id = self.next_op;
                let req = match self.rng.below(4) {
                    0 => {
                        let mut b = WriteBatch::new();
                        b.put(b"x", b"y");
                        Request::Write {
                            batch: b,
                            sync: false,
                        }
                    }
                    1 => Request::Get {
                        key: b"x".to_vec(),
                        snapshot: None,
                        options: ReadOptions::default(),
                    },
                    2 => Request::Flush,
                    _ => Request::WaitIdle,
                };
                self.next_expect_err = true;
                self.submit(Kind::Extra, req, "extra");
                let _ = id;
            }
            return;
        }
        let mut weights: Vec<(u32, &'static str)> = vec![
            (30, "write"),
            (14, "get"),
            (2, "flush"),
            (1, "waitidle"),
            (2, "sizes"),
            (2, "prop"),
            (1, "foreign"),
        ];
        if self.cfg.snaps {
            weights.push((3, "getsnap"));
            weights.push((3, "relsnap"));
        }
        if self.cfg.iters {
            weights.push((4, "newiter"));
            weights.push((16, "step"));
            weights.push((2, "closeiter"));
        }
        if self.cfg.compact_range {
            weights.push((2, "compact"));
        }
        if self.cfg.cancel {
            weights.push((5, "cancel"));
        }
        let total: u32 = weights.iter().map(|w| w.0).sum();
        let mut r = self.rng.below(total as usize) as u32;
        let mut what = "write";
        for (w, n) in &weights {
            if r < *w {
                what = n;
                break;
            }
            r -= *w;
        }
        match what {
            "write" => {
                let n = if self.rng.chance(100) {
                    self.rng.range(2, 6)
                } else {
                    1
                };
                for _ in 0..n {
                    self.submit_write();
                }
            }
            "get" => {
                let key = self.gen_key();
                let live = self.live_snaps();
                let snap = if !live.is_empty() && self.rng.chance(400) {
                    Some(*self.rng.pick(&live))
                } else {
                    None
                };
                let options = self.read_opts();
                if let Some(s) = snap {
                    self.snaps[s].refs += 1;
                }
                let ex = self.ex(options.wait_for_pending_writes);
                let snapshot = snap.map(|s| self.snaps[s].snap);
                self.submit(
                    Kind::Get {
                        key: key.clone(),
                        snap,
                        ex,
                    },
                    Request::Get {
                        key,
                        snapshot,
                        options,
                    },
                    "get",
                );
            }
            "getsnap" => {
                if self.live_snaps().len() < 4 {
                    let options = self.read_opts();
                    let ex = self.ex(options.wait_for_pending_writes);
                    self.submit(
                        Kind::GetSnap { ex },
                        Request::GetSnapshot { options },
                        "getsnap",
                    );
                }
            }
            "relsnap" => {
                let cands: Vec<usize> = self
                    .live_snaps()
                    .into_iter()
                    .filter(|&i| self.snaps[i].refs == 0)
                    .collect();
                if !cands.is_empty() {
                    let i = *self.rng.pick(&cands);
                    self.snaps[i].released = true;
                    let s = self.snaps[i].snap;
                    self.submit(Kind::Release, Request::ReleaseSnapshot(s), "relsnap");
                }
            }
            "newiter" => {
                if self.iters.iter().filter(|i| !i.closed).count() < 4 {
                    let live = self.live_snaps();
                    let snap = if !live.is_empty() && self.rng.chance(400) {
                        Some(*self.rng.pick(&live))
                    } else {
                        None
                    };
                    let (mut lower, mut upper) = (None, None);
                    if self.rng.chance(400) {
                        lower = Some(self.gen_key());
                    }
                    if self.rng.chance(400) {
                        upper = Some(self.gen_key());
                    }
                    let options = self.read_opts();
                    if let Some(s) = snap {
                        self.snaps[s].refs += 1;
                    }
                    let ex = self.ex(options.wait_for_pending_writes);
                    let snapshot = snap.map(|s| self.snaps[s].snap);
                    let op = self.next_op;
                    self.iters.push(It {
                        id: None,
                        snap,
                        lower: lower.clone(),
                        upper: upper.clone(),
                        cands: Vec::new(),
                        pos: Pos::Before,
                        in_flight: VecDeque::new(),
                        dead: false,
                        closed: false,
                        create_op: op,
                        errored: false,
                        hist: Vec::new(),
                    });
                    self.submit(
                        Kind::NewIter {
                            snap,
                            lower: lower.clone(),
                            upper: upper.clone(),
                            ex,
                        },
                        Request::NewIterator {
                            snapshot,
                            bounds: half_open(&lower, &upper),
                            options,
                        },
                        "newiter",
                    );
                }
            }
            "step" => {
                let reuse = self.reuse_errored;
                let junk = self.rng.chance(40);
                let cands: Vec<usize> = (0..self.iters.len())
                    .filter(|&i| {
                        self.iters[i].id.is_some()
                            && (reuse || !self.iters[i].errored)
                            && (junk || !(self.iters[i].closed || self.iters[i].dead))
                    })
                    .collect();
                if cands.is_empty() {
                    return;
                }
                let i = *self.rng.pick(&cands);
                let busy = !self.iters[i].in_flight.is_empty();
                if busy && !self.rng.chance(30) {
                    return;
                }
                let full = self.iters[i].in_flight.len() >= 64;
                let me = *self.rng.pick(&[1usize, 1, 2, 3, 5, 10, 100, 5000]);
                let mb = *self.rng.pick(&[1usize, 30, 200, 1000, usize::MAX]);
                let step = match self.rng.below(100) {
                    0..=7 => StepDesc::First,
                    8..=15 => StepDesc::Last,
                    16..=33 => StepDesc::Seek(self.gen_key()),
                    34..=67 => StepDesc::Next(me, mb),
                    _ => StepDesc::Prev(me, mb),
                };
                let single = self.rng.below(2) == 0;
                let req_step = match &step {
                    StepDesc::First => IterStep::SeekFirst,
                    StepDesc::Last => IterStep::SeekLast,
                    StepDesc::Seek(k) => IterStep::Seek(k.clone()),
                    StepDesc::Next(1, _) if single => IterStep::Next1,
                    StepDesc::Prev(1, _) if single => IterStep::Prev1,
                    StepDesc::Next(a, b) => IterStep::Next {
                        max_entries: *a,
                        max_bytes: *b,
                    },
                    StepDesc::Prev(a, b) => IterStep::Prev {
                        max_entries: *a,
                        max_bytes: *b,
                    },
                };
                let expect_err = full || self.iters[i].dead || self.iters[i].closed;
                let id = self.iters[i].id.unwrap();
                self.next_expect_err = expect_err;
                let op = self.submit(
                    Kind::Step { iter: i, step },
                    Request::Iter { id, step: req_step },
                    "step",
                );
                if !expect_err && !self.ops[&op].answered {
                    self.iters[i].in_flight.push_back(op);
                }
            }
            "closeiter" => {
                let cands: Vec<usize> = (0..self.iters.len())
                    .filter(|&i| self.iters[i].id.is_some() && !self.iters[i].closed)
                    .collect();
                if cands.is_empty() {
                    return;
                }
                let i = *self.rng.pick(&cands);
                self.iters[i].closed = true;
                if let Some(s) = self.iters[i].snap.take() {
                    self.snaps[s].refs -= 1;
                }
                let id = self.iters[i].id.unwrap();
                let inflight = std::mem::take(&mut self.iters[i].in_flight);
                for step_op in inflight {
                    if let Some(o) = self.ops.get_mut(&step_op) {
                        o.expect_err = true;
                    }
                }
                self.submit(Kind::CloseIter(i), Request::CloseIterator(id), "closeiter");
            }
            "foreign" => {
                if let Some(&snap) = self.old_snaps.first() {
                    self.next_expect_err = true;
                    self.submit(
                        Kind::Extra,
                        Request::Get {
                            key: b"x".to_vec(),
                            snapshot: Some(snap),
                            options: ReadOptions::default(),
                        },
                        "foreign",
                    );
                }
            }
            "flush" => {
                let wb = self.writes.len();
                self.submit(Kind::Flush { writes_before: wb }, Request::Flush, "flush");
            }
            "compact" => {
                let from = if self.rng.chance(500) {
                    Some(self.gen_key())
                } else {
                    None
                };
                let to = if self.rng.chance(500) {
                    Some(self.gen_key())
                } else {
                    None
                };
                self.submit(Kind::Compact, Request::CompactRange { from, to }, "compact");
            }
            "waitidle" => {
                self.submit(Kind::WaitIdle, Request::WaitIdle, "waitidle");
            }
            "sizes" => {
                let n = self.rng.range(0, 3);
                let mut ranges: Vec<(Vec<u8>, Vec<u8>)> =
                    (0..n).map(|_| (self.gen_key(), self.gen_key())).collect();
                if self.rng.chance(500) {
                    let mut ks = [self.gen_key(), self.gen_key(), self.gen_key()];
                    ks.sort();
                    ranges = vec![
                        (ks[0].clone(), ks[1].clone()),
                        (ks[0].clone(), ks[2].clone()),
                    ];
                    self.next_nested = true;
                }
                let n = ranges.len();
                if std::mem::take(&mut self.next_nested) {
                    self.nested_ops.insert(self.next_op);
                }
                self.submit(Kind::Sizes(n), Request::ApproximateSizes(ranges), "sizes");
            }
            "prop" => {
                let name = self
                    .rng
                    .pick(&[
                        "leveldb.num-files-at-level0",
                        "leveldb.num-files-at-level1",
                        "leveldb.stats",
                        "leveldb.sstables",
                        "leveldb.bogus",
                        "nonsense",
                    ])
                    .to_string();
                self.submit(
                    Kind::Property(name.clone()),
                    Request::Property(name),
                    "prop",
                );
            }
            "cancel" => {
                let cands: Vec<u64> = self
                    .ops
                    .iter()
                    .filter(|(_, o)| {
                        !o.answered
                            && matches!(
                                o.kind,
                                Kind::Get { .. }
                                    | Kind::GetSnap { .. }
                                    | Kind::NewIter { .. }
                                    | Kind::Step { .. }
                                    | Kind::Sizes(_)
                                    | Kind::Flush { .. }
                                    | Kind::Write(_)
                                    | Kind::WaitIdle
                                    | Kind::Compact
                            )
                    })
                    .map(|(id, _)| *id)
                    .collect();
                let mut cands = cands;
                cands.sort();
                if cands.is_empty() {
                    return;
                }
                let t = *self.rng.pick(&cands);
                self.ops.get_mut(&t).unwrap().cancel_req = true;
                self.submit(Kind::Cancel(t), Request::Cancel(OpId(t)), "cancel");
                if let Some(o) = self.ops.get(&t) {
                    if o.answered {
                        if let Kind::Step { iter, .. } = &o.kind {
                            let _ = iter;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn run_until(&mut self, what: &str, mut done: impl FnMut(&Sim) -> bool, allow_submit: bool) {
        let mut n = 0u64;
        while !done(self) && self.viol.is_none() {
            n += 1;
            if n > 3_000_000 {
                self.bug("LIVELOCK", format!("{what}: no progress after {n} actions"));
                return;
            }
            if !self.step_once(allow_submit) {
                if !done(self) {
                    let un: Vec<String> = self
                        .ops
                        .iter()
                        .filter(|(_, o)| !o.answered)
                        .map(|(id, o)| format!("op{id} {:?}", o.kind))
                        .collect();
                    self.bug(
                        "STALL",
                        format!("{what}: nothing left to do; unanswered {un:?}"),
                    );
                }
                return;
            }
        }
    }

    fn quiesce(&mut self) {
        let mut n = 0u64;
        while self.viol.is_none() && self.step_once(false) {
            n += 1;
            if n > 3_000_000 {
                self.bug("LIVELOCK", "quiesce".into());
            }
        }
        if self.viol.is_none() {
            let un: Vec<String> = self
                .ops
                .iter()
                .filter(|(_, o)| !o.answered)
                .map(|(id, o)| format!("op{id} {:?}", o.kind))
                .collect();
            if !un.is_empty() {
                let diag = self.diagnose();
                self.bug("STALL", format!("unanswered after quiesce: {un:?}; {diag}"));
            }
        }
    }

    fn await_op(&mut self, id: u64) {
        let what = format!("await op{id}");
        self.run_until(&what, move |s| s.ops[&id].answered, false);
    }
}

fn short(r: &Result<Response, Error>) -> String {
    match r {
        Ok(Response::Entries(p)) => format!("Ok(Entries {} exh={})", p.len(), p.exhausted),
        Ok(r) => {
            let s = format!("{r:?}");
            s.chars().take(160).collect()
        }
        Err(e) => format!("Err({:?}: {e})", e.kind()),
    }
}

fn short_io(r: &IoResult) -> String {
    match r {
        Ok(IoDone::Data(d)) => format!("Data({}B)", d.len()),
        Ok(other) => format!("{other:?}").chars().take(80).collect(),
        Err(e) => format!("Err({:?})", e.kind()),
    }
}

fn model_step(view: &[Kv], pos: &Pos, step: &StepDesc) -> (Option<Kv>, Vec<Kv>, bool, Pos) {
    let at = |i: usize| -> (Option<Kv>, Pos) {
        match view.get(i) {
            Some(e) => (Some(e.clone()), Pos::At(e.0.clone())),
            None => (None, Pos::Exhausted),
        }
    };
    match step {
        StepDesc::First => {
            let (e, p) = at(0);
            (e, vec![], false, p)
        }
        StepDesc::Last => {
            let (e, p) = if view.is_empty() {
                (None, Pos::Exhausted)
            } else {
                at(view.len() - 1)
            };
            (e, vec![], false, p)
        }
        StepDesc::Seek(t) => {
            let i = view.partition_point(|e| e.0.as_slice() < t.as_slice());
            let (e, p) = at(i);
            (e, vec![], false, p)
        }
        StepDesc::Next(me, mb) => {
            let me = (*me).clamp(1, 4096);
            let mut idx = match pos {
                Pos::Exhausted => return (None, vec![], true, Pos::Exhausted),
                Pos::Before => 0,
                Pos::At(k) => view.partition_point(|e| e.0.as_slice() <= k.as_slice()),
            };
            let mut out: Vec<Kv> = Vec::new();
            let mut bytes = 0usize;
            let mut newpos;
            loop {
                if idx >= view.len() {
                    newpos = Pos::Exhausted;
                    return (None, out, true, newpos);
                }
                let e = &view[idx];
                out.push(e.clone());
                bytes += e.0.len() + e.1.len();
                newpos = Pos::At(e.0.clone());
                if out.len() >= me || bytes >= *mb {
                    return (None, out, false, newpos);
                }
                idx += 1;
            }
        }
        StepDesc::Prev(me, mb) => {
            let me = (*me).clamp(1, 4096);
            let start = match pos {
                Pos::Exhausted => return (None, vec![], true, Pos::Exhausted),
                Pos::Before => return (None, vec![], true, Pos::Before),
                Pos::At(k) => view.partition_point(|e| e.0.as_slice() < k.as_slice()) as isize,
            };
            let mut cur = start - 1;
            let mut out: Vec<Kv> = Vec::new();
            let mut bytes = 0usize;
            loop {
                if cur < 0 {
                    return (None, out, true, Pos::Exhausted);
                }
                let e = &view[cur as usize];
                out.push(e.clone());
                bytes += e.0.len() + e.1.len();
                let np = Pos::At(e.0.clone());
                if out.len() >= me || bytes >= *mb {
                    return (None, out, false, np);
                }
                cur -= 1;
            }
        }
    }
}

fn apply_ops(state: &St, ops: &[(Vec<u8>, Option<Vec<u8>>)]) -> St {
    let mut next = state.clone();
    for (k, v) in ops {
        match v {
            Some(v) => {
                next.insert(k.clone(), v.clone());
            }
            None => {
                next.remove(k);
            }
        }
    }
    next
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    CloseFlush,
    CloseNoFlush,
    CrashProcess,
    CrashPower,
    CloseFlushThenPower,
    CloseNoFlushThenPower,
    QuiesceThenCrashPower,
    QuiesceThenCrashProcess,
}

fn gen_opts(rng: &mut Rng, durability: Durability, max_open: usize) -> Options {
    let write_buffer = *rng.pick(&[256usize, 512, 1024, 2048, 4096]);
    let c0 = rng.range(1, 4);
    let slow = c0 + rng.range(0, 2);
    let stop = slow + rng.range(0, 3);
    let mut opts = Options::default()
        .create_if_missing(true)
        .write_buffer_size(write_buffer)
        .block_size(*rng.pick(&[32usize, 64, 128, 256, 1024]))
        .max_file_size(*rng.pick(&[256usize, 512, 1024, 4096]))
        .l0_compaction_trigger(c0)
        .l0_slowdown_writes_trigger(slow)
        .l0_stop_writes_trigger(stop)
        .level_base_bytes(*rng.pick(&[1024usize, 4096, 16384]))
        .level_size_multiplier(*rng.pick(&[2usize, 3, 10]))
        .max_open_files(max_open)
        .block_restart_interval(*rng.pick(&[1usize, 4, 16]))
        .durability(durability)
        .reuse_logs(rng.chance(300))
        .reuse_manifest(rng.chance(300))
        .sync_each_chunk(rng.chance(300))
        .verify_checksums(rng.chance(500))
        .paranoid_checks(rng.chance(250))
        .block_cache_capacity(*rng.pick(&[0usize, 1024, 1 << 20]));
    if rng.chance(400) {
        opts = opts.no_compression();
    }
    if rng.chance(500) {
        opts = opts.bloom_filter(10);
    } else {
        opts = opts.no_filter();
    }
    if rng.chance(150) {
        opts = opts.max_queued_write_bytes(*rng.pick(&[200usize, 2000, 20000]));
    }
    if rng.chance(300) {
        opts = opts.flush_parts(*rng.pick(&[2usize, 3, 5]));
    }
    if rng.chance(300) {
        opts = opts.compaction_parts(*rng.pick(&[2usize, 3, 5]));
    }
    opts
}

impl Sim {
    fn new(seed: u64, cfg: Cfg) -> Sim {
        let mut rng = Rng::new(seed);
        let durability = if cfg.allow_none_durability && rng.chance(120) {
            Durability::None
        } else {
            Durability::Full
        };
        let max_open = *rng.pick(&[74usize, 74, 74, 100, 1000]);
        let opts = gen_opts(&mut rng, durability, max_open);
        let npool = rng.range(6, 60);
        let mut pool: Vec<Vec<u8>> = (0..npool)
            .map(|_| {
                let n = rng.range(1, 10);
                (0..n)
                    .map(|_| *rng.pick(&[0u8, 1, b'a', b'b', b'k', 0xfe, 0xff]))
                    .collect()
            })
            .collect();
        pool.sort();
        pool.dedup();
        let pad_max = *rng.pick(&[0usize, 10, 60, 300]);
        let fault_rate_cfg = if cfg.faults && rng.chance(450) {
            *rng.pick(&[1u32, 3, 10, 25])
        } else {
            0
        };
        Sim {
            cfg,
            rng,
            opts,
            max_open_files: max_open,
            durability,
            pool,
            pad_max,
            fs: Fs::new(),
            base: Time::ZERO,
            vt: Duration::ZERO,
            fault_rate: 0,
            faults_injected: 0,
            fault_rate_cfg,
            foreign_release: None,
            foreign_lock: false,
            engine: None,
            pend: Vec::new(),
            cont_pending: false,
            jobs: Vec::new(),
            ops: HashMap::new(),
            next_op: 1,
            writes: Vec::new(),
            applied: Vec::new(),
            states: Vec::new(),
            seqs: Vec::new(),
            snaps: Vec::new(),
            iters: Vec::new(),
            ready: None,
            open_err_kind: None,
            closed_seen: false,
            close_sub: false,
            close_flush: false,
            close_ok: false,
            engine_readers: BTreeMap::new(),
            flush_must: 0,
            wid: 0,
            viol: None,
            stats: BTreeMap::new(),
            actions: 0,
            max_width: 0,
            max_readers: 0,
            after_close_subs: 0,
            raw: HashMap::new(),
            next_expect_err: false,
            job_modes: HashMap::new(),
            opts_paranoid: false,
            write_io_failures: 0,
            old_snaps: Vec::new(),
            next_nested: false,
            nested_ops: std::collections::HashSet::new(),
            open_faults: false,
            reuse_errored: std::env::var("SIM_REUSE_ERRORED_ITERS")
                .map(|v| v == "1")
                .unwrap_or(false),
            mix_job_modes: std::env::var("SIM_MIX_JOB_MODES")
                .map(|v| v == "1")
                .unwrap_or(false),
        }
    }

    fn begin_epoch(&mut self, epoch: usize, base: Rc<St>) {
        self.pend.clear();
        self.cont_pending = false;
        self.jobs.clear();
        self.job_modes.clear();
        self.ops.clear();
        self.writes.clear();
        self.applied.clear();
        self.states = vec![base];
        self.seqs.clear();
        self.iters.clear();
        self.ready = None;
        self.open_err_kind = None;
        self.closed_seen = false;
        self.close_sub = false;
        self.close_ok = false;
        self.engine_readers.clear();
        self.flush_must = 0;
        self.after_close_subs = 0;
        self.foreign_lock = false;
        self.foreign_release = None;
        self.opts_paranoid = format!("{:?}", self.opts).contains("paranoid_checks: true");
        self.write_io_failures = 0;
        for sn in self.snaps.drain(..) {
            self.old_snaps.push(sn.snap);
        }
        self.old_snaps.truncate(8);
        let mut opts = self.opts.clone();
        if epoch > 0 && self.cfg.foreign_lock && self.rng.chance(40) {
            self.fs.locked = true;
            self.foreign_lock = true;
            self.foreign_release =
                Some(self.vt + Duration::from_micros(self.rng.below(150_000) as u64));
        }
        let _ = &mut opts;
        let now = self.now();
        self.open_faults = epoch > 0 && self.cfg.faults && self.rng.chance(250);
        self.fault_rate = if epoch == 0 {
            self.fault_rate_cfg
        } else if self.open_faults {
            *self.rng.pick(&[3u32, 10, 40])
        } else {
            0
        };
        let opts = opts.instance_tag(epoch as u64 + 1);
        self.engine = Some(Engine::open(opts, now).expect("options are valid"));
        self.drain();
        let probe = self.next_op;
        self.submit(
            Kind::Probe,
            Request::GetSnapshot {
                options: ReadOptions::default(),
            },
            "probe",
        );
        let _ = probe;
    }

    fn wait_ready(&mut self) {
        self.run_until("ready", |s| s.ready.is_some(), false);
    }
}

impl Sim {
    fn call_raw(&mut self, req: Request) -> Option<Result<Response, Error>> {
        let id = self.next_op;
        self.submit(Kind::Verify, req, "verify");
        self.await_op(id);
        self.raw.remove(&id)
    }

    fn recovered_state(&mut self) -> Option<St> {
        let r = self.call_raw(Request::NewIterator {
            snapshot: None,
            bounds: Bounds::all(),
            options: ReadOptions::default(),
        })?;
        let iid = match r {
            Ok(Response::Iterator(i)) => i,
            other => {
                self.bug("VERIFY-ERROR", format!("NewIterator {other:?}"));
                return None;
            }
        };
        let mut found = St::new();
        let mut last: Option<Vec<u8>> = None;
        loop {
            let me = *self.rng.pick(&[1usize, 3, 7, 50]);
            let r = self.call_raw(Request::Iter {
                id: iid,
                step: IterStep::Next {
                    max_entries: me,
                    max_bytes: usize::MAX,
                },
            })?;
            match r {
                Ok(Response::Entries(p)) => {
                    for (k, v) in p.iter() {
                        if let Some(l) = &last {
                            if l.as_slice() >= k {
                                self.bug("VERIFY-UNSORTED", format!("{} then {}", esc(l), esc(k)));
                            }
                        }
                        last = Some(k.to_vec());
                        found.insert(k.to_vec(), v.to_vec());
                    }
                    if p.exhausted {
                        break;
                    }
                    if p.is_empty() {
                        self.bug("VERIFY-ERROR", "empty non-exhausted page".into());
                        return None;
                    }
                }
                other => {
                    self.bug("VERIFY-ERROR", format!("Next {other:?}"));
                    return None;
                }
            }
        }
        let _ = self.call_raw(Request::CloseIterator(iid))?;
        let mut keys: Vec<Vec<u8>> = self.pool.clone();
        keys.extend(found.keys().cloned());
        keys.sort();
        keys.dedup();
        for key in keys {
            let r = self.call_raw(Request::Get {
                key: key.clone(),
                snapshot: None,
                options: ReadOptions::default().verify_checksums(true),
            })?;
            match r {
                Ok(Response::Value(v)) => {
                    if v.as_ref() != found.get(&key) {
                        let m = format!(
                            "Get({}) = {:?} but the scan had {:?}",
                            esc(&key),
                            v.as_ref().map(|v| esc(v)),
                            found.get(&key).map(|v| esc(v))
                        );
                        self.bug("VERIFY-GET-VS-SCAN", m);
                    }
                }
                other => {
                    self.bug("VERIFY-ERROR", format!("Get {other:?}"));
                    return None;
                }
            }
        }
        Some(found)
    }

    fn diagnose(&mut self) -> String {
        let mut out = String::new();
        for level in 0..7 {
            if let Some(Ok(Response::Property(Some(v)))) = self.call_raw(Request::Property(
                format!("leveldb.num-files-at-level{level}"),
            )) {
                out.push_str(&format!("L{level}={} ", v.trim()));
            }
        }
        out.push_str(&format!("opts={:?} ", self.opts));
        out.push_str(&format!(
            "files={:?}",
            self.fs.files.keys().collect::<Vec<_>>()
        ));
        out
    }

    fn leak_check(&mut self) {
        self.stat("leakcheck.ran");
        let iters: Vec<IterId> = self
            .iters
            .iter()
            .filter(|i| i.id.is_some() && !i.closed && !i.dead)
            .filter_map(|i| i.id)
            .collect();
        for id in iters {
            if self.call_raw(Request::CloseIterator(id)).is_none() {
                return;
            }
        }
        let snaps: Vec<Snapshot> = self
            .snaps
            .iter()
            .filter(|s| !s.released)
            .map(|s| s.snap)
            .collect();
        for s in snaps {
            if self.call_raw(Request::ReleaseSnapshot(s)).is_none() {
                return;
            }
        }
        match self.call_raw(Request::WaitIdle) {
            Some(Ok(Response::Idle)) => {}
            other => {
                self.bug("LEAK-CHECK-ERROR", format!("WaitIdle {other:?}"));
                return;
            }
        }
        let mut live = 0usize;
        for level in 0..7 {
            match self.call_raw(Request::Property(format!(
                "leveldb.num-files-at-level{level}"
            ))) {
                Some(Ok(Response::Property(Some(v)))) => {
                    live += v.trim().parse::<usize>().unwrap_or(0)
                }
                Some(Ok(Response::Property(None))) => break,
                other => {
                    self.bug("LEAK-CHECK-ERROR", format!("Property {other:?}"));
                    return;
                }
            }
        }
        let (mut tables, mut logs, mut descs, mut temps) = (0, 0, 0, 0);
        for f in self.fs.files.values() {
            match f.id {
                FileId::Table(_) => tables += 1,
                FileId::Log(_) => logs += 1,
                FileId::Descriptor(_) => descs += 1,
                FileId::Temp(_) => temps += 1,
                _ => {}
            }
        }
        if tables != live || logs != 1 || descs != 1 || temps != 0 {
            let names: Vec<_> = self.fs.files.keys().cloned().collect();
            let sst = match self.call_raw(Request::Property("leveldb.sstables".into())) {
                Some(Ok(Response::Property(Some(v)))) => v,
                _ => String::new(),
            };
            self.bug(
                "FILE-LEAK-AT-IDLE",
                format!("table files {tables} vs {live} live, logs {logs}, manifests {descs}, temps {temps}: {names:?}; sstables: {}", sst.replace('\n', " | ")),
            );
        }
    }

    fn submit_close(&mut self, flush: bool) {
        self.close_sub = true;
        self.close_flush = flush;
        self.submit(Kind::Close, Request::Close { flush }, "close");
    }

    fn close_and_wait(&mut self, flush: bool) {
        self.submit_close(flush);
        for _ in 0..self.rng.range(0, 80) {
            if self.viol.is_some() || self.closed_seen {
                break;
            }
            if !self.step_once(true) {
                break;
            }
        }
        self.run_until("close", |s| s.closed_seen, false);
        if self.viol.is_none() {
            for _ in 0..2 {
                self.next_expect_err = true;
                self.submit(
                    Kind::Extra,
                    Request::Get {
                        key: b"x".to_vec(),
                        snapshot: None,
                        options: ReadOptions::default(),
                    },
                    "extra",
                );
            }
            if let Some(e) = self.engine.as_ref() {
                if e.needs_close() {
                    self.bug("NEEDS-CLOSE-AFTER-CLOSE", String::new());
                }
            }
        }
    }

    fn make_carry(&mut self, power: bool, closed_ok_flush: bool, label: String) -> Carry {
        let base = self.states[0].clone();
        let seq: Vec<usize> = (0..self.writes.len())
            .filter(|&i| {
                !matches!(
                    self.writes[i].status,
                    WS::Failed(ErrorKind::Busy) | WS::Failed(ErrorKind::Closed)
                )
            })
            .collect();
        let mut states = vec![base.clone()];
        let mut lo = 0;
        for (pos, &i) in seq.iter().enumerate() {
            let w = &self.writes[i];
            let next = apply_ops(states.last().unwrap(), &w.ops);
            let acked = matches!(w.status, WS::Acked);
            let must = acked
                && (!power
                    || closed_ok_flush
                    || (w.sync && self.durability == Durability::Full)
                    || i < self.flush_must);
            if must {
                lo = pos + 1;
            }
            states.push(Rc::new(next));
        }
        Carry { states, lo, label }
    }

    fn check_recovered(&mut self, carry: &Carry, got: &St) {
        if (carry.lo..carry.states.len()).any(|p| *carry.states[p] == *got) {
            return;
        }
        let exact = (0..carry.states.len()).find(|&p| *carry.states[p] == *got);
        let diff = |a: &St, b: &St| -> String {
            let mut out = Vec::new();
            for (k, v) in a {
                if b.get(k) != Some(v) {
                    out.push(format!(
                        "{}: recovered={}B vs expected={:?}",
                        esc(k),
                        v.len(),
                        b.get(k).map(|v| v.len())
                    ));
                }
            }
            for k in b.keys() {
                if !a.contains_key(k) {
                    out.push(format!("{}: recovered=absent vs expected present", esc(k)));
                }
            }
            out.truncate(6);
            out.join("; ")
        };
        let hi = carry.states.len() - 1;
        let m = match exact {
            Some(p) => format!(
                "[{}] recovered state equals prefix {p} of {hi} writes, but at least {} had to survive",
                carry.label, carry.lo
            ),
            None => format!(
                "[{}] recovered state is no prefix of the {hi} writes (required >= {}). vs prefix {}: {}; vs prefix {hi}: {}",
                carry.label,
                carry.lo,
                carry.lo,
                diff(got, &carry.states[carry.lo]),
                diff(got, &carry.states[hi])
            ),
        };
        let code = if exact.is_some() {
            "RECOVERY-LOST-ACKED-WRITE"
        } else {
            "RECOVERY-NOT-PREFIX"
        };
        self.bug(code, m);
    }
}

struct Outcome {
    seed: u64,
    viol: Option<(String, String)>,
    stats: BTreeMap<String, u64>,
    actions: u64,
    trace: Vec<String>,
    max_width: usize,
    max_readers: usize,
    epochs: usize,
}

fn run_inner(seed: u64, cfg: Cfg, out: &mut Outcome) {
    let mut sim = Sim::new(seed, cfg.clone());
    let epochs = sim.rng.range(1, cfg.max_epochs.max(1));
    let mut carry = Carry {
        states: vec![Rc::new(St::new())],
        lo: 0,
        label: "initial".into(),
    };
    let result = (|| {
        for e in 0..=epochs {
            out.epochs = e + 1;
            let last = e == epochs;
            sim.begin_epoch(e, carry.states[0].clone());
            let early = e > 0 && !last && cfg.early_close && sim.rng.chance(40);
            if early {
                let flush = sim.rng.chance(500);
                sim.submit_close(flush);
                sim.run_until("early close", |s| s.closed_seen, false);
                if sim.viol.is_some() {
                    return;
                }
                sim.fs.crash(false, false, &mut sim.rng);
                continue;
            }
            if e > 0 && !last && cfg.crashes && sim.rng.chance(120) {
                let n = sim.rng.range(1, 400);
                for _ in 0..n {
                    if sim.ready.is_some() || sim.viol.is_some() || !sim.step_once(false) {
                        break;
                    }
                }
                if sim.viol.is_some() {
                    return;
                }
                sim.stat("crash.during-open");
                let power = sim.durability == Durability::Full && sim.rng.chance(700);
                sim.engine = None;
                sim.fs.crash(power, !sim.opts_paranoid, &mut sim.rng);
                continue;
            }
            if e == 0 {
                for _ in 0..sim.rng.range(0, 40) {
                    if sim.ready.is_some() || sim.viol.is_some() {
                        break;
                    }
                    if !sim.step_once(true) {
                        break;
                    }
                }
            }
            sim.wait_ready();
            if sim.viol.is_some() {
                return;
            }
            let ready_err = match sim.ready.as_ref() {
                Some(Err(err)) => Some(err.clone()),
                _ => None,
            };
            if let Some(err) = ready_err {
                let fault_ok = sim.faults_injected > 0 && err.kind() == ErrorKind::Io;
                let lock_ok = sim.foreign_lock && err.kind() == ErrorKind::Locked;
                if !fault_ok && !lock_ok {
                    sim.bug(
                        "REOPEN-FAIL",
                        format!(
                            "epoch {e}: {err} ({:?}) after [{}]",
                            err.kind(),
                            carry.label
                        ),
                    );
                    return;
                }
                if lock_ok && !fault_ok {
                    if let Some(at) = sim.foreign_release {
                        if at < Duration::from_millis(60) + sim.vt.saturating_sub(sim.vt) && false {
                            sim.bug("LOCK-RETRY-GAVE-UP", String::new());
                        }
                    }
                }
                sim.stat("open.failed");
                sim.quiesce();
                if sim.viol.is_some() {
                    return;
                }
                if !sim.fs.handles.is_empty() && !sim.fs.unlock_failed {
                    let h: Vec<_> = sim.fs.handles.keys().cloned().collect();
                    sim.bug("OPEN-FAIL-LEAKS-HANDLES", format!("{h:?}"));
                }
                if sim.fs.locked
                    && !sim.fs.unlock_failed
                    && sim.foreign_release.is_none()
                    && !sim.foreign_lock
                {
                    sim.bug("OPEN-FAIL-LEAKS-LOCK", String::new());
                }
                sim.fs.crash(false, false, &mut sim.rng);
                continue;
            }
            if sim.foreign_lock && sim.foreign_release.is_some() {
                sim.fs.locked = false;
            }
            sim.stat("open.ok");
            sim.fault_rate = 0;
            let got = sim.recovered_state();
            if sim.viol.is_some() {
                return;
            }
            let Some(got) = got else {
                sim.bug("VERIFY-ERROR", "no state".into());
                return;
            };
            sim.check_recovered(&carry, &got);
            if sim.viol.is_some() {
                return;
            }
            sim.states[0] = Rc::new(got);
            sim.fault_rate = sim.fault_rate_cfg;
            if last {
                let flush = sim.rng.chance(500);
                sim.close_and_wait(flush);
                return;
            }
            let steps = ((sim.rng.range(150, 1200) as f64) * cfg.scale).max(1.0) as usize;
            for _ in 0..steps {
                if sim.viol.is_some() {
                    return;
                }
                if sim.write_io_failures > 8 {
                    sim.stat("latched.early-end");
                    break;
                }
                if !sim.step_once(true) {
                    break;
                }
            }
            if sim.viol.is_some() {
                return;
            }
            let mut end = if cfg.crashes {
                match sim.rng.below(100) {
                    0..=14 => End::CloseFlush,
                    15..=24 => End::CloseNoFlush,
                    25..=36 => End::CrashProcess,
                    37..=61 => End::CrashPower,
                    62..=69 => End::CloseFlushThenPower,
                    70..=77 => End::CloseNoFlushThenPower,
                    78..=89 => End::QuiesceThenCrashPower,
                    _ => End::QuiesceThenCrashProcess,
                }
            } else if sim.rng.chance(500) {
                End::CloseFlush
            } else {
                End::CloseNoFlush
            };
            let none = sim.durability == Durability::None;
            if none {
                end = match end {
                    End::CrashPower => End::CrashProcess,
                    End::CloseFlushThenPower => End::CloseFlush,
                    End::CloseNoFlushThenPower => End::CloseNoFlush,
                    End::QuiesceThenCrashPower => End::QuiesceThenCrashProcess,
                    other => other,
                };
            }
            sim.stat(&format!("end.{end:?}"));
            let power = matches!(
                end,
                End::CrashPower
                    | End::CloseFlushThenPower
                    | End::CloseNoFlushThenPower
                    | End::QuiesceThenCrashPower
            );
            let mut closed_flush = false;
            match end {
                End::CloseFlush | End::CloseFlushThenPower => {
                    sim.close_and_wait(true);
                    closed_flush = sim.close_ok;
                }
                End::CloseNoFlush | End::CloseNoFlushThenPower => sim.close_and_wait(false),
                End::QuiesceThenCrashPower | End::QuiesceThenCrashProcess => {
                    sim.quiesce();
                    if sim.viol.is_none() && sim.faults_injected == 0 && sim.write_io_failures == 0
                    {
                        sim.fault_rate = 0;
                        sim.leak_check();
                    }
                }
                End::CrashProcess | End::CrashPower => {}
            }
            if sim.viol.is_some() {
                return;
            }
            let label = format!(
                "epoch {e} end {end:?}, {} writes, durability {:?}",
                sim.writes.len(),
                sim.durability
            );
            carry = sim.make_carry(power, closed_flush && power, label);
            sim.engine = None;
            if sim.rng.chance(500) {
                let d = sim.durability;
                let m = sim.max_open_files;
                sim.opts = gen_opts(&mut sim.rng, d, m);
                sim.opts_paranoid = format!("{:?}", sim.opts).contains("paranoid_checks: true");
            }
            sim.fs.crash(power, !sim.opts_paranoid, &mut sim.rng);
        }
    })();
    let _ = result;
    out.viol = sim.viol.take();
    out.stats = std::mem::take(&mut sim.stats);
    out.actions = sim.actions;
    out.max_width = sim.max_width;
    out.max_readers = sim.max_readers;
    if out.viol.is_none() {
        for (c, m) in sim.fs.notes.drain(..) {
            out.viol = Some((c, m));
            break;
        }
    }
}

fn run_seed(seed: u64, cfg: &Cfg) -> Outcome {
    TRACE.with(|t| t.borrow_mut().clear());
    PANIC.with(|p| p.borrow_mut().clear());
    let mut out = Outcome {
        seed,
        viol: None,
        stats: BTreeMap::new(),
        actions: 0,
        trace: Vec::new(),
        max_width: 0,
        max_readers: 0,
        epochs: 0,
    };
    let c = cfg.clone();
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_inner(seed, c, &mut out)
    }));
    if r.is_err() {
        let msg = PANIC.with(|p| p.borrow().clone());
        out.viol = Some(("PANIC".into(), msg));
    }
    if cfg.trace {
        out.trace = TRACE.with(|t| t.borrow().iter().cloned().collect());
    }
    out
}

fn install_hook() {
    std::panic::set_hook(Box::new(|info| {
        let bt = if std::env::var("SIM2_BT").is_ok() {
            format!(
                "
{}",
                std::backtrace::Backtrace::force_capture()
            )
        } else {
            String::new()
        };
        PANIC.with(|p| *p.borrow_mut() = format!("{info}{bt}"));
    }));
}

fn shrink(seed: u64, cfg: &Cfg, code: &str) -> Cfg {
    let mut best = cfg.clone();
    let same =
        |c: &Cfg| -> bool { matches!(run_seed(seed, c).viol, Some((ref k, _)) if k == code) };
    for scale in [0.5, 0.3, 0.2, 0.1, 0.05, 0.03, 0.02, 0.01] {
        let mut c = best.clone();
        c.scale = cfg.scale * scale;
        if same(&c) {
            best = c;
        } else {
            break;
        }
    }
    for epochs in [1usize, 2, 3] {
        if epochs >= best.max_epochs {
            break;
        }
        let mut c = best.clone();
        c.max_epochs = epochs;
        if same(&c) {
            best = c;
            break;
        }
    }
    macro_rules! off {
        ($f:ident) => {{
            if best.$f {
                let mut c = best.clone();
                c.$f = false;
                if same(&c) {
                    best = c;
                }
            }
        }};
    }
    off!(faults);
    off!(step_jobs);
    off!(cancel);
    off!(iters);
    off!(snaps);
    off!(foreign_lock);
    off!(early_close);
    off!(wait_reads);
    off!(allow_none_durability);
    best
}

#[test]
fn sim() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    install_hook();
    let cfg = Cfg::from_env();
    if let Ok(s) = std::env::var("SIM_SEED") {
        let seed: u64 = s.parse().unwrap();
        let mut cfg = cfg.clone();
        cfg.trace = true;
        let out = run_seed(seed, &cfg);
        let tail: usize = std::env::var("SIM_TAIL")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(120);
        let n = out.trace.len();
        for l in &out.trace[n.saturating_sub(tail)..] {
            eprintln!("{l}");
        }
        eprintln!(
            "seed {seed}: actions={} epochs={} stats={:?}",
            out.actions, out.epochs, out.stats
        );
        match &out.viol {
            Some((c, m)) => {
                eprintln!("VIOLATION seed {seed}: {c}: {m}");
                panic!("violation");
            }
            None => return,
        }
    }
    let range = std::env::var("SIM_SEEDS").unwrap_or_else(|_| "0..200".into());
    let (a, b) = range.split_once("..").unwrap();
    let (a, b): (u64, u64) = (a.parse().unwrap(), b.parse().unwrap());
    let limit: u64 = std::env::var("SIM_TIME_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600);
    let threads: usize = std::env::var("SIM_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let next = Arc::new(AtomicU64::new(a));
    let started = Instant::now();
    let agg: Arc<
        Mutex<(
            BTreeMap<String, u64>,
            Vec<(u64, String, String)>,
            u64,
            u64,
            usize,
            usize,
            u64,
        )>,
    > = Arc::new(Mutex::new((BTreeMap::new(), Vec::new(), 0, 0, 0, 0, 0)));
    let mut hs = Vec::new();
    for _ in 0..threads {
        let next = next.clone();
        let agg = agg.clone();
        let cfg = cfg.clone();
        hs.push(std::thread::spawn(move || {
            install_hook();
            loop {
                if started.elapsed().as_secs() >= limit {
                    break;
                }
                let seed = next.fetch_add(1, Ordering::SeqCst);
                if seed >= b {
                    break;
                }
                let out = run_seed(seed, &cfg);
                let mut g = agg.lock().unwrap();
                for (k, v) in &out.stats {
                    *g.0.entry(k.clone()).or_insert(0) += v;
                }
                g.2 += 1;
                g.3 += out.actions;
                g.4 = g.4.max(out.max_width);
                g.5 = g.5.max(out.max_readers);
                g.6 += out.epochs as u64;
                if let Some((c, m)) = out.viol {
                    g.1.push((out.seed, c, m));
                }
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    let g = agg.lock().unwrap();
    eprintln!(
        "SIM SUMMARY: runs={} epochs={} actions={} failures={} max_io_width={} max_reader_handles={} elapsed={:?}",
        g.2,
        g.6,
        g.3,
        g.1.len(),
        g.4,
        g.5,
        started.elapsed()
    );
    eprintln!("SIM STATS: {:?}", g.0);
    let mut by_code: BTreeMap<String, Vec<(u64, String)>> = BTreeMap::new();
    for (s, c, m) in &g.1 {
        by_code.entry(c.clone()).or_default().push((*s, m.clone()));
    }
    for (c, v) in &by_code {
        let mut seeds: Vec<u64> = v.iter().map(|x| x.0).collect();
        seeds.sort();
        eprintln!(
            "FAIL {c}: {} seeds, first {:?}",
            v.len(),
            &seeds[..seeds.len().min(8)]
        );
        let first = v.iter().min_by_key(|x| x.0).unwrap();
        eprintln!(
            "  seed {} msg: {}",
            first.0,
            first.1.chars().take(700).collect::<String>()
        );
        if std::env::var("SIM_LIST_ALL").is_ok() {
            for (s, m) in v {
                eprintln!(
                    "  ALL {c} {s} {}",
                    m.chars()
                        .take(500)
                        .collect::<String>()
                        .replace(char::from(10), " ")
                );
            }
        }
        if std::env::var("SIM_SHRINK")
            .map(|v| v != "0")
            .unwrap_or(true)
        {
            let small = shrink(first.0, &cfg, c);
            eprintln!(
                "  shrunk: scale={} epochs={} faults={} step_jobs={} cancel={} iters={} snaps={} foreign_lock={} early_close={} wait_reads={} none_dur={}",
                small.scale,
                small.max_epochs,
                small.faults,
                small.step_jobs,
                small.cancel,
                small.iters,
                small.snaps,
                small.foreign_lock,
                small.early_close,
                small.wait_reads,
                small.allow_none_durability
            );
        }
    }
    assert!(g.1.is_empty(), "{} failing seeds", g.1.len());
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JobPolicy {
    Run,
    Step,
    RunFor(usize),
}

struct Direct {
    fs: Fs,
    rng: Rng,
    engine: Engine,
    answers: HashMap<u64, Result<Response, Error>>,
    fail_reads: usize,
    next: u64,
    vt: Duration,
    base: Time,
    policy: JobPolicy,
    handouts: HashMap<u64, usize>,
    hold_compaction: bool,
    held: Vec<(WorkId, Job)>,
    ticks: bool,
    log: Vec<String>,
}

impl Direct {
    fn new(opts: Options, policy: JobPolicy) -> Direct {
        let base = Time::ZERO;
        let mut d = Direct {
            fs: Fs::new(),
            rng: Rng::new(7),
            engine: Engine::open(opts, base).unwrap(),
            answers: HashMap::new(),
            fail_reads: 0,
            next: 1,
            vt: Duration::ZERO,
            base,
            policy,
            handouts: HashMap::new(),
            hold_compaction: false,
            held: Vec::new(),
            ticks: true,
            log: Vec::new(),
        };
        d.pump();
        d
    }

    fn feed(&mut self, input: Input) {
        let now = self.base.saturating_add(self.vt);
        self.engine.handle(now, input);
    }

    fn pump(&mut self) {
        loop {
            let mut batch = Vec::new();
            let mut cont = false;
            loop {
                match self.engine.poll() {
                    Some(Output::Io(id, req, _)) => batch.push((id, req)),
                    Some(Output::Continue) => cont = true,
                    Some(Output::Done(op, res)) => {
                        self.answers.insert(op.0, res);
                    }
                    Some(Output::Work(id, job))
                        if self.hold_compaction && job.kind() == JobKind::Compaction =>
                    {
                        self.held.push((id, job));
                    }
                    Some(Output::Work(id, job)) => {
                        let n = self.handouts.entry(id.0).or_insert(0);
                        *n += 1;
                        let n = *n;
                        let step = match self.policy {
                            JobPolicy::RunFor(k) => n > k,
                            JobPolicy::Run => false,
                            JobPolicy::Step => true,
                        };
                        if !step {
                            let report = job.run();
                            if let JobReport::Wait(j) = &report {
                                if !format!("{j:?}").contains("held: 0") {
                                    self.log.push("held-wait".into());
                                }
                            }
                            self.feed(Input::Work(id, report));
                        } else {
                            let mut job = job;
                            loop {
                                match job.step() {
                                    JobStep::More => {}
                                    JobStep::Wait => {
                                        self.feed(Input::Work(id, JobReport::Wait(job)));
                                        break;
                                    }
                                    other => {
                                        let report = other.into_report().unwrap();
                                        let done = matches!(report, JobReport::Done(_));
                                        self.feed(Input::Work(id, report));
                                        if done {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Some(Output::Ready(_)) | Some(Output::Abandon(_)) => {}
                    None => match self.engine.deadline().filter(|_| self.ticks) {
                        Some(at) => {
                            self.vt = self.vt.max(at.saturating_since(self.base));
                            self.feed(Input::Tick);
                        }
                        None => break,
                    },
                }
            }
            if batch.is_empty() && !cont {
                return;
            }
            if cont {
                self.feed(Input::Continue);
            }
            for (id, req) in batch {
                let fail = matches!(req, IoRequest::Read { .. }) && self.fail_reads > 0;
                if fail {
                    self.fail_reads -= 1;
                }
                self.log
                    .push(format!("{req:?}").chars().take(100).collect());
                let r = self.fs.execute(req, fail, &mut self.rng);
                self.feed(Input::Completed(id, r));
            }
        }
    }

    fn call(&mut self, req: Request) -> Result<Response, Error> {
        let id = self.next;
        self.next += 1;
        self.feed(Input::Request(OpId(id), req));
        self.pump();
        self.answers.remove(&id).expect("answered")
    }

    fn put(&mut self, k: &[u8], v: &[u8]) {
        let mut b = WriteBatch::new();
        b.put(k, v);
        self.call(Request::Write {
            batch: b,
            sync: false,
        })
        .unwrap();
    }

    fn iter(&mut self, id: IterId, step: IterStep) -> Result<Response, Error> {
        self.call(Request::Iter { id, step })
    }
}

fn small_opts() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(512)
        .block_size(64)
        .max_file_size(512)
        .no_compression()
        .no_filter()
        .block_cache_capacity(0)
}

fn populated(policy: JobPolicy) -> Direct {
    let mut d = Direct::new(small_opts(), policy);
    for i in 0..300 {
        d.put(
            format!("k{i:04}").as_bytes(),
            format!("value-{i}-padpadpadpad").as_bytes(),
        );
    }
    d.call(Request::Flush).unwrap();
    d.call(Request::WaitIdle).unwrap();
    d
}

fn open_iter(d: &mut Direct) -> IterId {
    match d.call(Request::NewIterator {
        snapshot: None,
        bounds: Bounds::all(),
        options: ReadOptions::default(),
    }) {
        Ok(Response::Iterator(id)) => id,
        other => panic!("{other:?}"),
    }
}

#[test]
fn regression_sim1_failed_seek_then_next_panics() {
    install_hook();
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut d = populated(JobPolicy::Run);
        let it = open_iter(&mut d);
        assert!(matches!(
            d.iter(it, IterStep::SeekFirst),
            Ok(Response::Entry(Some(_)))
        ));
        assert!(matches!(
            d.iter(
                it,
                IterStep::Next {
                    max_entries: 3,
                    max_bytes: usize::MAX
                }
            ),
            Ok(Response::Entries(_))
        ));
        d.fail_reads = 1;
        let r = d.iter(it, IterStep::Seek(b"k0250".to_vec()));
        eprintln!("seek with a failing read: {r:?}");
        assert!(
            r.is_err(),
            "the seek did not need a read; the repro is void"
        );
        d.fail_reads = 0;
        let r = d.iter(
            it,
            IterStep::Next {
                max_entries: 3,
                max_bytes: usize::MAX,
            },
        );
        eprintln!("next after the failed seek: {r:?}");
    }));
    let msg = PANIC.with(|p| p.borrow().clone());
    if r.is_err() {
        eprintln!("engine panicked: {msg}");
    }
    assert!(r.is_ok(), "engine panicked: {msg}");
}

#[test]
fn regression_sim3_failed_next_then_next_reports_exhausted() {
    let mut d = populated(JobPolicy::Run);
    let it = open_iter(&mut d);
    assert!(matches!(
        d.iter(it, IterStep::SeekFirst),
        Ok(Response::Entry(Some(_)))
    ));
    d.fail_reads = 1;
    let r = d.iter(
        it,
        IterStep::Next {
            max_entries: 200,
            max_bytes: usize::MAX,
        },
    );
    eprintln!(
        "next with a failing read: {:?}",
        r.as_ref().map(|_| ()).map_err(|e| e.to_string())
    );
    assert!(
        r.is_err(),
        "the step did not need a read; the repro is void"
    );
    d.fail_reads = 0;
    let r = d.iter(
        it,
        IterStep::Next {
            max_entries: 200,
            max_bytes: usize::MAX,
        },
    );
    match r {
        Ok(Response::Entries(p)) => {
            eprintln!(
                "next after the failed next: {} entries, exhausted={}",
                p.len(),
                p.exhausted
            );
            assert!(
                !(p.is_empty() && p.exhausted),
                "the iterator silently reports the end after a read error"
            );
        }
        other => eprintln!("next after the failed next: {other:?}"),
    }
}

fn churn(d: &mut Direct, rounds: usize) -> Option<Error> {
    for r in 0..rounds {
        for i in 0..60 {
            let mut b = WriteBatch::new();
            b.put(
                format!("k{:04}", (i * 7 + r) % 120).as_bytes(),
                format!("round-{r}-{i}-padpadpad").as_bytes(),
            );
            if let Err(e) = d.call(Request::Write {
                batch: b,
                sync: false,
            }) {
                return Some(e);
            }
        }
        if let Err(e) = d.call(Request::WaitIdle) {
            return Some(e);
        }
    }
    None
}

#[test]
fn regression_sim4_run_then_step_on_one_job_latches_corruption() {
    let mut e = None;
    let mut d = Direct::new(small_opts().max_file_size(300), JobPolicy::Run);
    for k in 1..=6 {
        d = Direct::new(small_opts().max_file_size(300), JobPolicy::RunFor(k));
        e = churn(&mut d, 40);
        eprintln!(
            "run first {k} hand-outs of each job, then step: {:?}",
            e.as_ref().map(|e| e.to_string())
        );
        if e.is_some() {
            break;
        }
    }
    eprintln!(
        "run-then-step: {:?}; held waits {}",
        e.as_ref().map(|e| e.to_string()),
        d.log.iter().filter(|l| *l == "held-wait").count()
    );
    assert!(e.is_none(), "{e:?}");
}

#[test]
fn test_run_and_step_job_policies_both_complete_cleanly() {
    for policy in [JobPolicy::Run, JobPolicy::Step] {
        let mut d = Direct::new(small_opts().max_file_size(300), policy);
        let e = churn(&mut d, 40);
        assert!(e.is_none(), "{e:?}");
    }
}

impl Direct {
    fn submit_async(&mut self, req: Request) -> u64 {
        let id = self.next;
        self.next += 1;
        self.feed(Input::Request(OpId(id), req));
        id
    }
}

#[test]
fn regression_sim2_wait_idle_hangs_when_the_write_slowdown_delay_is_the_last_blocker() {
    let opts = Options::default()
        .create_if_missing(true)
        .write_buffer_size(1 << 20)
        .no_compression()
        .no_filter()
        .l0_compaction_trigger(1)
        .l0_slowdown_writes_trigger(1)
        .l0_stop_writes_trigger(8);
    let mut d = Direct::new(opts, JobPolicy::Run);
    for v in [b"1", b"2"] {
        d.put(b"a", v);
        d.call(Request::Flush).unwrap();
    }
    d.hold_compaction = true;
    d.ticks = false;
    d.put(b"a", b"3");
    let flush = d.submit_async(Request::Flush);
    d.pump();
    assert!(d.answers.contains_key(&flush));
    eprintln!("compaction jobs held back: {}", d.held.len());
    assert_eq!(
        d.held.len(),
        1,
        "no compaction was started, the repro is void"
    );
    let idle = d.submit_async(Request::WaitIdle);
    let write = d.submit_async({
        let mut b = WriteBatch::new();
        b.put(b"b", b"3");
        Request::Write {
            batch: b,
            sync: false,
        }
    });
    d.pump();
    eprintln!(
        "write slowdown deadline pending: {}",
        d.engine.deadline().is_some()
    );
    d.hold_compaction = false;
    let (id, job) = d.held.pop().unwrap();
    let report = job.run();
    d.feed(Input::Work(id, report));
    d.pump();
    d.ticks = true;
    d.pump();
    eprintln!(
        "write answered={} wait_idle answered={} deadline={:?}",
        d.answers.contains_key(&write),
        d.answers.contains_key(&idle),
        d.engine.deadline()
    );
    assert!(d.answers.contains_key(&write));
    assert!(
        d.answers.contains_key(&idle),
        "the engine is idle (write applied, compaction done) but WaitIdle was never answered"
    );
}

mod r2 {
    use super::*;
    use leveldb::{Cmp, Maintenance, MaintenanceInput, MaintenanceOutput, Repair};
    use std::cmp::Ordering;
    use std::collections::BTreeSet;
    use std::ops::Bound;

    pub type Res = Result<(), (String, String)>;
    pub static FAULT_ERRS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub static FAULT_INJECTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    pub fn tr(m: String) {
        TRACE.with(|t| {
            let mut t = t.borrow_mut();
            if t.len() > 3000 {
                t.pop_front();
            }
            t.push_back(m);
        });
    }

    macro_rules! bad {
        ($c:expr, $($a:tt)*) => { return Err(($c.to_string(), format!($($a)*))) };
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub enum CK {
        Bytewise,
        Reverse,
        Shortlex,
        Fold,
    }

    pub fn ck_cmp(ck: CK, a: &[u8], b: &[u8]) -> Ordering {
        match ck {
            CK::Bytewise => a.cmp(b),
            CK::Reverse => b.cmp(a),
            CK::Shortlex => a.len().cmp(&b.len()).then_with(|| a.cmp(b)),
            CK::Fold => a.to_ascii_lowercase().cmp(&b.to_ascii_lowercase()),
        }
    }

    pub struct R2Cmp(pub CK);

    impl Cmp for R2Cmp {
        fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
            ck_cmp(self.0, a, b)
        }
        fn find_shortest_sep(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
            if self.0 == CK::Shortlex && from.len() + 1 < to.len() {
                let mut v = from.to_vec();
                v.push(0);
                return v;
            }
            from.to_vec()
        }
        fn find_short_succ(&self, key: &[u8]) -> Vec<u8> {
            if self.0 == CK::Shortlex {
                let mut v = key.to_vec();
                v.push(0xff);
                return v;
            }
            key.to_vec()
        }
        fn id(&self) -> &'static str {
            match self.0 {
                CK::Bytewise => "leveldb.BytewiseComparator",
                CK::Reverse => "sim2.reverse-bytewise",
                CK::Shortlex => "sim2.shortlex",
                CK::Fold => "sim2.ascii-fold",
            }
        }
    }

    pub fn with_cmp(o: Options, ck: CK) -> Options {
        if ck == CK::Bytewise {
            o
        } else {
            o.comparator(R2Cmp(ck))
        }
    }

    #[derive(Clone, Debug)]
    pub struct M {
        pub ck: CK,
        pub v: Vec<Kv>,
    }

    pub type Ops = Vec<(Vec<u8>, Option<Vec<u8>>)>;

    impl M {
        pub fn new(ck: CK) -> M {
            M { ck, v: Vec::new() }
        }
        fn find(&self, k: &[u8]) -> Result<usize, usize> {
            self.v.binary_search_by(|e| ck_cmp(self.ck, &e.0, k))
        }
        pub fn get(&self, k: &[u8]) -> Option<&Vec<u8>> {
            self.find(k).ok().map(|i| &self.v[i].1)
        }
        pub fn apply(&mut self, ops: &Ops) {
            for (k, v) in ops {
                match (v, self.find(k)) {
                    (Some(v), Ok(i)) => self.v[i] = (k.clone(), v.clone()),
                    (Some(v), Err(i)) => self.v.insert(i, (k.clone(), v.clone())),
                    (None, Ok(i)) => {
                        self.v.remove(i);
                    }
                    (None, Err(_)) => {}
                }
            }
        }
        pub fn view(&self, lo: &Bound<Vec<u8>>, up: &Bound<Vec<u8>>) -> Vec<Kv> {
            self.v
                .iter()
                .filter(|e| {
                    let above = match lo {
                        Bound::Included(l) => ck_cmp(self.ck, &e.0, l) != Ordering::Less,
                        Bound::Excluded(l) => ck_cmp(self.ck, &e.0, l) == Ordering::Greater,
                        Bound::Unbounded => true,
                    };
                    let below = match up {
                        Bound::Included(u) => ck_cmp(self.ck, &e.0, u) != Ordering::Greater,
                        Bound::Excluded(u) => ck_cmp(self.ck, &e.0, u) == Ordering::Less,
                        Bound::Unbounded => true,
                    };
                    above && below
                })
                .cloned()
                .collect()
        }
    }

    #[derive(Clone, Debug, PartialEq)]
    pub enum IP {
        Before,
        At(usize),
        Ex,
    }

    pub type StepOut = (Option<Kv>, Vec<Kv>, bool, IP);

    pub fn istep(ck: CK, view: &[Kv], pos: &IP, step: &StepDesc) -> StepOut {
        let at = |i: usize| -> (Option<Kv>, IP) {
            match view.get(i) {
                Some(e) => (Some(e.clone()), IP::At(i)),
                None => (None, IP::Ex),
            }
        };
        match step {
            StepDesc::First => {
                let (e, p) = at(0);
                (e, vec![], false, p)
            }
            StepDesc::Last => {
                let (e, p) = if view.is_empty() {
                    (None, IP::Ex)
                } else {
                    at(view.len() - 1)
                };
                (e, vec![], false, p)
            }
            StepDesc::Seek(t) => {
                let i = view.partition_point(|e| ck_cmp(ck, &e.0, t) == Ordering::Less);
                let (e, p) = at(i);
                (e, vec![], false, p)
            }
            StepDesc::Next(me, mb) => {
                let me = (*me).clamp(1, 4096);
                let mut idx = match pos {
                    IP::Ex => return (None, vec![], true, IP::Ex),
                    IP::Before => 0,
                    IP::At(i) => i + 1,
                };
                let mut out = Vec::new();
                let mut bytes = 0usize;
                loop {
                    if idx >= view.len() {
                        return (None, out, true, IP::Ex);
                    }
                    let e = &view[idx];
                    out.push(e.clone());
                    bytes += e.0.len() + e.1.len();
                    if out.len() >= me || bytes >= *mb {
                        return (None, out, false, IP::At(idx));
                    }
                    idx += 1;
                }
            }
            StepDesc::Prev(me, mb) => {
                let me = (*me).clamp(1, 4096);
                let start = match pos {
                    IP::Ex => return (None, vec![], true, IP::Ex),
                    IP::Before => return (None, vec![], true, IP::Before),
                    IP::At(i) => *i as isize,
                };
                let mut cur = start - 1;
                let mut out = Vec::new();
                let mut bytes = 0usize;
                loop {
                    if cur < 0 {
                        return (None, out, true, IP::Ex);
                    }
                    let e = &view[cur as usize];
                    out.push(e.clone());
                    bytes += e.0.len() + e.1.len();
                    if out.len() >= me || bytes >= *mb {
                        return (None, out, false, IP::At(cur as usize));
                    }
                    cur -= 1;
                }
            }
        }
    }

    #[derive(Clone, Default)]
    pub struct Faults {
        pub short: u32,
        pub long: u32,
        pub readall_short: u32,
        pub readall_long: u32,
        pub read_fail: u32,
        pub open_fail: usize,
        pub open_fail_append: bool,
        pub list_extra: Vec<FileId>,
    }

    pub struct H {
        pub fs: Fs,
        pub rng: Rng,
        pub engine: Engine,
        pub answers: HashMap<u64, Result<Response, Error>>,
        pub next: u64,
        pub vt: Duration,
        pub base: Time,
        pub ready: Option<Result<(), Error>>,
        pub budget: Option<u64>,
        pub crashed: bool,
        pub ios: u64,
        pub flt: Faults,
        pub strict_dir: bool,
        pub born: BTreeSet<String>,
        pub grave: BTreeMap<String, FileData>,
        pub renamed: Vec<(FileId, String, Option<FileData>)>,
        pub closed_seen: bool,
        pub close_ops: Vec<u64>,
        pub notes: Vec<(String, String)>,
        pub tick_cap: usize,
        pub log: Vec<String>,
        pub tracing: bool,
        pub pending_io: Vec<(IoId, IoRequest)>,
        pub cont_pending: bool,
    }

    thread_local! {
        static KNOBS: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
    }

    pub fn with_knobs<T>(knobs: &[&'static str], f: impl FnOnce() -> T) -> T {
        KNOBS.with(|k| *k.borrow_mut() = knobs.to_vec());
        let out = f();
        KNOBS.with(|k| k.borrow_mut().clear());
        out
    }

    pub fn env_flag(n: &str) -> bool {
        KNOBS.with(|k| k.borrow().contains(&n))
            || std::env::var(n).map(|v| v == "1").unwrap_or(false)
    }

    impl H {
        pub fn boot(fs: Fs, opts: Options, rng: Rng, budget: Option<u64>) -> Result<H, Error> {
            let mut h = H::boot_lazy(fs, opts, rng, Time::ZERO)?;
            h.budget = budget;
            h.pump();
            Ok(h)
        }

        pub fn boot_lazy(fs: Fs, opts: Options, rng: Rng, base: Time) -> Result<H, Error> {
            let h = H {
                fs,
                rng,
                engine: Engine::open(opts, base)?,
                answers: HashMap::new(),
                next: 1,
                vt: Duration::ZERO,
                base,
                ready: None,
                budget: None,
                crashed: false,
                ios: 0,
                flt: Faults::default(),
                strict_dir: !env_flag("SIM2_DIR_LENIENT") || env_flag("SIM2_DIR_EXT4"),
                born: BTreeSet::new(),
                grave: BTreeMap::new(),
                renamed: Vec::new(),
                closed_seen: false,
                close_ops: Vec::new(),
                notes: Vec::new(),
                tick_cap: 3000,
                log: Vec::new(),
                tracing: false,
                pending_io: Vec::new(),
                cont_pending: false,
            };
            Ok(h)
        }

        pub fn note(&mut self, c: &str, m: String) {
            self.notes.push((c.to_string(), m));
        }

        pub fn check(&mut self) -> Res {
            if let Some((c, m)) = self.fs.notes.first().cloned() {
                bad!(c, "{m}");
            }
            if let Some((c, m)) = self.notes.first().cloned() {
                bad!(c, "{m}");
            }
            Ok(())
        }

        pub fn feed(&mut self, input: Input) {
            let now = self.base.saturating_add(self.vt);
            self.engine.handle(now, input);
        }

        pub fn submit(&mut self, req: Request) -> u64 {
            let id = self.next;
            self.next += 1;
            if matches!(req, Request::Close { .. }) {
                self.close_ops.push(id);
            }
            self.feed(Input::Request(OpId(id), req));
            id
        }

        pub fn call(&mut self, req: Request) -> Option<Result<Response, Error>> {
            let id = self.submit(req);
            self.pump();
            self.take(id)
        }

        pub fn take(&mut self, id: u64) -> Option<Result<Response, Error>> {
            let r = self.answers.remove(&id);
            if r.is_none() && !self.crashed {
                self.note(
                    "UNANSWERED",
                    format!("op {id} not answered after the host ran out of work"),
                );
            }
            r
        }

        fn exec(&mut self, req: IoRequest) -> IoResult {
            self.ios += 1;
            if self.tracing {
                self.log.push(format!("{req:?}").chars().take(90).collect());
            }
            if self.closed_seen {
                let t: String = format!("{req:?}").chars().take(60).collect();
                let l = self.log.iter().rev().take(6).cloned().collect::<Vec<_>>();
                self.note("IO-AFTER-CLOSED", format!("{t} recent {l:?}"));
            }
            let mut fail = false;
            let mut read_info = None;
            match &req {
                IoRequest::Open(_) | IoRequest::OpenAppend(_) if self.flt.open_fail > 0 => {
                    let append = matches!(req, IoRequest::OpenAppend(_));
                    if !append || self.flt.open_fail_append {
                        self.flt.open_fail -= 1;
                        return Err(Error::new(ErrorKind::Io, "EMFILE: too many open files"));
                    }
                }
                IoRequest::Read { file, offset, len } => {
                    fail = self.rng.chance(self.flt.read_fail);
                    read_info = Some((*file, *offset, *len));
                }
                _ => {}
            }
            let was_read_all = matches!(req, IoRequest::ReadAll(_));
            let was_list = matches!(req, IoRequest::List);
            let ns_create = match &req {
                IoRequest::Create(f) => Some(fname(*f)),
                _ => None,
            };
            let ns_remove = match &req {
                IoRequest::Remove(f) | IoRequest::Archive(f) => {
                    let n = fname(*f);
                    self.fs.files.get(&n).map(|d| {
                        (
                            n,
                            FileData {
                                id: d.id,
                                data: d.data.clone(),
                                synced: d.synced,
                            },
                        )
                    })
                }
                _ => None,
            };
            let is_sync_dir = matches!(req, IoRequest::SyncDir);
            let rename = match &req {
                IoRequest::Rename { from, to } => {
                    let to = fname(*to);
                    let replaced = self.fs.files.get(&to).map(|d| FileData {
                        id: d.id,
                        data: d.data.clone(),
                        synced: d.synced,
                    });
                    Some((*from, to, replaced))
                }
                _ => None,
            };
            let ns_sync = match &req {
                IoRequest::Sync(f) if env_flag("SIM2_DIR_EXT4") => Some(fname(*f)),
                _ => None,
            };
            let mut r = self.fs.execute(req, fail, &mut self.rng);
            if r.is_ok() {
                if let Some(n) = ns_create {
                    self.born.insert(n);
                }
                if let Some(n) = ns_sync {
                    self.born.remove(&n);
                }
                if let Some((n, d)) = ns_remove {
                    self.born.remove(&n);
                    self.grave.insert(n, d);
                }
                if let Some(rename) = rename {
                    self.renamed.push(rename);
                }
                if is_sync_dir {
                    self.born.clear();
                    self.grave.clear();
                    self.renamed.clear();
                }
            }
            match (&mut r, read_info) {
                (Ok(IoDone::Data(d)), Some((file, offset, len))) => {
                    let total = self.fs.files.get(&fname(file)).map_or(0, |f| f.data.len());
                    let mid = (offset as usize).saturating_add(len) < total;
                    if mid && d.len() >= 2 && self.rng.chance(self.flt.short) {
                        let n = self.rng.below(d.len());
                        d.truncate(n);
                        FAULT_INJECTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    } else if self.rng.chance(self.flt.long) {
                        FAULT_INJECTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let extra = self.rng.range(1, 24);
                        let mut grown = d.to_vec();
                        for _ in 0..extra {
                            grown.push(self.rng.next() as u8);
                        }
                        *d = Bytes::from(grown);
                    }
                }
                (Ok(IoDone::Data(d)), None) if was_read_all => {
                    if d.len() >= 2 && self.rng.chance(self.flt.readall_short) {
                        let n = self.rng.below(d.len());
                        d.truncate(n);
                    } else if self.rng.chance(self.flt.readall_long) {
                        let extra = self.rng.range(1, 24);
                        let mut grown = d.to_vec();
                        for _ in 0..extra {
                            grown.push(self.rng.next() as u8);
                        }
                        *d = Bytes::from(grown);
                    }
                }
                (Ok(IoDone::Listing(v)), _) if was_list => {
                    v.extend(self.flt.list_extra.iter().copied());
                }
                _ => {}
            }
            r
        }

        pub fn pump(&mut self) {
            self.pump_max(usize::MAX);
        }

        pub fn pump_max(&mut self, mut max_io: usize) {
            let mut ticks = 0usize;
            loop {
                if self.crashed {
                    return;
                }
                let mut batch: Vec<(IoId, IoRequest)> = std::mem::take(&mut self.pending_io);
                loop {
                    match self.engine.poll() {
                        Some(Output::Io(id, req, _)) => batch.push((id, req)),
                        Some(Output::Done(op, res)) => {
                            if matches!(res, Ok(Response::Closed)) && self.close_ops.contains(&op.0)
                            {
                                self.closed_seen = true;
                            }
                            if self.answers.insert(op.0, res).is_some() {
                                self.note("DOUBLE-ANSWER", format!("op {}", op.0));
                            }
                        }
                        Some(Output::Ready(r)) => self.ready = Some(r),
                        Some(Output::Work(id, job)) => {
                            let rep = job.run();
                            self.feed(Input::Work(id, rep));
                        }
                        Some(Output::Abandon(_)) => {}
                        Some(Output::Continue) => {
                            if self.cont_pending {
                                self.note("DOUBLE-CONTINUE", String::new());
                            }
                            self.cont_pending = true;
                        }
                        None => match self.engine.deadline() {
                            Some(at) if ticks < self.tick_cap => {
                                ticks += 1;
                                self.vt = self.vt.max(at.saturating_since(self.base));
                                self.feed(Input::Tick);
                            }
                            _ => break,
                        },
                    }
                }
                if self.cont_pending && (batch.is_empty() || self.rng.chance(500)) {
                    self.cont_pending = false;
                    self.pending_io.extend(batch);
                    self.feed(Input::Continue);
                    continue;
                }
                if batch.is_empty() {
                    return;
                }
                for i in (1..batch.len()).rev() {
                    let j = self.rng.below(i + 1);
                    batch.swap(i, j);
                }
                let mut it = batch.into_iter();
                while let Some((id, req)) = it.next() {
                    if max_io == 0 {
                        self.pending_io.push((id, req));
                        self.pending_io.extend(it);
                        return;
                    }
                    max_io -= 1;
                    if self.budget == Some(0) {
                        self.crashed = true;
                        return;
                    }
                    let r = self.exec(req);
                    if let Some(b) = &mut self.budget {
                        *b -= 1;
                        if *b == 0 && self.rng.chance(500) {
                            self.crashed = true;
                            return;
                        }
                    }
                    self.feed(Input::Completed(id, r));
                }
            }
        }

        pub fn power_loss(&mut self, garbage: bool) {
            if self.strict_dir {
                let renamed = std::mem::take(&mut self.renamed);
                for (from, to, replaced) in renamed.into_iter().rev() {
                    if !self.rng.chance(500) {
                        continue;
                    }
                    if let Some(mut moved) = self.fs.files.remove(&to) {
                        moved.id = from;
                        self.fs.files.insert(fname(from), moved);
                    }
                    if let Some(old) = replaced {
                        self.fs.files.insert(to, old);
                    }
                }
                let born: Vec<String> = self.born.iter().cloned().collect();
                for n in born {
                    if self.rng.chance(500) {
                        self.fs.files.remove(&n);
                    }
                }
                let grave: Vec<(String, FileData)> =
                    std::mem::take(&mut self.grave).into_iter().collect();
                for (n, d) in grave {
                    if !self.fs.files.contains_key(&n) && self.rng.chance(500) {
                        self.fs.files.insert(n, d);
                    }
                }
            }
            self.fs.crash(true, garbage, &mut self.rng);
        }

        pub fn into_fs(self) -> Fs {
            self.fs
        }
    }

    pub fn rd() -> ReadOptions {
        ReadOptions::default()
    }

    pub fn get(
        h: &mut H,
        key: &[u8],
        snap: Option<Snapshot>,
    ) -> Option<Result<Option<Vec<u8>>, Error>> {
        let r = h.call(Request::Get {
            key: key.to_vec(),
            snapshot: snap,
            options: rd(),
        })?;
        Some(r.and_then(|r| match r {
            Response::Value(v) => Ok(v),
            other => Err(Error::new(
                ErrorKind::Internal,
                &format!("Get answered {other:?}"),
            )),
        }))
    }

    pub fn scan(h: &mut H, snap: Option<Snapshot>, page: usize) -> Option<Result<Vec<Kv>, Error>> {
        let id = match h.call(Request::NewIterator {
            snapshot: snap,
            bounds: Bounds::all(),
            options: rd(),
        })? {
            Ok(Response::Iterator(id)) => id,
            Ok(other) => {
                return Some(Err(Error::new(
                    ErrorKind::Internal,
                    &format!("NewIterator answered {other:?}"),
                )));
            }
            Err(e) => return Some(Err(e)),
        };
        let mut out = Vec::new();
        let result = loop {
            match h.call(Request::Iter {
                id,
                step: IterStep::Next {
                    max_entries: page,
                    max_bytes: usize::MAX,
                },
            }) {
                None => return None,
                Some(Err(e)) => break Err(e),
                Some(Ok(Response::Entries(p))) => {
                    for (k, v) in p.iter() {
                        out.push((k.to_vec(), v.to_vec()));
                    }
                    if p.exhausted {
                        break Ok(());
                    }
                }
                Some(Ok(other)) => {
                    break Err(Error::new(
                        ErrorKind::Internal,
                        &format!("Iter answered {other:?}"),
                    ));
                }
            }
        };
        let _ = h.call(Request::CloseIterator(id))?;
        Some(result.map(|_| out))
    }

    pub fn gen_key(rng: &mut Rng, ck: CK) -> Vec<u8> {
        let alpha: &[u8] = match ck {
            CK::Fold => b"aAbBzZ",
            _ => &[b'a', b'b', b'B', 0x00, 0xff, b'z', 0x7f],
        };
        let n = rng.range(0, 4);
        (0..n).map(|_| *rng.pick(alpha)).collect()
    }

    pub fn gen_pool(rng: &mut Rng, ck: CK) -> Vec<Vec<u8>> {
        let n = rng.range(6, 30);
        (0..n).map(|_| gen_key(rng, ck)).collect()
    }

    pub fn walk_iter(
        h: &mut H,
        m: &M,
        snap: Option<Snapshot>,
        pool: &[Vec<u8>],
        steps: usize,
    ) -> Option<Res> {
        let ck = m.ck;
        let bound = |h: &mut H, end: bool| -> Bound<Vec<u8>> {
            if h.rng.chance(450) {
                let key = if h.rng.chance(600) {
                    h.rng.pick(pool).clone()
                } else {
                    gen_key(&mut h.rng, ck)
                };
                if h.rng.chance(500) == end {
                    Bound::Excluded(key)
                } else {
                    Bound::Included(key)
                }
            } else {
                Bound::Unbounded
            }
        };
        let lower = bound(h, false);
        let upper = bound(h, true);
        let view = m.view(&lower, &upper);
        let id = match h.call(Request::NewIterator {
            snapshot: snap,
            bounds: Bounds::range((lower.clone(), upper.clone())),
            options: rd(),
        })? {
            Ok(Response::Iterator(id)) => id,
            other => {
                return Some(Err((
                    "NEWITER".into(),
                    format!("NewIterator answered {other:?}"),
                )));
            }
        };
        let mut pos = IP::Before;
        for _ in 0..steps {
            let step = match h.rng.below(100) {
                0..=7 => StepDesc::First,
                8..=15 => StepDesc::Last,
                16..=33 => StepDesc::Seek(if h.rng.chance(600) {
                    h.rng.pick(pool).clone()
                } else {
                    gen_key(&mut h.rng, ck)
                }),
                34..=67 => StepDesc::Next(
                    *h.rng.pick(&[1usize, 2, 3, 5, 100]),
                    *h.rng.pick(&[1usize, 30, 1000, usize::MAX]),
                ),
                _ => StepDesc::Prev(
                    *h.rng.pick(&[1usize, 2, 3, 5, 100]),
                    *h.rng.pick(&[1usize, 30, 1000, usize::MAX]),
                ),
            };
            let single = h.rng.below(2) == 0;
            let req = match &step {
                StepDesc::First => IterStep::SeekFirst,
                StepDesc::Last => IterStep::SeekLast,
                StepDesc::Seek(k) => IterStep::Seek(k.clone()),
                StepDesc::Next(1, _) if single => IterStep::Next1,
                StepDesc::Prev(1, _) if single => IterStep::Prev1,
                StepDesc::Next(a, b) => IterStep::Next {
                    max_entries: *a,
                    max_bytes: *b,
                },
                StepDesc::Prev(a, b) => IterStep::Prev {
                    max_entries: *a,
                    max_bytes: *b,
                },
            };
            let res = h.call(Request::Iter { id, step: req })?;
            let (e, v, ex, np) = istep(ck, &view, &pos, &step);
            let ok = match res {
                Ok(Response::Entry(a))
                    if matches!(step, StepDesc::Next(..) | StepDesc::Prev(..)) =>
                {
                    let a = a.map(|(k, v)| (k.to_vec(), v.to_vec()));
                    a.as_ref() == v.first() && v.len() <= 1 && (a.is_some() || ex)
                }
                Ok(Response::Entry(a)) => a.map(|(k, v)| (k.to_vec(), v.to_vec())) == e,
                Ok(Response::Entries(p)) => {
                    let got: Vec<Kv> = p.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
                    got == v && p.exhausted == ex
                }
                Ok(other) => return Some(Err(("ITER-RESPONSE".into(), format!("{other:?}")))),
                Err(e) => return Some(Err(("ITER-ERROR".into(), format!("{step:?} failed: {e}")))),
            };
            if !ok {
                return Some(Err((
                    "ITER-MISMATCH".into(),
                    format!(
                        "cmp {ck:?} bounds {:?}..{:?} {step:?} from {pos:?}: expected entry={:?} entries={:?} ex={ex}; view={:?}",
                        lower.as_ref().map(|k| esc(k)),
                        upper.as_ref().map(|k| esc(k)),
                        e.as_ref().map(|k| esc(&k.0)),
                        v.iter().map(|k| esc(&k.0)).collect::<Vec<_>>(),
                        view.iter().map(|k| esc(&k.0)).collect::<Vec<_>>()
                    ),
                )));
            }
            pos = np;
        }
        let _ = h.call(Request::CloseIterator(id))?;
        Some(Ok(()))
    }

    pub fn check_gets(h: &mut H, m: &M, snap: Option<Snapshot>, pool: &[Vec<u8>]) -> Option<Res> {
        for k in pool {
            let got = get(h, k, snap)?;
            match got {
                Ok(v) if v.as_ref() == m.get(k) => {}
                other => {
                    return Some(Err((
                        "GET-MISMATCH".into(),
                        format!(
                            "cmp {:?} key {:?}: got {other:?} want {:?}",
                            m.ck,
                            esc(k),
                            m.get(k)
                        ),
                    )));
                }
            }
        }
        Some(Ok(()))
    }

    pub fn check_scan(h: &mut H, m: &M, snap: Option<Snapshot>) -> Option<Res> {
        let page = *h.rng.pick(&[1usize, 3, 7, 1000]);
        match scan(h, snap, page)? {
            Ok(v) if v == m.v => Some(Ok(())),
            other => Some(Err((
                "SCAN-MISMATCH".into(),
                format!(
                    "cmp {:?}: got {:?} want {:?}",
                    m.ck,
                    other.map(|v| v.iter().map(|k| esc(&k.0)).collect::<Vec<_>>()),
                    m.v.iter().map(|k| esc(&k.0)).collect::<Vec<_>>()
                ),
            ))),
        }
    }

    #[derive(Clone)]
    pub struct Params {
        pub ck: CK,
        pub opts: Options,
        pub paranoid: bool,
    }

    pub fn gen_params(rng: &mut Rng, ck: CK) -> Params {
        let paranoid = rng.chance(250);
        let c0 = rng.range(1, 4);
        let slow = c0 + rng.range(0, 2);
        let mut o = Options::default()
            .create_if_missing(true)
            .write_buffer_size(*rng.pick(&[256usize, 512, 1024, 2048]))
            .block_size(*rng.pick(&[32usize, 64, 128, 256]))
            .max_file_size(*rng.pick(&[256usize, 512, 1024, 4096]))
            .l0_compaction_trigger(c0)
            .l0_slowdown_writes_trigger(slow)
            .l0_stop_writes_trigger(slow + rng.range(1, 3))
            .level_base_bytes(*rng.pick(&[1024usize, 4096]))
            .level_size_multiplier(*rng.pick(&[2usize, 10]))
            .block_restart_interval(*rng.pick(&[1usize, 4, 16]))
            .reuse_logs(false)
            .reuse_manifest(rng.chance(300))
            .sync_each_chunk(rng.chance(300))
            .verify_checksums(rng.chance(500))
            .paranoid_checks(paranoid)
            .block_cache_capacity(*rng.pick(&[0usize, 1 << 20]));
        if rng.chance(400) {
            o = o.no_compression();
        }
        o = if rng.chance(500) && (ck != CK::Fold || env_flag("SIM2_FOLD_BLOOM")) {
            o.bloom_filter(10)
        } else {
            o.no_filter()
        };
        if rng.chance(300) {
            o = o.flush_parts(*rng.pick(&[2usize, 3, 5]));
        }
        if rng.chance(300) {
            o = o.compaction_parts(*rng.pick(&[2usize, 3, 5]));
        }
        Params {
            ck,
            opts: with_cmp(o, ck),
            paranoid,
        }
    }

    pub fn pick_ck(rng: &mut Rng) -> CK {
        match std::env::var("SIM2_CMP").as_deref() {
            Ok("bytewise") => CK::Bytewise,
            Ok("reverse") => CK::Reverse,
            Ok("shortlex") => CK::Shortlex,
            Ok("fold") => CK::Fold,
            _ => *rng.pick(&[
                CK::Bytewise,
                CK::Reverse,
                CK::Shortlex,
                CK::Fold,
                CK::Reverse,
                CK::Shortlex,
                CK::Fold,
            ]),
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub enum EndMode {
        Fresh,
        ClosePower,
        CleanClose,
        Process,
        Power,
    }

    pub struct Life {
        pub p: Params,
        pub rng: Rng,
        pub fs: Fs,
        pub states: Vec<M>,
        pub lo: usize,
        pub pool: Vec<Vec<u8>>,
        pub prev_end: EndMode,
        pub counter: u64,
        pub crash_enabled: bool,
        pub stats: BTreeMap<String, u64>,
        pub cycle_no: usize,
        pub acked: usize,
        pub acked_sync: usize,
        pub pending_notes: Vec<(String, String)>,
        pub ever: std::collections::HashSet<(Vec<u8>, Vec<u8>)>,
    }

    pub fn find_prefix(states: &[M], lo: usize, hi: usize, rec: &[Kv]) -> Option<usize> {
        (lo..=hi.min(states.len() - 1))
            .rev()
            .find(|&j| states[j].v == rec)
    }

    pub fn state_diff(m: &M, rec: &[Kv]) -> String {
        let mut missing = Vec::new();
        let mut extra = Vec::new();
        let mut differ = Vec::new();
        for (k, v) in &m.v {
            match rec
                .iter()
                .find(|e| ck_cmp(m.ck, &e.0, k) == Ordering::Equal)
            {
                None => missing.push(esc(k)),
                Some(e) if e.1 != *v => differ.push(format!(
                    "{} model {} rec {}",
                    esc(k),
                    String::from_utf8_lossy(&v[..v.len().min(8)]),
                    String::from_utf8_lossy(&e.1[..e.1.len().min(8)])
                )),
                _ => {}
            }
        }
        for (k, _) in rec {
            if m.get(k).is_none() {
                extra.push(esc(k));
            }
        }
        format!("missing {missing:?} extra {extra:?} differ {differ:?}")
    }

    impl Life {
        pub fn new(seed: u64) -> Life {
            let mut rng = Rng::new(seed ^ 0x51_11_77);
            let ck = pick_ck(&mut rng);
            let p = gen_params(&mut rng, ck);
            let pool = gen_pool(&mut rng, ck);
            Life {
                p,
                rng,
                fs: Fs::new(),
                states: vec![M::new(ck)],
                lo: 0,
                pool,
                prev_end: EndMode::Fresh,
                counter: 0,
                crash_enabled: !env_flag("SIM2_NO_CRASH"),
                stats: BTreeMap::new(),
                cycle_no: 0,
                acked: 0,
                acked_sync: 0,
                pending_notes: Vec::new(),
                ever: Default::default(),
            }
        }

        pub fn clone_params(&self) -> Life {
            Life {
                p: self.p.clone(),
                rng: self.rng.clone(),
                fs: Fs::new(),
                states: self.states.clone(),
                lo: self.lo,
                pool: self.pool.clone(),
                prev_end: self.prev_end,
                counter: self.counter,
                crash_enabled: self.crash_enabled,
                stats: BTreeMap::new(),
                cycle_no: self.cycle_no,
                acked: self.acked,
                acked_sync: self.acked_sync,
                pending_notes: Vec::new(),
                ever: self.ever.clone(),
            }
        }

        pub fn stat(&mut self, k: &str) {
            *self.stats.entry(k.to_string()).or_insert(0) += 1;
        }

        pub fn norm(&self, k: &[u8]) -> Vec<u8> {
            if self.p.ck == CK::Fold {
                k.to_ascii_lowercase()
            } else {
                k.to_vec()
            }
        }

        fn value(&mut self) -> Vec<u8> {
            self.counter += 1;
            let pad = if self.rng.chance(60) {
                self.rng.range(200, 700)
            } else {
                self.rng.range(0, 30)
            };
            let mut v = format!("v{}-", self.counter).into_bytes();
            v.extend(std::iter::repeat(b'x').take(pad));
            v
        }

        fn gen_batch(&mut self) -> (Ops, WriteBatch) {
            let n = self.rng.range(1, 4);
            let mut ops: Ops = Vec::new();
            let mut b = WriteBatch::new();
            for _ in 0..n {
                let k = if self.rng.chance(850) {
                    self.rng.pick(&self.pool).clone()
                } else {
                    gen_key(&mut self.rng, self.p.ck)
                };
                if self.rng.chance(250) {
                    b.delete(&k);
                    ops.push((k, None));
                } else {
                    let v = self.value();
                    b.put(&k, &v);
                    self.ever.insert((self.norm(&k), v.clone()));
                    ops.push((k, Some(v)));
                }
            }
            (ops, b)
        }

        pub fn cycle(&mut self) -> Res {
            self.cycle_no += 1;
            tr(format!(
                "== cycle {} prev_end {:?} lo {} states {} ck {:?}",
                self.cycle_no,
                self.prev_end,
                self.lo,
                self.states.len() - 1,
                self.p.ck
            ));
            let budget = if self.crash_enabled && self.rng.chance(750) {
                Some(self.rng.range(0, 500) as u64)
            } else {
                None
            };
            let hrng = Rng::new(self.rng.next());
            let fs = std::mem::replace(&mut self.fs, Fs::new());
            let mut h = match H::boot(fs, self.p.opts.clone(), hrng, budget) {
                Ok(h) => h,
                Err(e) => bad!("OPEN-REJECTED", "Engine::open rejected the options: {e}"),
            };
            let res = self.cycle_inner(&mut h);
            let notes = h.check();
            let end = self.finish(h);
            self.prev_end = end;
            res?;
            notes?;
            if let Some((c, m)) = self.pending_notes.pop() {
                bad!(c, "{m}");
            }
            Ok(())
        }

        fn known(&mut self, what: &str) -> Res {
            self.stat(what);
            Err(("KNOWN-".to_string() + what, String::new()))
        }

        fn cycle_inner(&mut self, h: &mut H) -> Res {
            let hi = self.states.len() - 1;
            if !h.crashed {
                match h.ready.take() {
                    Some(Ok(())) => {}
                    Some(Err(e)) => {
                        let msg = e.to_string();
                        if h.strict_dir
                            && matches!(self.prev_end, EndMode::Power | EndMode::ClosePower)
                            && (msg.contains("missing files")
                                || msg.contains("not found")
                                || msg.contains("missing")
                                || msg.contains("MANIFEST")
                                || msg.contains("CURRENT"))
                        {
                            return self.known("DUR1-OPEN-FAIL");
                        }
                        bad!(
                            "REOPEN-FAIL",
                            "cycle {} after {:?}: {e}",
                            self.cycle_no,
                            self.prev_end
                        );
                    }
                    None => {
                        h.check()?;
                        bad!("OPEN-STALL", "no Ready after open, cycle {}", self.cycle_no);
                    }
                }
                if self.prev_end != EndMode::Fresh {
                    if let Some(rec) = scan(h, None, 5) {
                        let rec = match rec {
                            Ok(v) => v,
                            Err(e) => bad!(
                                "RECOVERED-SCAN-FAIL",
                                "{e}; files {:?}",
                                h.fs.files
                                    .iter()
                                    .map(|(n, f)| format!("{n}:{}", f.data.len()))
                                    .collect::<Vec<_>>()
                            ),
                        };
                        match find_prefix(&self.states, self.lo, hi, &rec) {
                            Some(j) => {
                                tr(format!("recovered state {j}"));
                                self.states.truncate(j + 1);
                                self.lo = j;
                                self.acked = j;
                                self.acked_sync = j;
                            }
                            None => {
                                bad!(
                                    "RECOVERY-NOT-PREFIX",
                                    "cycle {} after {:?}: required >= {} of {}; {}",
                                    self.cycle_no,
                                    self.prev_end,
                                    self.lo,
                                    hi,
                                    state_diff(&self.states[self.lo], &rec)
                                );
                            }
                        }
                    }
                }
            }
            if h.crashed {
                return Ok(());
            }
            let mut snaps: Vec<(Snapshot, M)> = Vec::new();
            let ops_n = self.rng.range(8, 60);
            for _ in 0..ops_n {
                if h.crashed {
                    break;
                }
                let cur = self.states.last().unwrap().clone();
                match self.rng.below(100) {
                    0..=44 => {
                        let n = self.rng.range(1, 3);
                        let mut ids = Vec::new();
                        for _ in 0..n {
                            let (ops, b) = self.gen_batch();
                            let mut next = self.states.last().unwrap().clone();
                            next.apply(&ops);
                            self.states.push(next);
                            let sync = self.rng.chance(400);
                            tr(format!(
                                "submit write {} sync {sync} ops {:?}",
                                self.states.len() - 1,
                                ops.iter()
                                    .map(|(k, v)| format!(
                                        "{}{}",
                                        esc(k),
                                        if v.is_some() { "+" } else { "-" }
                                    ))
                                    .collect::<Vec<_>>()
                            ));
                            let id = h.submit(Request::Write { batch: b, sync });
                            ids.push((id, self.states.len() - 1, sync));
                        }
                        h.pump();
                        for (id, idx, sync) in ids {
                            match h.take(id) {
                                Some(Ok(Response::Written)) => {
                                    self.acked = self.acked.max(idx);
                                    if sync {
                                        self.acked_sync = self.acked_sync.max(idx);
                                    }
                                }
                                Some(other) => {
                                    bad!("WRITE-FAILED", "write {idx} answered {other:?}")
                                }
                                None => {}
                            }
                        }
                    }
                    45..=59 => {
                        if let Some(r) = check_gets(h, &cur, None, &self.pool) {
                            r?;
                        }
                    }
                    60..=74 => {
                        let steps = self.rng.range(3, 10);
                        let pool = self.pool.clone();
                        if let Some(r) = walk_iter(h, &cur, None, &pool, steps) {
                            r?;
                        }
                    }
                    75..=82 => {
                        if snaps.len() < 3 {
                            if let Some(Ok(Response::Snapshot(s))) =
                                h.call(Request::GetSnapshot { options: rd() })
                            {
                                snaps.push((s, cur));
                            }
                        } else if !snaps.is_empty() {
                            let i = self.rng.below(snaps.len());
                            let (s, m) = snaps[i].clone();
                            let pool = self.pool.clone();
                            if let Some(r) = check_gets(h, &m, Some(s), &pool) {
                                r?;
                            }
                            let steps = self.rng.range(2, 6);
                            if let Some(r) = walk_iter(h, &m, Some(s), &pool, steps) {
                                r?;
                            }
                            if self.rng.chance(500) {
                                let (s, _) = snaps.swap_remove(i);
                                h.call(Request::ReleaseSnapshot(s));
                            }
                        }
                    }
                    83..=88 => {
                        h.call(Request::Flush);
                    }
                    89..=94 => {
                        let from = if self.rng.chance(500) {
                            Some(self.rng.pick(&self.pool).clone())
                        } else {
                            None
                        };
                        let to = if self.rng.chance(500) {
                            Some(self.rng.pick(&self.pool).clone())
                        } else {
                            None
                        };
                        if let Some(r) = h.call(Request::CompactRange { from, to }) {
                            if let Err(e) = r {
                                bad!("COMPACT-FAILED", "{e}");
                            }
                        }
                        if let Some(r) = check_scan(h, &cur, None) {
                            r?;
                        }
                    }
                    _ => {
                        h.call(Request::WaitIdle);
                    }
                }
                h.check()?;
            }
            if h.crashed {
                return Ok(());
            }
            for (s, _) in snaps {
                h.call(Request::ReleaseSnapshot(s));
            }
            let cur = self.states.last().unwrap().clone();
            if let Some(r) = check_scan(h, &cur, None) {
                r?;
            }
            let pool = self.pool.clone();
            if let Some(r) = check_gets(h, &cur, None, &pool) {
                r?;
            }
            h.check()?;
            Ok(())
        }

        fn finish(&mut self, mut h: H) -> EndMode {
            let garbage = !self.p.paranoid && self.rng.chance(400);
            tr(format!(
                "cycle end crashed={} ios={} acked {} acked_sync {} lo {}",
                h.crashed, h.ios, self.acked, self.acked_sync, self.lo
            ));
            let end = if h.crashed {
                if self.rng.chance(650) {
                    EndMode::Power
                } else {
                    EndMode::Process
                }
            } else {
                match self.rng.below(100) {
                    0..=34 => EndMode::CleanClose,
                    35..=44 => EndMode::ClosePower,
                    45..=69 => EndMode::Process,
                    _ => EndMode::Power,
                }
            };
            match end {
                EndMode::CleanClose | EndMode::ClosePower => {
                    let flush = end == EndMode::ClosePower || self.rng.chance(600);
                    h.budget = None;
                    let r = h.call(Request::Close { flush });
                    if !matches!(r, Some(Ok(Response::Closed))) {
                        h.note("CLOSE-FAILED", format!("{r:?}"));
                    }
                    if !flush && end == EndMode::CleanClose {
                        self.lo = self.lo.max(self.acked);
                    }
                    if flush {
                        self.lo = self.lo.max(self.acked);
                    }
                    if end == EndMode::ClosePower {
                        h.power_loss(garbage);
                    } else {
                        h.fs.crash(false, false, &mut h.rng);
                    }
                }
                EndMode::Process => {
                    self.lo = self.lo.max(self.acked);
                    h.fs.crash(false, false, &mut h.rng);
                }
                EndMode::Power => {
                    self.lo = self.lo.max(self.acked_sync);
                    h.power_loss(garbage);
                }
                EndMode::Fresh => {}
            }
            if !h.notes.is_empty() {
                self.pending_notes.extend(h.notes.drain(..));
            }
            tr(format!("end mode {end:?} lo now {}", self.lo));
            self.acked = self.lo;
            self.acked_sync = self.lo;
            self.fs = h.into_fs();
            end
        }
    }

    pub fn scen_cycles(seed: u64) -> (Res, BTreeMap<String, u64>) {
        let mut life = Life::new(seed);
        let n = life.rng.range(3, 8);
        let mut r = Ok(());
        for i in 0..=n {
            if i == n {
                life.crash_enabled = false;
            }
            r = life.cycle();
            if r.is_err() {
                break;
            }
        }
        (r, life.stats)
    }

    pub fn drive_repair(
        fs: &mut Fs,
        rng: &mut Rng,
        opts: &Options,
        budget: &mut Option<u64>,
    ) -> Option<Result<(), Error>> {
        let mut rep = match Repair::new(opts.clone()) {
            Ok(r) => r,
            Err(e) => return Some(Err(e)),
        };
        let mut pending: Vec<(IoId, IoRequest)> = Vec::new();
        let mut steps = 0usize;
        loop {
            steps += 1;
            if steps > 2_000_000 {
                return Some(Err(Error::new(
                    ErrorKind::Internal,
                    "repair did not finish (harness step cap)",
                )));
            }
            match rep.poll() {
                Some(MaintenanceOutput::Io(id, req)) => pending.push((id, req)),
                Some(MaintenanceOutput::Working) => {}
                Some(MaintenanceOutput::Finished(r)) => {
                    if !pending.is_empty() {
                        fs.note(
                            "REPAIR-IO-AFTER-FINISH-PENDING",
                            format!("{} outstanding", pending.len()),
                        );
                    }
                    return Some(r);
                }
                None => {
                    if pending.is_empty() {
                        return Some(Err(Error::new(
                            ErrorKind::Internal,
                            "repair stalled: no output and no IO outstanding",
                        )));
                    }
                    let i = rng.below(pending.len());
                    let (id, req) = pending.swap_remove(i);
                    if *budget == Some(0) {
                        return None;
                    }
                    let r = fs.execute(req, false, rng);
                    if let Some(b) = budget {
                        *b -= 1;
                        if *b == 0 && rng.chance(500) {
                            return None;
                        }
                    }
                    rep.handle(MaintenanceInput::Completed(id, r));
                }
            }
        }
    }

    pub fn open_scan(fs: Fs, opts: &Options, rng: &mut Rng) -> (Fs, Result<Vec<Kv>, String>) {
        let mut h = match H::boot(fs, opts.clone(), Rng::new(rng.next()), None) {
            Ok(h) => h,
            Err(e) => return (Fs::new(), Err(format!("open rejected: {e}"))),
        };
        let res = (|| {
            match h.ready.take() {
                Some(Ok(())) => {}
                Some(Err(e)) => return Err(format!("open failed: {e}")),
                None => return Err("open never became ready".to_string()),
            }
            match scan(&mut h, None, 5) {
                Some(Ok(v)) => Ok(v),
                Some(Err(e)) => Err(format!("scan failed: {e}")),
                None => Err("scan unanswered".to_string()),
            }
        })();
        if res.is_ok() {
            h.call(Request::Close { flush: false });
        } else {
            h.fs.crash(false, false, &mut h.rng);
        }
        let note = h.check().err();
        let fs = h.into_fs();
        match (res, note) {
            (Ok(_), Some((c, m))) => (fs, Err(format!("{c}: {m}"))),
            (r, _) => (fs, r),
        }
    }

    pub fn open_flush_close(
        fs: Fs,
        opts: &Options,
        rng: &mut Rng,
    ) -> (Fs, Result<Vec<Kv>, String>) {
        let mut h = match H::boot(fs, opts.clone(), Rng::new(rng.next()), None) {
            Ok(h) => h,
            Err(e) => return (Fs::new(), Err(format!("open rejected: {e}"))),
        };
        let res = (|| {
            match h.ready.take() {
                Some(Ok(())) => {}
                Some(Err(e)) => return Err(format!("open failed: {e}")),
                None => return Err("open never became ready".to_string()),
            }
            let v = match scan(&mut h, None, 5) {
                Some(Ok(v)) => v,
                other => return Err(format!("scan: {other:?}")),
            };
            match h.call(Request::Close { flush: true }) {
                Some(Ok(Response::Closed)) => Ok(v),
                other => Err(format!("close: {other:?}")),
            }
        })();
        if res.is_err() {
            h.fs.crash(false, false, &mut h.rng);
        }
        (h.into_fs(), res)
    }

    pub fn judge(life: &mut Life, hi: usize, lo: usize, rec: &[Kv], what: &str) -> Res {
        let ck = life.p.ck;
        if find_prefix(&life.states, lo, hi, rec).is_some() {
            life.stat(&format!("{what}.exact-prefix"));
            return Ok(());
        }
        let mut stale = 0;
        for (k, v) in rec {
            let mut newest = false;
            for j in (lo..=hi.min(life.states.len() - 1)).rev() {
                if life.states[j].get(k) == Some(v) {
                    newest = true;
                    break;
                }
            }
            if !life.ever.contains(&(life.norm(k), v.clone())) {
                bad!(
                    "REPAIR-INVENTED",
                    "{what}: key {:?} value {:?} was never written",
                    esc(k),
                    String::from_utf8_lossy(&v[..v.len().min(12)])
                );
            }
            if !newest {
                stale += 1;
            }
        }
        for (k, v) in &life.states[lo].v {
            let stable =
                (lo..=hi.min(life.states.len() - 1)).all(|j| life.states[j].get(k) == Some(v));
            if stable && !rec.iter().any(|e| ck_cmp(ck, &e.0, k) == Ordering::Equal) {
                bad!(
                    "REPAIR-LOST-SYNCED",
                    "{what}: key {:?} durable since write {lo} and never changed is missing after repair ({})",
                    esc(k),
                    state_diff(&life.states[lo], rec)
                );
            }
        }
        if env_flag("SIM2_STALE_FAIL") {
            bad!(
                "REPAIR-STALE",
                "{what}: lo {lo} hi {hi} stale {stale}: {}",
                state_diff(&life.states[lo], rec)
            );
        }
        life.stat(&format!("{what}.non-prefix-but-history-valid"));
        if stale > 0 {
            life.stat(&format!("{what}.stale-values"));
        }
        Ok(())
    }

    #[derive(Clone, Copy, Debug)]
    pub enum Dmg {
        Delete,
        Truncate,
        BitFlip,
        Zero,
        Garbage,
    }

    pub fn damage(fs: &mut Fs, name: &str, how: Dmg, rng: &mut Rng) {
        match how {
            Dmg::Delete => {
                fs.files.remove(name);
            }
            Dmg::Truncate => {
                if let Some(f) = fs.files.get_mut(name) {
                    let n = rng.below(f.data.len() + 1);
                    f.data.truncate(n);
                    f.synced = f.synced.min(n);
                }
            }
            Dmg::BitFlip => {
                if let Some(f) = fs.files.get_mut(name) {
                    for _ in 0..rng.range(1, 4) {
                        if !f.data.is_empty() {
                            let i = rng.below(f.data.len());
                            f.data[i] ^= 1 << rng.below(8);
                        }
                    }
                }
            }
            Dmg::Zero => {
                if let Some(f) = fs.files.get_mut(name) {
                    if !f.data.is_empty() {
                        let a = rng.below(f.data.len());
                        let b = (a + rng.range(8, 200)).min(f.data.len());
                        for x in &mut f.data[a..b] {
                            *x = 0;
                        }
                    }
                }
            }
            Dmg::Garbage => {
                if let Some(f) = fs.files.get_mut(name) {
                    for _ in 0..rng.range(1, 100) {
                        f.data.push(rng.next() as u8);
                    }
                    f.synced = f.data.len();
                }
            }
        }
    }

    pub fn clone_fs(fs: &Fs) -> Fs {
        let mut n = Fs::new();
        for (k, f) in &fs.files {
            n.files.insert(
                k.clone(),
                FileData {
                    id: f.id,
                    data: f.data.clone(),
                    synced: f.synced,
                },
            );
        }
        n
    }

    pub fn names_where(fs: &Fs, p: impl Fn(&FileId) -> bool) -> Vec<String> {
        fs.files
            .iter()
            .filter(|(_, f)| p(&f.id))
            .map(|(n, _)| n.clone())
            .collect()
    }

    fn pick_dmg(rng: &mut Rng) -> Dmg {
        *rng.pick(&[
            Dmg::Delete,
            Dmg::Truncate,
            Dmg::BitFlip,
            Dmg::Zero,
            Dmg::Garbage,
        ])
    }

    pub fn scen_repair(seed: u64) -> (Res, BTreeMap<String, u64>) {
        let mut life = Life::new(seed ^ 0xBEEF);
        let r = repair_inner(&mut life, seed);
        (r, life.stats)
    }

    fn repair_inner(life: &mut Life, _seed: u64) -> Res {
        let n = life.rng.range(1, 4);
        for _ in 0..n {
            life.cycle()?;
        }
        if life.fs.files.is_empty() {
            life.stat("skip.empty-image");
            return Ok(());
        }
        let hi = life.states.len() - 1;
        let lo = life.lo;
        let opts = if env_flag("SIM2_REPAIR_NO_VERIFY") {
            life.p.opts.clone()
        } else {
            life.p.opts.clone().verify_checksums(true)
        };
        let mut rrng = Rng::new(life.rng.next());
        let variant = life.rng.below(100);
        tr(format!("repair variant {variant} lo {lo} hi {hi}"));
        match variant {
            0..=24 => {
                let fs = std::mem::replace(&mut life.fs, Fs::new());
                let mut fs = fs;
                let orig = clone_fs(&fs);
                let mut budget = None;
                match drive_repair(&mut fs, &mut rrng, &opts, &mut budget) {
                    Some(Ok(())) => {}
                    Some(Err(e)) => bad!("REPAIR-FAILED", "plain repair of a crash image: {e}"),
                    None => unreachable!(),
                }
                if let Some((c, m)) = fs.notes.first().cloned() {
                    bad!(c, "{m}");
                }
                let (_, rec) = open_scan(fs, &opts, &mut rrng);
                match rec {
                    Ok(rec) if find_prefix(&life.states, lo, hi, &rec).is_none() => {
                        let (mut gc, normal) = open_scan(orig, &opts, &mut rrng);
                        let normal_exact = matches!(&normal, Ok(n) if find_prefix(&life.states, lo, hi, n).is_some());
                        if !normal_exact {
                            bad!(
                                "REOPEN-NOT-PREFIX",
                                "v1: normal open of the crash image is not a prefix either"
                            );
                        }
                        let mut b2 = None;
                        match drive_repair(&mut gc, &mut rrng, &opts, &mut b2) {
                            Some(Ok(())) => {}
                            other => {
                                bad!("REPAIR-FAILED", "v1 repair after normal open: {other:?}")
                            }
                        }
                        let (_, rec2) = open_scan(gc, &opts, &mut rrng);
                        match rec2 {
                            Ok(rec2) if find_prefix(&life.states, lo, hi, &rec2).is_some() => {
                                life.stat("v1.resurrect-explained-by-obsolete-files");
                                Ok(())
                            }
                            Ok(rec2) => {
                                let m = life.states[lo].clone();
                                bad!(
                                    "REPAIR-RESURRECTS-AFTER-GC",
                                    "v1: stale/non-prefix result persists after normal open removed garbage: {}",
                                    state_diff(&m, &rec2)
                                );
                            }
                            Err(e) => bad!("REPAIR-REOPEN-FAIL", "v1 second: {e}"),
                        }
                    }
                    Ok(rec) => judge(life, hi, lo, &rec, "v1-crash-image"),
                    Err(e) => bad!("REPAIR-REOPEN-FAIL", "v1: {e}"),
                }
            }
            25..=44 => {
                let fs = std::mem::replace(&mut life.fs, Fs::new());
                let (mut fs, s) = open_flush_close(fs, &opts, &mut rrng);
                let s = match s {
                    Ok(s) => s,
                    Err(e) => bad!("REOPEN-FAIL", "pre-damage open: {e}"),
                };
                let mut targets = names_where(&fs, |f| matches!(f, FileId::Descriptor(_)));
                targets.extend(names_where(&fs, |f| matches!(f, FileId::Current)));
                if targets.is_empty() {
                    return Ok(());
                }
                let t = rrng.pick(&targets).clone();
                let how = pick_dmg(&mut rrng);
                tr(format!("v2 damage {t} {how:?}"));
                damage(&mut fs, &t, how, &mut rrng);
                if rrng.chance(300) {
                    for t in names_where(&fs, |f| matches!(f, FileId::Descriptor(_))) {
                        damage(&mut fs, &t, pick_dmg(&mut rrng), &mut rrng);
                    }
                }
                let mut budget = None;
                match drive_repair(&mut fs, &mut rrng, &opts, &mut budget) {
                    Some(Ok(())) => {}
                    Some(Err(e)) => bad!("REPAIR-FAILED", "v2 repair after {how:?} of {t}: {e}"),
                    None => unreachable!(),
                }
                let (_, rec) = open_scan(fs, &opts, &mut rrng);
                match rec {
                    Ok(rec) if rec == s => {
                        life.stat("v2.manifest-damage.exact");
                        Ok(())
                    }
                    Ok(rec) => {
                        let m = M {
                            ck: life.p.ck,
                            v: s,
                        };
                        bad!(
                            "REPAIR-MANIFEST-DAMAGE-LOST-DATA",
                            "{how:?} of {t}: all tables and logs intact but state differs: {}",
                            state_diff(&m, &rec)
                        );
                    }
                    Err(e) => bad!("REPAIR-REOPEN-FAIL", "v2 {how:?} of {t}: {e}"),
                }
            }
            45..=69 => {
                let fs = std::mem::replace(&mut life.fs, Fs::new());
                let (fs, s) = open_flush_close(fs, &opts, &mut rrng);
                let s = match s {
                    Ok(s) => s,
                    Err(e) => bad!("REOPEN-FAIL", "pre-damage open: {e}"),
                };
                let tables = names_where(&fs, |f| matches!(f, FileId::Table(_)));
                if tables.is_empty() {
                    return Ok(());
                }
                let t = rrng.pick(&tables).clone();
                let how = pick_dmg(&mut rrng);
                if matches!(how, Dmg::Delete) {
                    return Ok(());
                }
                let mut fx = Fs::new();
                let mut fy = Fs::new();
                for (n, f) in &fs.files {
                    let copy = || FileData {
                        id: f.id,
                        data: f.data.clone(),
                        synced: f.synced,
                    };
                    fx.files.insert(n.clone(), copy());
                    if *n != t {
                        fy.files.insert(n.clone(), copy());
                    }
                }
                damage(&mut fx, &t, how, &mut rrng);
                let mut got = Vec::new();
                for (label, mut f) in [("x-damaged", fx), ("y-deleted", fy)] {
                    let mut budget = None;
                    match drive_repair(&mut f, &mut rrng, &opts, &mut budget) {
                        Some(Ok(())) => {}
                        Some(Err(e)) => bad!("REPAIR-FAILED", "v3 {label} ({how:?} of {t}): {e}"),
                        None => unreachable!(),
                    }
                    if let Some((c, m)) = f.notes.first().cloned() {
                        bad!(c, "{m}");
                    }
                    let (_, rec) = open_scan(f, &opts, &mut rrng);
                    match rec {
                        Ok(rec) => got.push(rec),
                        Err(e) => bad!("REPAIR-REOPEN-FAIL", "v3 {label} {how:?} of {t}: {e}"),
                    }
                }
                let (x, y) = (&got[0], &got[1]);
                for kv in x.iter().chain(y.iter()) {
                    if !life.ever.contains(&(life.norm(&kv.0), kv.1.clone())) {
                        bad!(
                            "REPAIR-INVENTED",
                            "v3 {how:?} of {t}: key {:?} has a value that was never written",
                            esc(&kv.0)
                        );
                    }
                }
                for kv in y
                    .iter()
                    .filter(|kv| s.iter().any(|e| e.0 == kv.0 && e.1 == kv.1))
                {
                    if !x.iter().any(|e| e.0 == kv.0 && e.1 == kv.1) {
                        bad!(
                            "REPAIR-CORRUPT-WORSE-THAN-MISSING",
                            "v3 {how:?} of {t}: entry {:?} survives when the table is deleted but not when it is corrupted (x={} y={})",
                            esc(&kv.0),
                            x.len(),
                            y.len()
                        );
                    }
                }
                life.stat("v3.table-damage.ok");
                Ok(())
            }
            70..=84 => {
                let fs = std::mem::replace(&mut life.fs, Fs::new());
                let mut fs = fs;
                let k = rrng.range(0, 60) as u64;
                let mut budget = Some(k);
                let crashed = drive_repair(&mut fs, &mut rrng, &opts, &mut budget).is_none();
                tr(format!(
                    "v4 crash during repair at io {k}: crashed={crashed}"
                ));
                let mut h = match H::boot(fs, opts.clone(), Rng::new(1), Some(0)) {
                    Ok(h) => h,
                    Err(e) => bad!("OPEN-REJECTED", "{e}"),
                };
                h.crashed = true;
                if crashed {
                    h.power_loss(!life.p.paranoid && rrng.chance(300));
                }
                let mut fs = h.into_fs();
                tr(format!(
                    "v4 files after crash: {:?}",
                    fs.files
                        .iter()
                        .map(|(n, f)| format!("{n}:{}/{}", f.data.len(), f.synced))
                        .collect::<Vec<_>>()
                ));
                let normal_open_first = rrng.chance(400);
                if normal_open_first {
                    let snapshot: Vec<(String, FileData)> = fs
                        .files
                        .iter()
                        .map(|(n, f)| {
                            (
                                n.clone(),
                                FileData {
                                    id: f.id,
                                    data: f.data.clone(),
                                    synced: f.synced,
                                },
                            )
                        })
                        .collect();
                    let (_, rec) = open_scan(
                        Fs {
                            files: snapshot.into_iter().collect(),
                            ..Fs::new()
                        },
                        &opts,
                        &mut rrng,
                    );
                    match rec {
                        Ok(rec) => judge(life, hi, lo, &rec, "v4-normal-open-after-repair-crash")?,
                        Err(e) => bad!("REPAIR-CRASH-OPEN-FAIL", "v4 normal open: {e}"),
                    }
                }
                let mut budget = None;
                match drive_repair(&mut fs, &mut rrng, &opts, &mut budget) {
                    Some(Ok(())) => {}
                    Some(Err(e)) => bad!(
                        "REPAIR-FAILED",
                        "second repair after a crash in repair: {e}"
                    ),
                    None => unreachable!(),
                }
                let (_, rec) = open_scan(fs, &opts, &mut rrng);
                match rec {
                    Ok(rec) => judge(life, hi, lo, &rec, "v4-second-repair"),
                    Err(e) => bad!("REPAIR-REOPEN-FAIL", "v4: {e}"),
                }
            }
            _ => {
                let mut fs = std::mem::replace(&mut life.fs, Fs::new());
                let logs = names_where(&fs, |f| matches!(f, FileId::Log(_)));
                let mut tabs = names_where(&fs, |f| matches!(f, FileId::Table(_)));
                tabs.extend(logs.iter().cloned());
                if tabs.is_empty() {
                    return Ok(());
                }
                let t = rrng.pick(&tabs).clone();
                let how = pick_dmg(&mut rrng);
                tr(format!("v5 damage {t} {how:?}"));
                damage(&mut fs, &t, how, &mut rrng);
                let kinds = |fs: &Fs| -> String {
                    let c = |p: fn(&FileId) -> bool| fs.files.values().filter(|f| p(&f.id)).count();
                    format!(
                        "logs {} tables {} manifests {} current {}",
                        c(|f| matches!(f, FileId::Log(_))),
                        c(|f| matches!(f, FileId::Table(_))),
                        c(|f| matches!(f, FileId::Descriptor(_))),
                        c(|f| matches!(f, FileId::Current))
                    )
                };
                let before = kinds(&fs);
                let nothing_left = !fs.files.values().any(|f| {
                    matches!(
                        f.id,
                        FileId::Log(_) | FileId::Table(_) | FileId::Descriptor(_) | FileId::Current
                    )
                });
                let mut budget = None;
                match drive_repair(&mut fs, &mut rrng, &opts, &mut budget) {
                    Some(Ok(())) => {}
                    Some(Err(e)) if nothing_left && e.kind() == ErrorKind::Io => {
                        life.stat("v5.repair-of-nothing-fails");
                        return Ok(());
                    }
                    Some(Err(e)) => {
                        let after = kinds(&fs);
                        let mut b3 = None;
                        let again = match drive_repair(&mut fs, &mut rrng, &opts, &mut b3) {
                            Some(Ok(())) => "second repair ok".to_string(),
                            Some(Err(e)) => format!("second repair fails again: {e}"),
                            None => String::new(),
                        };
                        let (_, rec) = open_scan(fs, &opts, &mut rrng);
                        let reopen = match rec {
                            Ok(v) => format!(
                                "normal open ok with {} keys (model lo state has {})",
                                v.len(),
                                life.states[lo].v.len()
                            ),
                            Err(e) => format!("normal open fails: {e}"),
                        };
                        bad!(
                            "REPAIR-FAILED",
                            "v5 repair after {how:?} of {t}: {e}; before [{before}] after [{after}]; {again}; {reopen}"
                        );
                    }
                    None => unreachable!(),
                }
                let (_, rec) = open_scan(fs, &opts, &mut rrng);
                match rec {
                    Ok(rec) => {
                        for kv in &rec {
                            if !life.ever.contains(&(life.norm(&kv.0), kv.1.clone())) {
                                bad!(
                                    "REPAIR-INVENTED",
                                    "v5 {how:?} of {t}: key {:?} has a never-written value {:?} ",
                                    esc(&kv.0),
                                    String::from_utf8_lossy(&kv.1[..kv.1.len().min(14)])
                                );
                            }
                        }
                        life.stat("v5.table-or-log-damage.ok");
                        Ok(())
                    }
                    Err(e) => bad!("REPAIR-REOPEN-FAIL", "v5 {how:?} of {t}: {e}"),
                }
            }
        }
    }

    fn boot_with(fs: Fs, opts: &Options, rng: &mut Rng, flt: Faults) -> Result<H, Error> {
        let base = Time::ZERO;
        let mut h = H::boot_lazy(fs, opts.clone(), Rng::new(rng.next()), base)?;
        h.flt = flt;
        h.pump();
        Ok(h)
    }

    pub fn prep(seed: u64, force_cache: bool) -> Result<(Life, Fs, M), (String, String)> {
        let mut life = Life::new(seed ^ 0xFA17);
        life.crash_enabled = false;
        if force_cache {
            life.p.opts = life.p.opts.clone().block_cache_capacity(1 << 20);
        }
        let n = life.rng.range(2, 4);
        for _ in 0..n {
            life.cycle()?;
        }
        let opts = life.p.opts.clone();
        let mut rng = Rng::new(life.rng.next());
        let fs = std::mem::replace(&mut life.fs, Fs::new());
        let (fs, s) = open_flush_close(fs, &opts, &mut rng);
        match s {
            Ok(s) => Ok((
                life.clone_params(),
                fs,
                M {
                    ck: life.p.ck,
                    v: s,
                },
            )),
            Err(e) => bad!("PREP-REOPEN-FAIL", "{e}"),
        }
    }

    pub fn expect_get(h: &mut H, m: &M, key: &[u8], what: &str) -> Res {
        match get(h, key, None) {
            Some(Ok(v)) if v.as_ref() == m.get(key) => Ok(()),
            Some(Ok(v)) => bad!(
                "FAULT-WRONG-VALUE",
                "{what}: Get({:?}) answered {v:?} want {:?}",
                esc(key),
                m.get(key)
            ),
            Some(Err(_)) | None => {
                FAULT_ERRS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(())
            }
        }
    }

    pub fn full_check(h: &mut H, m: &M, pool: &[Vec<u8>], what: &str) -> Res {
        for k in pool {
            match get(h, k, None) {
                Some(Ok(v)) if v.as_ref() == m.get(k) => {}
                Some(Ok(v)) => bad!(
                    "FAULT-STICKY-WRONG-VALUE",
                    "{what}: after faults stopped Get({:?}) answered {v:?} want {:?}",
                    esc(k),
                    m.get(k)
                ),
                Some(Err(e)) => bad!(
                    "FAULT-STICKY-ERROR",
                    "{what}: after faults stopped Get({:?}) still fails: {e}",
                    esc(k)
                ),
                None => bad!("FAULT-UNANSWERED", "{what}"),
            }
        }
        match scan(h, None, 4) {
            Some(Ok(v)) if v == m.v => Ok(()),
            Some(Ok(v)) => bad!(
                "FAULT-STICKY-WRONG-SCAN",
                "{what}: after faults stopped scan has {} entries want {}",
                v.len(),
                m.v.len()
            ),
            Some(Err(e)) => bad!(
                "FAULT-STICKY-ERROR",
                "{what}: after faults stopped scan fails: {e}"
            ),
            None => bad!("FAULT-UNANSWERED", "{what} scan"),
        }
    }

    pub fn scen_faults(seed: u64) -> (Res, BTreeMap<String, u64>) {
        let mut stats = BTreeMap::new();
        let r = faults_inner(seed, &mut stats);
        (r, stats)
    }

    fn faults_inner(seed: u64, stats: &mut BTreeMap<String, u64>) -> Res {
        let (mut life, fs, m) = prep(seed, true)?;
        let opts = life.p.opts.clone();
        let pool = life.pool.clone();
        let mut rng = Rng::new(seed ^ 0xF00D);
        let variant = rng.below(100);
        let mut bump = |k: &str| *stats.entry(k.to_string()).or_insert(0) += 1;
        match variant {
            0..=19 | 20..=34 => {
                let long = variant >= 20;
                let mut h = match boot_with(fs, &opts, &mut rng, Faults::default()) {
                    Ok(h) => h,
                    Err(e) => bad!("OPEN-REJECTED", "{e}"),
                };
                if !matches!(h.ready.take(), Some(Ok(()))) {
                    bad!("REOPEN-FAIL", "clean image does not reopen");
                }
                if long {
                    h.flt.long = 400
                } else {
                    h.flt.short = 400
                }
                let mut wrong = 0;
                for _ in 0..3 {
                    for k in &pool {
                        expect_get(&mut h, &m, k, if long { "long-read" } else { "short-read" })?;
                    }
                    match scan(&mut h, None, 3) {
                        Some(Ok(v)) if v != m.v => wrong += 1,
                        _ => {}
                    }
                }
                if wrong > 0 {
                    bad!(
                        "FAULT-WRONG-SCAN",
                        "{} scans under {} reads returned a different state without an error",
                        wrong,
                        if long { "long" } else { "short" }
                    );
                }
                h.flt = Faults::default();
                full_check(
                    &mut h,
                    &m,
                    &pool,
                    if long { "long-read" } else { "short-read" },
                )?;
                h.check()?;
                bump(if long {
                    "long-read.ok"
                } else {
                    "short-read.ok"
                });
                Ok(())
            }
            35..=49 => {
                let long = rng.chance(500);
                let mut flt = Faults::default();
                if long {
                    flt.readall_long = 500
                } else {
                    flt.readall_short = 500
                }
                let fs2 = clone_fs(&fs);
                match boot_with(fs2, &opts, &mut rng, flt) {
                    Ok(mut h) => match h.ready.take() {
                        Some(Ok(())) => {
                            let rec = scan(&mut h, None, 5);
                            if let Some(Ok(rec)) = rec {
                                if long && rec != m.v {
                                    bad!(
                                        "READALL-LONG-WRONG-STATE",
                                        "open with trailing bytes on a ReadAll succeeded with a different state: {}",
                                        state_diff(&m, &rec)
                                    );
                                }
                                for (k, v) in &rec {
                                    if !life.ever.contains(&(life.norm(k), v.clone())) {
                                        bad!("READALL-FAULT-INVENTED", "{:?}", esc(k));
                                    }
                                }
                                bump(if long {
                                    "readall-long.open-ok"
                                } else {
                                    "readall-short.open-ok"
                                });
                                if !long && rec != m.v {
                                    bump("readall-short.open-ok-but-state-differs(silent-loss)");
                                }
                            }
                        }
                        Some(Err(_)) => bump(if long {
                            "readall-long.open-err"
                        } else {
                            "readall-short.open-err"
                        }),
                        None => bad!("OPEN-STALL", "readall fault"),
                    },
                    Err(e) => bad!("OPEN-REJECTED", "{e}"),
                }
                let (_, rec) = open_scan(fs, &opts, &mut rng);
                match rec {
                    Ok(rec) if rec == m.v => Ok(()),
                    other => bad!(
                        "FAULT-LEFT-DAMAGE",
                        "open attempted under ReadAll faults, then a clean open gives {:?}",
                        other.map(|v| v.len())
                    ),
                }
            }
            50..=74 => {
                let mut fs = fs;
                let which = rng.below(6);
                let mut flt = Faults::default();
                let big = u64::MAX;
                match which {
                    0 => {
                        flt.list_extra = vec![
                            FileId::Table(leveldb::FileNum::new(999_999).unwrap()),
                            FileId::Log(leveldb::FileNum::new(999_998).unwrap()),
                        ]
                    }
                    1 => {
                        flt.list_extra =
                            vec![FileId::Descriptor(leveldb::FileNum::new(big).unwrap())]
                    }
                    2 => {
                        flt.list_extra = vec![
                            FileId::Temp(leveldb::FileNum::new(7).unwrap()),
                            FileId::InfoLog,
                            FileId::Lock,
                            FileId::Current,
                        ]
                    }
                    3 => {
                        for f in [
                            FileId::Table(leveldb::FileNum::new(big).unwrap()),
                            FileId::Temp(leveldb::FileNum::new(big).unwrap()),
                        ] {
                            fs.files.insert(
                                fname(f),
                                FileData {
                                    id: f,
                                    data: vec![1, 2, 3],
                                    synced: 3,
                                },
                            );
                        }
                    }
                    4 => {
                        let f = FileId::Log(leveldb::FileNum::new(big).unwrap());
                        fs.files.insert(
                            fname(f),
                            FileData {
                                id: f,
                                data: Vec::new(),
                                synced: 0,
                            },
                        );
                    }
                    _ => {
                        let f = FileId::Descriptor(leveldb::FileNum::new(big - 1).unwrap());
                        fs.files.insert(
                            fname(f),
                            FileData {
                                id: f,
                                data: vec![0; 40],
                                synced: 40,
                            },
                        );
                    }
                }
                let what = format!("list-variant-{which}");
                let fs2 = clone_fs(&fs);
                let mut h = match boot_with(fs2, &opts, &mut rng, flt.clone()) {
                    Ok(h) => h,
                    Err(e) => bad!("OPEN-REJECTED", "{e}"),
                };
                match h.ready.take() {
                    Some(Ok(())) => {
                        full_check(&mut h, &m, &pool, &what)?;
                        let mut b = WriteBatch::new();
                        b.put(b"post-open", b"x");
                        match h.call(Request::Write {
                            batch: b,
                            sync: true,
                        }) {
                            Some(Ok(Response::Written)) => {}
                            other => bad!(
                                "LIST-STRAY-WRITE-FAILS",
                                "{what}: write after open with stray names: {other:?}"
                            ),
                        }
                        match h.call(Request::Flush) {
                            Some(Ok(Response::Flushed)) => {}
                            other => bad!(
                                "LIST-STRAY-FLUSH-FAILS",
                                "{what}: flush after open with stray names: {other:?}"
                            ),
                        }
                        h.check()?;
                        bump(&format!("{what}.open-ok"));
                    }
                    Some(Err(e)) => bump(&format!("{what}.open-err({:?})", e.kind())),
                    None => bad!("OPEN-STALL", "{what}"),
                }
                Ok(())
            }
            _ => {
                let transient_open = rng.chance(500);
                if transient_open {
                    let mut flt = Faults::default();
                    flt.open_fail = rng.range(1, 6);
                    flt.open_fail_append = true;
                    let fs2 = clone_fs(&fs);
                    match boot_with(fs2, &opts, &mut rng, flt) {
                        Ok(mut h) => match h.ready.take() {
                            Some(Ok(())) => {
                                full_check(&mut h, &m, &pool, "open-emfile-during-open")?;
                                bump("emfile-open.open-ok");
                            }
                            Some(Err(_)) => bump("emfile-open.open-err"),
                            None => bad!("OPEN-STALL", "emfile during open"),
                        },
                        Err(e) => bad!("OPEN-REJECTED", "{e}"),
                    }
                    let (_, rec) = open_scan(fs, &opts, &mut rng);
                    return match rec {
                        Ok(rec) if rec == m.v => Ok(()),
                        other => bad!(
                            "FAULT-LEFT-DAMAGE",
                            "after an open failed with EMFILE, a clean open gives {:?}",
                            other.map(|v| v.len())
                        ),
                    };
                }
                let mut h = match boot_with(fs, &opts, &mut rng, Faults::default()) {
                    Ok(h) => h,
                    Err(e) => bad!("OPEN-REJECTED", "{e}"),
                };
                if !matches!(h.ready.take(), Some(Ok(()))) {
                    bad!("REOPEN-FAIL", "clean image does not reopen");
                }
                h.flt.open_fail = rng.range(1, 8);
                let mut errs = 0;
                for k in &pool {
                    match get(&mut h, k, None) {
                        Some(Ok(v)) if v.as_ref() == m.get(k) => {}
                        Some(Ok(v)) => bad!(
                            "FAULT-WRONG-VALUE",
                            "emfile: Get({:?}) answered {v:?} want {:?}",
                            esc(k),
                            m.get(k)
                        ),
                        Some(Err(_)) => errs += 1,
                        None => bad!("FAULT-UNANSWERED", "emfile get"),
                    }
                }
                let _ = scan(&mut h, None, 3);
                h.flt = Faults::default();
                full_check(&mut h, &m, &pool, "emfile-transient")?;
                let mut b = WriteBatch::new();
                b.put(b"post-emfile", b"x");
                match h.call(Request::Write {
                    batch: b,
                    sync: false,
                }) {
                    Some(Ok(Response::Written)) => {}
                    other => bad!("FAULT-WRITE-AFTER-EMFILE", "{other:?}"),
                }
                h.check()?;
                bump(if errs > 0 {
                    "emfile-get.errors-seen-then-recovered"
                } else {
                    "emfile-get.no-error-seen"
                });
                life.stat("unused");
                Ok(())
            }
        }
    }

    pub fn scen_multi(seed: u64) -> (Res, BTreeMap<String, u64>) {
        let mut stats = BTreeMap::new();
        let r = multi_inner(seed, &mut stats);
        (r, stats)
    }

    fn multi_inner(seed: u64, stats: &mut BTreeMap<String, u64>) -> Res {
        let (life, fs, m) = prep(seed, false)?;
        let opts = life.p.opts.clone();
        let pool = life.pool.clone();
        let mut rng = Rng::new(seed ^ 0x3333);
        let mut bump = |k: &str| *stats.entry(k.to_string()).or_insert(0) += 1;
        if rng.chance(120) {
            let other = if life.p.ck == CK::Bytewise {
                CK::Reverse
            } else {
                CK::Bytewise
            };
            let wrong = with_cmp(opts.clone(), other);
            let wrong = if other == CK::Bytewise {
                wrong.comparator(leveldb::DefaultCmp)
            } else {
                wrong
            };
            let mut h = match boot_with(fs, &wrong, &mut rng, Faults::default()) {
                Ok(h) => h,
                Err(e) => bad!("OPEN-REJECTED", "{e}"),
            };
            return match h.ready.take() {
                Some(Err(e)) if e.kind() == ErrorKind::InvalidArgument => {
                    bump("cmp-mismatch.rejected");
                    Ok(())
                }
                Some(Err(e)) => bad!("CMP-MISMATCH-WRONG-ERROR", "{:?}: {e}", e.kind()),
                Some(Ok(())) => bad!(
                    "CMP-MISMATCH-ACCEPTED",
                    "database written with {:?} opened with {:?}",
                    life.p.ck,
                    other
                ),
                None => bad!("OPEN-STALL", "cmp mismatch"),
            };
        }
        if rng.chance(450) {
            let mut a = match boot_with(fs, &opts, &mut rng, Faults::default()) {
                Ok(h) => h,
                Err(e) => bad!("OPEN-REJECTED", "{e}"),
            };
            if !matches!(a.ready.take(), Some(Ok(()))) {
                bad!("REOPEN-FAIL", "multi: first engine");
            }
            let mut b_opts = opts.clone();
            if rng.chance(500) {
                b_opts = b_opts.lock_retry(Duration::from_millis(5));
            }
            let fs_a = std::mem::replace(&mut a.fs, Fs::new());
            let mut b = match boot_with(fs_a, &b_opts, &mut rng, Faults::default()) {
                Ok(h) => h,
                Err(e) => bad!("OPEN-REJECTED", "{e}"),
            };
            b.tracing = false;
            match b.ready.take() {
                Some(Ok(())) => bad!(
                    "SECOND-ENGINE-GOT-LOCK",
                    "a second engine opened the same database while the first holds the lock"
                ),
                Some(Err(e)) => {
                    if e.kind() != ErrorKind::Locked {
                        bad!("SECOND-ENGINE-WRONG-ERROR", "kind {:?}: {e}", e.kind());
                    }
                    bump("multi.second-open-locked");
                }
                None => bump("multi.second-open-retrying"),
            }
            a.fs = std::mem::replace(&mut b.fs, Fs::new());
            if let Some((c, mm)) = a.fs.notes.first().cloned() {
                bad!(c, "second engine touched files while locked out: {mm}");
            }
            let mut mm = m.clone();
            for i in 0..rng.range(1, 8) {
                let k = rng.pick(&pool).clone();
                let v = format!("multi{i}").into_bytes();
                let mut wb = WriteBatch::new();
                wb.put(&k, &v);
                mm.apply(&vec![(k, Some(v))]);
                match a.call(Request::Write {
                    batch: wb,
                    sync: rng.chance(500),
                }) {
                    Some(Ok(Response::Written)) => {}
                    other => bad!("MULTI-WRITE-FAILED", "{other:?}"),
                }
            }
            full_check(
                &mut a,
                &mm,
                &pool,
                "first engine after second failed to open",
            )?;
            let mut last = a.call(Request::Close {
                flush: rng.chance(500),
            });
            if !matches!(last, Some(Ok(Response::Closed))) {
                bad!("CLOSE-FAILED", "{last:?}");
            }
            last = None;
            let _ = last;
            if a.fs.locked || !a.fs.handles.is_empty() {
                bad!(
                    "CLOSE-LEAK",
                    "after Closed: locked={} handles={:?}",
                    a.fs.locked,
                    a.fs.handles.keys().collect::<Vec<_>>()
                );
            }
            let fs_b = std::mem::replace(&mut a.fs, Fs::new());
            b.fs = fs_b;
            b.pump();
            for _ in 0..3 {
                if b.ready.is_some() {
                    break;
                }
                b.vt += Duration::from_millis(10);
                b.feed(Input::Tick);
                b.pump();
            }
            match b.ready.take() {
                Some(Ok(())) => {
                    bump("multi.second-got-lock-after-close");
                    full_check(&mut b, &mm, &pool, "second engine after first closed")?;
                }
                Some(Err(_)) => bump("multi.second-failed-permanently"),
                None => bump("multi.second-still-waiting"),
            }
            let (_, rec) = {
                let fs_c = std::mem::replace(&mut b.fs, Fs::new());
                b.crashed = true;
                open_scan(fs_c, &opts, &mut rng)
            };
            return match rec {
                Ok(rec) if rec == mm.v => Ok(()),
                other => bad!(
                    "MULTI-STATE",
                    "after both engines, clean open gives {:?} want {} keys",
                    other.map(|v| v.len()),
                    mm.v.len()
                ),
            };
        }
        close_race(life, fs, m, &opts, &pool, &mut rng, stats)
    }

    fn close_race(
        life: Life,
        fs: Fs,
        m: M,
        opts: &Options,
        pool: &[Vec<u8>],
        rng: &mut Rng,
        stats: &mut BTreeMap<String, u64>,
    ) -> Res {
        let mut h = match boot_with(fs, opts, rng, Faults::default()) {
            Ok(h) => h,
            Err(e) => bad!("OPEN-REJECTED", "{e}"),
        };
        if !matches!(h.ready.take(), Some(Ok(()))) {
            bad!("REOPEN-FAIL", "close race: image does not reopen");
        }
        let ck = life.p.ck;
        let mut iters = Vec::new();
        let mut snaps = Vec::new();
        for _ in 0..rng.range(1, 3) {
            if let Some(Ok(Response::Iterator(id))) = h.call(Request::NewIterator {
                snapshot: None,
                bounds: Bounds::all(),
                options: rd(),
            }) {
                iters.push(id);
            }
            if let Some(Ok(Response::Snapshot(s))) = h.call(Request::GetSnapshot { options: rd() })
            {
                snaps.push(s);
            }
        }
        let mut reqs: Vec<(Request, &'static str)> = Vec::new();
        let mut wr = 0u64;
        let mut expect = m.clone();
        let mut write_ops: Vec<(usize, Ops)> = Vec::new();
        let n = rng.range(4, 14);
        for _ in 0..n {
            let r = match rng.below(100) {
                0..=19 => (
                    Request::Get {
                        key: rng.pick(pool).clone(),
                        snapshot: if !snaps.is_empty() && rng.chance(500) {
                            Some(*rng.pick(&snaps))
                        } else {
                            None
                        },
                        options: rd(),
                    },
                    "get",
                ),
                20..=34 if !iters.is_empty() => (
                    Request::Iter {
                        id: *rng.pick(&iters),
                        step: IterStep::Next {
                            max_entries: rng.range(1, 5),
                            max_bytes: usize::MAX,
                        },
                    },
                    "iter",
                ),
                35..=44 if !iters.is_empty() => {
                    (Request::CloseIterator(*rng.pick(&iters)), "closeiter")
                }
                45..=54 if !snaps.is_empty() => {
                    (Request::ReleaseSnapshot(*rng.pick(&snaps)), "relsnap")
                }
                55..=69 => {
                    wr += 1;
                    let k = rng.pick(pool).clone();
                    let v = format!("race{wr}").into_bytes();
                    let mut wb = WriteBatch::new();
                    wb.put(&k, &v);
                    write_ops.push((reqs.len(), vec![(k, Some(v))]));
                    (
                        Request::Write {
                            batch: wb,
                            sync: rng.chance(400),
                        },
                        "write",
                    )
                }
                70..=76 => (Request::Flush, "flush"),
                77..=81 => (
                    Request::CompactRange {
                        from: None,
                        to: None,
                    },
                    "compact",
                ),
                82..=86 => (Request::WaitIdle, "waitidle"),
                87..=90 => (
                    Request::NewIterator {
                        snapshot: None,
                        bounds: Bounds::all(),
                        options: rd(),
                    },
                    "newiter",
                ),
                91..=94 => (Request::GetSnapshot { options: rd() }, "getsnap"),
                _ => (Request::Property("leveldb.stats".into()), "prop"),
            };
            reqs.push(r);
        }
        let close_at = rng.range(0, reqs.len());
        reqs.insert(
            close_at,
            (
                Request::Close {
                    flush: rng.chance(500),
                },
                "close",
            ),
        );
        for (i, w) in write_ops.iter_mut().enumerate() {
            let _ = i;
            if w.0 >= close_at {
                w.0 += 1;
            }
        }
        let mut ids = Vec::new();
        for (r, label) in reqs {
            let id = h.submit(r);
            ids.push((id, label));
            if rng.chance(500) {
                h.pump_max(rng.below(8));
            }
        }
        h.pump();
        h.check()?;
        let mut acked_writes = 0usize;
        let mut close_answered = false;
        for (id, label) in &ids {
            match h.answers.remove(id) {
                None => {
                    let summary: Vec<String> = ids
                        .iter()
                        .enumerate()
                        .map(|(i, (_, l))| format!("{i}:{l}"))
                        .collect();
                    bad!(
                        "UNANSWERED",
                        "{label} op {id} (close at index {close_at}, closed={}) never answered; submitted {summary:?}",
                        h.engine.is_closed()
                    )
                }
                Some(Ok(Response::Closed)) if *label == "close" => close_answered = true,
                Some(Ok(Response::Closed)) if *label == "closeiter" => {}
                Some(Ok(r)) => {
                    if *label == "write" {
                        acked_writes += 1;
                    }
                    let _ = r;
                }
                Some(Err(_)) => {}
            }
        }
        if !close_answered {
            bad!(
                "CLOSE-NOT-ANSWERED-OK",
                "Close request did not produce Closed"
            );
        }
        if h.fs.locked || !h.fs.handles.is_empty() {
            bad!(
                "CLOSE-LEAK",
                "locked={} handles={:?}",
                h.fs.locked,
                h.fs.handles.keys().collect::<Vec<_>>()
            );
        }
        let late = h.call(Request::Get {
            key: pool[0].clone(),
            snapshot: None,
            options: rd(),
        });
        if matches!(late, Some(Ok(_))) {
            bad!("GET-AFTER-CLOSE-OK", "{late:?}");
        }
        h.check()?;
        let mut expect2 = expect.clone();
        let _ = &mut expect;
        let mut acked_idx = 0usize;
        let mut order: Vec<(usize, Ops)> = write_ops;
        order.sort_by_key(|x| x.0);
        let _ = (&mut acked_idx, ck);
        let fs_after = std::mem::replace(&mut h.fs, Fs::new());
        h.crashed = true;
        let (_, rec) = open_scan(fs_after, opts, rng);
        let rec = match rec {
            Ok(r) => r,
            Err(e) => bad!("CLOSE-RACE-REOPEN-FAIL", "{e}"),
        };
        for (_, ops) in &order {
            expect2.apply(ops);
        }
        let allowed_lo = m.v.clone();
        let mut ok = rec == allowed_lo || rec == expect2.v;
        if !ok {
            let mut cur = m.clone();
            for (_, ops) in &order {
                cur.apply(ops);
                if cur.v == rec {
                    ok = true;
                    break;
                }
            }
        }
        if !ok {
            bad!(
                "CLOSE-RACE-STATE",
                "recovered state is not the base plus a prefix of the {} submitted writes ({} acked): {}",
                order.len(),
                acked_writes,
                state_diff(&expect2, &rec)
            );
        }
        *stats
            .entry(format!(
                "race.close-at-{}",
                if close_at == 0 { "first" } else { "later" }
            ))
            .or_insert(0) += 1;
        Ok(())
    }

    pub fn run_scen(name: &str, f: fn(u64) -> (Res, BTreeMap<String, u64>)) {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::{Arc, Mutex};
        let range = std::env::var("SIM2_SEEDS").unwrap_or_else(|_| "0..200".into());
        let (a, b) = range.split_once("..").unwrap();
        let (a, b): (u64, u64) = (a.parse().unwrap(), b.parse().unwrap());
        let limit: u64 = std::env::var("SIM2_TIME_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(120);
        let threads: usize = std::env::var("SIM2_THREADS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8);
        if let Ok(s) = std::env::var("SIM2_SEED") {
            let seed: u64 = s.parse().unwrap();
            TRACE.with(|t| t.borrow_mut().clear());
            let (r, st) = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(seed))) {
                Ok(x) => x,
                Err(_) => (
                    Err(("PANIC".to_string(), PANIC.with(|p| p.borrow().clone()))),
                    BTreeMap::new(),
                ),
            };
            let tail: usize = std::env::var("SIM_TAIL")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(60);
            TRACE.with(|t| {
                let t = t.borrow();
                for l in t.iter().skip(t.len().saturating_sub(tail)) {
                    eprintln!("{l}");
                }
            });
            eprintln!("{name} seed {seed}: {r:?} stats {st:?}");
            assert!(r.is_ok(), "{name} seed {seed}: {r:?}");
            return;
        }
        let next = Arc::new(AtomicU64::new(a));
        let started = Instant::now();
        type Agg = (u64, Vec<(u64, String, String)>, BTreeMap<String, u64>);
        let agg: Arc<Mutex<Agg>> = Arc::new(Mutex::new((0, Vec::new(), BTreeMap::new())));
        let mut hs = Vec::new();
        for _ in 0..threads {
            let (next, agg) = (next.clone(), agg.clone());
            hs.push(std::thread::spawn(move || {
                install_hook();
                loop {
                    if started.elapsed().as_secs() >= limit {
                        break;
                    }
                    let seed = next.fetch_add(1, Ordering::SeqCst);
                    if seed >= b {
                        break;
                    }
                    PANIC.with(|p| p.borrow_mut().clear());
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(seed)));
                    let (res, st) = match r {
                        Ok(x) => x,
                        Err(_) => (
                            Err(("PANIC".to_string(), PANIC.with(|p| p.borrow().clone()))),
                            BTreeMap::new(),
                        ),
                    };
                    let mut g = agg.lock().unwrap();
                    g.0 += 1;
                    for (k, v) in st {
                        *g.2.entry(k).or_insert(0) += v;
                    }
                    if let Err((c, m)) = res {
                        g.1.push((seed, c, m));
                    }
                }
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
        let g = agg.lock().unwrap();
        eprintln!(
            "SIM2 {name} SUMMARY: runs={} failures={} elapsed={:?} stats={:?} read-faults-injected={} gets-failed-under-fault={}",
            g.0,
            g.1.len(),
            started.elapsed(),
            g.2,
            FAULT_INJECTED.load(std::sync::atomic::Ordering::Relaxed),
            FAULT_ERRS.load(std::sync::atomic::Ordering::Relaxed)
        );
        let mut by: BTreeMap<String, Vec<(u64, String)>> = BTreeMap::new();
        for (s, c, m) in &g.1 {
            by.entry(c.clone()).or_default().push((*s, m.clone()));
        }
        for (c, v) in &by {
            let mut seeds: Vec<u64> = v.iter().map(|x| x.0).collect();
            seeds.sort();
            eprintln!(
                "SIM2 FAIL {c}: {} seeds, first {:?}",
                v.len(),
                &seeds[..seeds.len().min(8)]
            );
            let first = v.iter().min_by_key(|x| x.0).unwrap();
            eprintln!(
                "  seed {} msg: {}",
                first.0,
                first
                    .1
                    .chars()
                    .take(600)
                    .collect::<String>()
                    .replace(char::from(10), " ")
            );
            if std::env::var("SIM2_LIST_ALL").is_ok() {
                for (s, m) in v {
                    eprintln!(
                        "  ALL {c} {s} {}",
                        m.chars()
                            .take(300)
                            .collect::<String>()
                            .replace(char::from(10), " ")
                    );
                }
            }
        }
        assert!(g.1.is_empty(), "{name}: {} failing seeds", g.1.len());
    }
}

#[test]
fn sim2() {
    install_hook();
    let scen = std::env::var("SIM2_SCEN").unwrap_or_else(|_| "all".into());
    let all = scen == "all";
    if all || scen == "cycles" {
        r2::run_scen("cycles", r2::scen_cycles);
    }
    if all || scen == "faults" {
        r2::run_scen("faults", r2::scen_faults);
    }
    if all || scen == "multi" {
        r2::run_scen("multi", r2::scen_multi);
    }
    if all || scen == "repair" {
        r2::run_scen("repair", r2::scen_repair);
    }
}

fn assert_scenario_passes(
    scenario: fn(u64) -> (r2::Res, BTreeMap<String, u64>),
    seed: u64,
    knobs: &[&'static str],
) {
    install_hook();
    PANIC.with(|p| p.borrow_mut().clear());
    let outcome = r2::with_knobs(knobs, || {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scenario(seed).0))
    });
    match outcome {
        Ok(result) => assert!(result.is_ok(), "seed {seed}: {result:?}"),
        Err(_) => panic!(
            "seed {seed} panicked: {}",
            PANIC.with(|p| p.borrow().clone())
        ),
    }
}

#[test]
fn regression_sim5_close_with_flush_answers_flush_before_earlier_writes() {
    let mut cfg = Cfg::from_env();
    cfg.strict_close_order = true;
    let out = run_seed(1_000_115, &cfg);
    assert!(out.viol.is_none(), "{:?}", out.viol);
}

#[test]
fn regression_dur1_new_table_directory_entry_survives_power_loss() {
    assert_scenario_passes(r2::scen_cycles, 1, &[]);
}

#[test]
fn regression_dur2_sync_write_after_log_switch_keeps_earlier_writes() {
    assert_scenario_passes(r2::scen_cycles, 37, &[]);
}

#[test]
fn regression_sim8_repair_without_checksums_aborts_on_damaged_table() {
    assert_scenario_passes(r2::scen_repair, 340, &["SIM2_REPAIR_NO_VERIFY"]);
}

#[test]
fn regression_sim9_repair_without_checksums_invents_values() {
    assert_scenario_passes(r2::scen_repair, 385, &["SIM2_REPAIR_NO_VERIFY"]);
}

#[test]
fn regression_sim9_repair_without_checksums_leaves_unscannable_table() {
    assert_scenario_passes(r2::scen_repair, 1095, &["SIM2_REPAIR_NO_VERIFY"]);
}

#[test]
fn regression_sim10_repair_without_checksums_panics_in_block_builder() {
    assert_scenario_passes(r2::scen_repair, 326_280, &["SIM2_REPAIR_NO_VERIFY"]);
}

fn half_open(lower: &Option<Vec<u8>>, upper: &Option<Vec<u8>>) -> Bounds {
    use std::ops::Bound;
    Bounds::range((
        lower.clone().map_or(Bound::Unbounded, Bound::Included),
        upper.clone().map_or(Bound::Unbounded, Bound::Excluded),
    ))
}
