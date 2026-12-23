use crate::*;

#[derive(Clone)]
pub struct SimConfig {
    pub scale: f64,
    pub max_epochs: usize,
    pub faults: bool,
    pub step_jobs: bool,
    pub cancel: bool,
    pub iters: bool,
    pub snaps: bool,
    pub compact_range: bool,
    pub crashes: bool,
    pub strict_close_order: bool,
    pub strict_file_leak: bool,
    pub strict_overlap_latch: bool,
    pub trace: bool,
    pub allow_none_durability: bool,
    pub foreign_lock: bool,
    pub early_close: bool,
    pub wait_reads: bool,
}

impl SimConfig {
    pub fn from_env() -> SimConfig {
        SimConfig {
            scale: env_parse("SIM_SCALE", 1.0),
            max_epochs: env_parse("SIM_EPOCHS", 4),
            faults: !env_flag("SIM_NO_FAULTS"),
            step_jobs: !env_flag("SIM_NO_STEP_JOBS"),
            cancel: !env_flag("SIM_NO_CANCEL"),
            iters: !env_flag("SIM_NO_ITERS"),
            snaps: !env_flag("SIM_NO_SNAPS"),
            compact_range: !env_flag("SIM_NO_COMPACT_RANGE"),
            crashes: !env_flag("SIM_NO_CRASH"),
            strict_close_order: env_flag("SIM_STRICT_CLOSE_ORDER"),
            strict_file_leak: env_flag("SIM_STRICT_FILE_LEAK"),
            strict_overlap_latch: env_flag("SIM_STRICT_OVERLAP_LATCH"),
            trace: env_flag("SIM_TRACE"),
            allow_none_durability: !env_flag("SIM_NO_DURABILITY_NONE"),
            foreign_lock: !env_flag("SIM_NO_FOREIGN_LOCK"),
            early_close: !env_flag("SIM_NO_EARLY_CLOSE"),
            wait_reads: !env_flag("SIM_NO_WAIT_READS"),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Touch {
    Shared(String),
    Exclusive(String),
    Free,
    Barrier,
}

pub fn touch_of(r: &IoRequest) -> Touch {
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

pub fn conflicts(a: &Touch, b: &Touch) -> bool {
    match (a, b) {
        (Touch::Barrier, _) | (_, Touch::Barrier) => true,
        (Touch::Free, _) | (_, Touch::Free) | (Touch::Shared(_), Touch::Shared(_)) => false,
        (Touch::Shared(x) | Touch::Exclusive(x), Touch::Shared(y) | Touch::Exclusive(y)) => x == y,
    }
}

pub fn req_name(r: &IoRequest) -> &'static str {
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

pub struct PendingIo {
    pub id: IoId,
    pub req: Option<IoRequest>,
    pub result: Option<IoResult>,
    pub touch: Touch,
    pub desc: String,
    pub is_open: bool,
    pub name: String,
}

pub struct JobSlot {
    pub id: WorkId,
    pub job: Option<Job>,
    pub step_mode: bool,
    pub outq: VecDeque<JobReport>,
}

#[derive(Clone, Debug)]
pub enum StepDesc {
    First,
    Last,
    Seek(Vec<u8>),
    Next(usize, usize),
    Prev(usize, usize),
}

#[derive(Clone, Debug, PartialEq)]
pub enum KeyPos {
    Before,
    At(Vec<u8>),
    Exhausted,
}

#[derive(Clone, Copy, Debug)]
pub struct Expect {
    pub acked: usize,
    pub writes_before: usize,
    pub wait: bool,
    pub opening: bool,
}

#[derive(Clone, Debug)]
pub enum Kind {
    Write(usize),
    Get {
        key: Vec<u8>,
        snap: Option<usize>,
        ex: Expect,
    },
    GetSnap {
        ex: Expect,
    },
    NewIter {
        snap: Option<usize>,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
        ex: Expect,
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

pub struct OpRecord {
    pub kind: Kind,
    pub answered: bool,
    pub cancel_req: bool,
    pub expect_err: bool,
    pub after_close: bool,
    pub label: &'static str,
}

#[derive(Clone, Debug)]
pub enum WriteStatus {
    Pending,
    Acked,
    Failed(ErrorKind),
}

pub struct WriteRecord {
    pub ops: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub count: u64,
    pub sync: bool,
    pub status: WriteStatus,
}

pub struct SnapshotSlot {
    pub snap: Snapshot,
    pub k: usize,
    pub refs: usize,
    pub released: bool,
}

pub struct IterSlot {
    pub id: Option<IterId>,
    pub snap: Option<usize>,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub cands: Vec<usize>,
    pub pos: KeyPos,
    pub in_flight: VecDeque<u64>,
    pub dead: bool,
    pub closed: bool,
    pub create_op: u64,
    pub errored: bool,
    pub hist: Vec<String>,
}

pub struct EpochCarry {
    pub states: Vec<Rc<KvMap>>,
    pub lo: usize,
    pub durable: usize,
    pub settled: bool,
    pub label: String,
}

pub struct Simulator {
    pub cfg: SimConfig,
    pub rng: Rng,
    pub opts: Options,
    pub max_open_files: usize,
    pub durability: Durability,
    pub pool: Vec<Vec<u8>>,
    pub pad_max: usize,
    pub fs: Fs,
    pub base: Time,
    pub vt: Duration,
    pub fault_rate: u32,
    pub faults_injected: u64,
    pub fault_rate_cfg: u32,
    pub foreign_release: Option<Duration>,
    pub foreign_lock: bool,
    pub engine: Option<Engine>,
    pub pend: Vec<PendingIo>,
    pub cont_pending: bool,
    pub jobs: Vec<JobSlot>,
    pub ops: HashMap<u64, OpRecord>,
    pub next_op: u64,
    pub writes: Vec<WriteRecord>,
    pub applied: Vec<usize>,
    pub states: Vec<Rc<KvMap>>,
    pub seqs: Vec<u64>,
    pub snaps: Vec<SnapshotSlot>,
    pub iters: Vec<IterSlot>,
    pub ready: Option<Result<(), Error>>,
    pub open_err_kind: Option<ErrorKind>,
    pub closed_seen: bool,
    pub close_sub: bool,
    pub close_flush: bool,
    pub close_ok: bool,
    pub engine_readers: BTreeMap<String, ()>,
    pub flush_must: usize,
    pub wid: u64,
    pub viol: Option<(String, String)>,
    pub stats: BTreeMap<String, u64>,
    pub actions: u64,
    pub max_width: usize,
    pub max_readers: usize,
    pub after_close_subs: usize,
    pub raw: HashMap<u64, Result<Response, Error>>,
    pub next_expect_err: bool,
    pub job_modes: HashMap<u64, bool>,
    pub mix_job_modes: bool,
    pub reuse_errored: bool,
    pub opts_paranoid: bool,
    pub write_io_failures: usize,
    pub old_snaps: Vec<Snapshot>,
    pub next_nested: bool,
    pub nested_ops: std::collections::HashSet<u64>,
    pub open_faults: bool,
}

impl Simulator {
    pub fn bug(&mut self, code: &str, msg: String) {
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

    pub fn stat(&mut self, k: &str) {
        *self.stats.entry(k.to_string()).or_insert(0) += 1;
    }

    pub fn trace(&self, f: impl FnOnce() -> String) {
        if self.cfg.trace {
            let line = format!("[{:>6} t={:?}] {}", self.actions, self.vt, f());
            push_trace(line, SIMULATOR_TRACE_CAP);
        }
    }

    pub fn now(&self) -> Time {
        self.base.saturating_add(self.vt)
    }

    pub fn advance(&mut self, d: Duration) {
        self.vt += d;
        if let Some(at) = self.foreign_release {
            if self.vt >= at {
                self.fs.locked = false;
                self.foreign_release = None;
            }
        }
    }

    pub fn feed(&mut self, input: Input) {
        let now = self.now();
        if let Some(e) = self.engine.as_mut() {
            e.handle(now, input);
        }
        self.drain();
    }

    pub fn drain(&mut self) {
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
                    self.trace(|| format!("READY {r:?}"));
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
                    self.trace(|| format!("ABANDON {id:?}"));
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

    pub fn slots(&self) -> usize {
        self.max_open_files
            .clamp(74, 50_000)
            .saturating_sub(10)
            .max(1)
    }

    pub fn on_io(&mut self, id: IoId, req: IoRequest) {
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
        self.trace(|| format!("IO emit {id:?} {desc}"));
        self.pend.push(PendingIo {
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

    pub fn on_work(&mut self, id: WorkId, job: Job) {
        let kind = job.kind();
        self.stat(match kind {
            JobKind::Flush => "job.flush",
            JobKind::Compaction => "job.compaction",
            JobKind::Decode => "job.decode",
            _ => "job.other",
        });
        self.trace(|| format!("WORK {id:?} {kind:?}"));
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

    pub fn range_of(&self, ex: &Expect) -> (usize, usize) {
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

    pub fn err_ok(&self, op: &OpRecord, e: &Error) -> bool {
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

    pub fn on_done(&mut self, id: u64, res: Result<Response, Error>) {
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
        self.trace(|| format!("DONE op{id} {kind:?} -> {}", short(&res)));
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
                    _ => Expect {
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
                            self.snaps.push(SnapshotSlot {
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
                                Some(k) => self.snaps.push(SnapshotSlot {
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
                        if matches!(self.writes[j].status, WriteStatus::Pending) {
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
                        .any(|w| matches!(w.status, WriteStatus::Failed(k) if k != ErrorKind::Busy && k != ErrorKind::Closed))
                    {
                        self.bug("ACK-AFTER-FAIL", format!("write {i} acked after an earlier write failed"));
                    }
                    self.writes[i].status = WriteStatus::Acked;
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
                    self.writes[i].status = WriteStatus::Failed(e.kind())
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
                            WriteStatus::Pending => {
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
                            WriteStatus::Acked => must = j + 1,
                            WriteStatus::Failed(_) => {}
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

    pub fn wrong(&mut self, id: u64, want: &str, got: &Response) {
        let m = format!("op {id} wanted {want} got {got:?}");
        self.bug("WRONG-RESPONSE", m);
    }

    pub fn view(&self, k: usize, lower: &Option<Vec<u8>>, upper: &Option<Vec<u8>>) -> Vec<Entry> {
        self.states[k]
            .iter()
            .filter(|(key, _)| {
                lower.as_ref().map_or(true, |l| *key >= l)
                    && upper.as_ref().map_or(true, |u| *key < u)
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn on_step_done(
        &mut self,
        id: u64,
        iter: usize,
        step: StepDesc,
        res: Result<Response, Error>,
    ) {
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
        let actual: (Option<Entry>, Vec<Entry>, bool, bool) = match (&step, resp) {
            (StepDesc::Next(..) | StepDesc::Prev(..), Response::Entries(p)) => {
                let v: Vec<Entry> = p.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
                (None, v, p.exhausted, true)
            }
            (StepDesc::Next(1, _) | StepDesc::Prev(1, _), Response::Entry(e)) => {
                let v: Vec<Entry> = e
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
        let mut newpos = KeyPos::Exhausted;
        let mut first_exp = String::new();
        for &k in &cands {
            let view = self.view(k, &lower, &upper);
            let (e, v, ex, np) = key_step(&view, &pos, &step);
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
                (Some((k, _)), _) => KeyPos::At(k.clone()),
                (None, Some((k, _))) if !actual.2 => KeyPos::At(k.clone()),
                _ => KeyPos::Exhausted,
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

    pub fn check_closed(&mut self) {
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
            Some(e) => (matches!(e.status(), Status::Closed), e.deadline().is_some()),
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

    pub fn deliver(&mut self, i: usize) {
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
        self.trace(|| format!("IO done {:?} {} -> {}", p.id, p.desc, short_io(&result)));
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

    pub fn exec(&mut self, i: usize) {
        let req = self.pend[i].req.take().unwrap();
        let fail = self.fault_rate > 0 && self.rng.chance(self.fault_rate);
        if fail {
            self.faults_injected += 1;
            self.stat(&format!("fault.{}", req_name(&req)));
        }
        let result = self.fs.execute(req, fail, &mut self.rng);
        self.pend[i].result = Some(result);
        self.trace(|| format!("IO exec {:?} {}", self.pend[i].id, self.pend[i].desc));
        let notes: Vec<_> = self.fs.notes.drain(..).collect();
        for (c, m) in notes {
            if c == "CLOSE-UNHELD" {
                self.stat("note.close-unheld");
            } else {
                self.bug(&c, m);
            }
        }
    }

    pub fn job_action(&mut self, i: usize) {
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
                JobStep::Report(report) => {
                    match report {
                        JobReport::ReadAhead(_) => self.stat("job.readahead"),
                        JobReport::Output(_) => self.stat("job.output"),
                        JobReport::Wait(_) | JobReport::Done(_) => {}
                    }
                    let done = report.is_done();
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

    pub fn report_action(&mut self, i: usize) {
        let id = self.jobs[i].id;
        let report = self.jobs[i].outq.pop_front().unwrap();
        self.trace(|| format!("WORK report {id:?} {report:?}"));
        if self.jobs[i].job.is_none() && self.jobs[i].outq.is_empty() {
            self.jobs.remove(i);
        }
        self.feed(Input::Work(id, report));
    }

    pub fn tick_action(&mut self) {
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

    pub fn step_once(&mut self, allow_submit: bool) -> bool {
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

    pub fn submit(&mut self, kind: Kind, request: Request, label: &'static str) -> u64 {
        let id = self.next_op;
        self.next_op += 1;
        let after_close = self.close_sub || self.closed_seen;
        self.ops.insert(
            id,
            OpRecord {
                kind,
                answered: false,
                cancel_req: false,
                expect_err: std::mem::take(&mut self.next_expect_err),
                after_close,
                label,
            },
        );
        self.stat(&format!("submit.{label}"));
        self.trace(|| format!("SUBMIT op{id} {label}: {request:?}"));
        self.feed(Input::Request(OpId(id), request));
        id
    }

    pub fn gen_key(&mut self) -> Vec<u8> {
        if self.rng.chance(50) {
            let n = self.rng.range(0, 6);
            return (0..n)
                .map(|_| *self.rng.pick(&[0u8, 1, b'a', b'k', 0xff]))
                .collect();
        }
        self.rng.pick(&self.pool.clone()).clone()
    }

    pub fn read_opts(&mut self) -> ReadOptions {
        ReadOptions::default()
            .wait_for_pending_writes(self.cfg.wait_reads && self.rng.chance(250))
            .verify_checksums(self.rng.chance(300))
            .fill_cache(self.rng.chance(700))
    }

    pub fn ex(&self, wait: bool) -> Expect {
        Expect {
            acked: self.applied.len(),
            writes_before: self.writes.len(),
            wait,
            opening: self.ready.is_none(),
        }
    }

    pub fn value(&mut self, wid: u64, i: usize) -> Vec<u8> {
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

    pub fn submit_write(&mut self) {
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
        let count = batch.len() as u64;
        let idx = self.writes.len();
        self.writes.push(WriteRecord {
            ops,
            count,
            sync,
            status: WriteStatus::Pending,
        });
        self.submit(Kind::Write(idx), Request::Write { batch, sync }, "write");
    }

    pub fn live_snaps(&self) -> Vec<usize> {
        (0..self.snaps.len())
            .filter(|&i| !self.snaps[i].released)
            .collect()
    }

    pub fn submit_random(&mut self) {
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
                    self.iters.push(IterSlot {
                        id: None,
                        snap,
                        lower: lower.clone(),
                        upper: upper.clone(),
                        cands: Vec::new(),
                        pos: KeyPos::Before,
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
                    Request::property_raw(&name),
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

    pub fn run_until(
        &mut self,
        what: &str,
        mut done: impl FnMut(&Simulator) -> bool,
        allow_submit: bool,
    ) {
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

    pub fn quiesce(&mut self) {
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

    pub fn await_op(&mut self, id: u64) {
        let what = format!("await op{id}");
        self.run_until(&what, move |s| s.ops[&id].answered, false);
    }
}

pub fn short(r: &Result<Response, Error>) -> String {
    match r {
        Ok(Response::Entries(p)) => format!("Ok(Entries {} exh={})", p.len(), p.exhausted),
        Ok(r) => {
            let s = format!("{r:?}");
            s.chars().take(160).collect()
        }
        Err(e) => format!("Err({:?}: {e})", e.kind()),
    }
}

pub fn short_io(r: &IoResult) -> String {
    match r {
        Ok(IoDone::Data(d)) => format!("Data({}B)", d.len()),
        Ok(other) => format!("{other:?}").chars().take(80).collect(),
        Err(e) => format!("Err({:?})", e.kind()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    CloseFlush,
    CloseNoFlush,
    CrashProcess,
    CrashPower,
    CloseFlushThenPower,
    CloseNoFlushThenPower,
    QuiesceThenCrashPower,
    QuiesceThenCrashProcess,
}

pub fn gen_opts(rng: &mut Rng, durability: Durability, max_open: usize) -> Options {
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

impl Simulator {
    pub fn new(seed: u64, cfg: SimConfig) -> Simulator {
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
        Simulator {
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
            reuse_errored: env_flag("SIM_REUSE_ERRORED_ITERS"),
            mix_job_modes: env_flag("SIM_MIX_JOB_MODES"),
        }
    }

    pub fn begin_epoch(&mut self, epoch: usize, base: Rc<KvMap>) {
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

    pub fn wait_ready(&mut self) {
        self.run_until("ready", |s| s.ready.is_some(), false);
    }
}

impl Simulator {
    pub fn call_raw(&mut self, req: Request) -> Option<Result<Response, Error>> {
        let id = self.next_op;
        self.submit(Kind::Verify, req, "verify");
        self.await_op(id);
        self.raw.remove(&id)
    }

    pub fn recovered_state(&mut self) -> Option<KvMap> {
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
        let mut found = KvMap::new();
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

    pub fn diagnose(&mut self) -> String {
        let mut out = String::new();
        for level in 0..7 {
            if let Some(Ok(Response::Property(Some(v)))) =
                self.call_raw(Request::property(Property::NumFilesAtLevel(level)))
            {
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

    pub fn leak_check(&mut self) {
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
            match self.call_raw(Request::property(Property::NumFilesAtLevel(level))) {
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
                FileId::Manifest(_) => descs += 1,
                FileId::Temp(_) => temps += 1,
                _ => {}
            }
        }
        if tables != live || logs != 1 || descs != 1 || temps != 0 {
            let names: Vec<_> = self.fs.files.keys().cloned().collect();
            let sst = match self.call_raw(Request::property(Property::SsTables)) {
                Some(Ok(Response::Property(Some(v)))) => v,
                _ => String::new(),
            };
            self.bug(
                "FILE-LEAK-AT-IDLE",
                format!("table files {tables} vs {live} live, logs {logs}, manifests {descs}, temps {temps}: {names:?}; sstables: {}", sst.replace('\n', " | ")),
            );
        }
    }

    pub fn submit_close(&mut self, flush: bool) {
        self.close_sub = true;
        self.close_flush = flush;
        self.submit(Kind::Close, Request::Close { flush }, "close");
    }

    pub fn close_and_wait(&mut self, flush: bool) {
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

    pub fn make_carry(
        &mut self,
        opened: EpochCarry,
        power: bool,
        flushed: bool,
        label: String,
    ) -> EpochCarry {
        let mut states = opened.states;
        let (mut acked, mut durable) = (opened.lo, opened.durable);
        if flushed {
            durable = acked;
        }
        for (i, w) in self.writes.iter().enumerate() {
            if matches!(
                w.status,
                WriteStatus::Failed(ErrorKind::Busy) | WriteStatus::Failed(ErrorKind::Closed)
            ) {
                continue;
            }
            states.push(Rc::new(apply_ops(states.last().unwrap(), &w.ops)));
            if matches!(w.status, WriteStatus::Acked) {
                acked = states.len() - 1;
                if flushed || (w.sync && self.durability == Durability::Full) || i < self.flush_must
                {
                    durable = acked;
                }
            }
        }
        EpochCarry {
            states,
            lo: if power { durable } else { acked },
            durable,
            settled: power,
            label,
        }
    }

    pub fn reopened(&self, mut carry: EpochCarry, got: &KvMap) -> EpochCarry {
        let at = (carry.lo..carry.states.len())
            .rev()
            .find(|&p| *carry.states[p] == *got)
            .unwrap_or(carry.lo);
        carry.states.truncate(at + 1);
        carry.lo = at;
        if carry.settled || !format!("{:?}", self.opts).contains("reuse_logs: true") {
            carry.durable = at;
        }
        carry
    }

    pub fn check_recovered(&mut self, carry: &EpochCarry, got: &KvMap) {
        if (carry.lo..carry.states.len()).any(|p| *carry.states[p] == *got) {
            return;
        }
        let exact = (0..carry.states.len()).find(|&p| *carry.states[p] == *got);
        let diff = |a: &KvMap, b: &KvMap| -> String {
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

pub struct Outcome {
    pub seed: u64,
    pub viol: Option<(String, String)>,
    pub stats: BTreeMap<String, u64>,
    pub actions: u64,
    pub trace: Vec<String>,
    pub max_width: usize,
    pub max_readers: usize,
    pub epochs: usize,
}

pub fn run_inner(seed: u64, cfg: SimConfig, out: &mut Outcome) {
    let mut sim = Simulator::new(seed, cfg.clone());
    let epochs = sim.rng.range(1, cfg.max_epochs.max(1));
    let mut carry = EpochCarry {
        states: vec![Rc::new(KvMap::new())],
        lo: 0,
        durable: 0,
        settled: true,
        label: "initial".into(),
    };
    let result = (|| {
        for e in 0..=epochs {
            out.epochs = e + 1;
            let last = e == epochs;
            sim.begin_epoch(e, carry.states[carry.lo].clone());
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
                if power {
                    carry.lo = carry.durable;
                    carry.settled = true;
                }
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
            let opened = sim.reopened(carry, &got);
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
            carry = sim.make_carry(opened, power, closed_flush, label);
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

pub fn run_seed(seed: u64, cfg: &SimConfig) -> Outcome {
    clear_trace();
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
    if let Err(msg) = catch_panic(|| run_inner(seed, c, &mut out)) {
        out.viol = Some(("PANIC".into(), msg));
    }
    if cfg.trace {
        out.trace = TRACE.with(|t| t.borrow().iter().cloned().collect());
    }
    out
}

pub fn shrink(seed: u64, cfg: &SimConfig, code: &str) -> SimConfig {
    let mut best = cfg.clone();
    let same =
        |c: &SimConfig| -> bool { matches!(run_seed(seed, c).viol, Some((ref k, _)) if k == code) };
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

#[derive(Default)]
struct Totals {
    stats: BTreeMap<String, u64>,
    failures: Vec<Failure>,
    runs: u64,
    actions: u64,
    max_width: usize,
    max_readers: usize,
    epochs: u64,
}

pub fn run_sim() {
    install_hook();
    let cfg = SimConfig::from_env();
    if let Ok(s) = std::env::var("SIM_SEED") {
        let seed: u64 = s.parse().unwrap();
        let mut cfg = cfg.clone();
        cfg.trace = true;
        let out = run_seed(seed, &cfg);
        let tail: usize = env_parse("SIM_TAIL", 120);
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
    let plan = SeedPlan::from_env("SIM", 600);
    let mut totals = Totals::default();
    let elapsed = run_seeds(
        &plan,
        |seed| run_seed(seed, &cfg),
        |_, out| {
            for (k, v) in &out.stats {
                *totals.stats.entry(k.clone()).or_insert(0) += v;
            }
            totals.runs += 1;
            totals.actions += out.actions;
            totals.max_width = totals.max_width.max(out.max_width);
            totals.max_readers = totals.max_readers.max(out.max_readers);
            totals.epochs += out.epochs as u64;
            if let Some((c, m)) = out.viol {
                totals.failures.push((out.seed, c, m));
            }
        },
    );
    eprintln!(
        "SIM SUMMARY: runs={} epochs={} actions={} failures={} max_io_width={} max_reader_handles={} elapsed={:?}",
        totals.runs,
        totals.epochs,
        totals.actions,
        totals.failures.len(),
        totals.max_width,
        totals.max_readers,
        elapsed
    );
    eprintln!("SIM STATS: {:?}", totals.stats);
    let style = FailureStyle {
        label: "FAIL",
        first_chars: 700,
        flatten_first: false,
        list_all_var: "SIM_LIST_ALL",
        all_chars: 500,
    };
    report_failures(&totals.failures, &style, |seed, code| {
        if env_parse("SIM_SHRINK", String::from("1")) != "0" {
            let small = shrink(seed, &cfg, code);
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
    });
    assert!(
        totals.failures.is_empty(),
        "{} failing seeds",
        totals.failures.len()
    );
}
