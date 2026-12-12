use crate::*;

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

pub struct Harness {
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
    pub static KNOBS: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
}

impl Harness {
    pub fn boot(fs: Fs, opts: Options, rng: Rng, budget: Option<u64>) -> Result<Harness, Error> {
        let mut h = Harness::boot_lazy(fs, opts, rng, Time::ZERO)?;
        h.budget = budget;
        h.pump();
        Ok(h)
    }

    pub fn boot_lazy(fs: Fs, opts: Options, rng: Rng, base: Time) -> Result<Harness, Error> {
        let h = Harness {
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

    pub fn check(&mut self) -> Verdict {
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

    pub fn exec(&mut self, req: IoRequest) -> IoResult {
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
                        if matches!(res, Ok(Response::Closed)) && self.close_ops.contains(&op.0) {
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

pub fn read_opts() -> ReadOptions {
    ReadOptions::default()
}

pub fn get(
    h: &mut Harness,
    key: &[u8],
    snap: Option<Snapshot>,
) -> Option<Result<Option<Vec<u8>>, Error>> {
    let r = h.call(Request::Get {
        key: key.to_vec(),
        snapshot: snap,
        options: read_opts(),
    })?;
    Some(r.and_then(|r| match r {
        Response::Value(v) => Ok(v),
        other => Err(Error::new(
            ErrorKind::Internal,
            &format!("Get answered {other:?}"),
        )),
    }))
}

pub fn scan(
    h: &mut Harness,
    snap: Option<Snapshot>,
    page: usize,
) -> Option<Result<Vec<Entry>, Error>> {
    let id = match h.call(Request::NewIterator {
        snapshot: snap,
        bounds: Bounds::all(),
        options: read_opts(),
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

pub fn gen_key(rng: &mut Rng, ck: CmpKind) -> Vec<u8> {
    let alpha: &[u8] = match ck {
        CmpKind::Fold => b"aAbBzZ",
        _ => &[b'a', b'b', b'B', 0x00, 0xff, b'z', 0x7f],
    };
    let n = rng.range(0, 4);
    (0..n).map(|_| *rng.pick(alpha)).collect()
}

pub fn gen_pool(rng: &mut Rng, ck: CmpKind) -> Vec<Vec<u8>> {
    let n = rng.range(6, 30);
    (0..n).map(|_| gen_key(rng, ck)).collect()
}

pub fn walk_iter(
    h: &mut Harness,
    m: &Model,
    snap: Option<Snapshot>,
    pool: &[Vec<u8>],
    steps: usize,
) -> Option<Verdict> {
    let ck = m.ck;
    let bound = |h: &mut Harness, end: bool| -> Bound<Vec<u8>> {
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
        options: read_opts(),
    })? {
        Ok(Response::Iterator(id)) => id,
        other => {
            return Some(Err((
                "NEWITER".into(),
                format!("NewIterator answered {other:?}"),
            )));
        }
    };
    let mut pos = IndexPos::Before;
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
        let (e, v, ex, np) = index_step(ck, &view, &pos, &step);
        let ok = match res {
            Ok(Response::Entry(a)) if matches!(step, StepDesc::Next(..) | StepDesc::Prev(..)) => {
                let a = a.map(|(k, v)| (k.to_vec(), v.to_vec()));
                a.as_ref() == v.first() && v.len() <= 1 && (a.is_some() || ex)
            }
            Ok(Response::Entry(a)) => a.map(|(k, v)| (k.to_vec(), v.to_vec())) == e,
            Ok(Response::Entries(p)) => {
                let got: Vec<Entry> = p.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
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

pub fn check_gets(
    h: &mut Harness,
    m: &Model,
    snap: Option<Snapshot>,
    pool: &[Vec<u8>],
) -> Option<Verdict> {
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

pub fn check_scan(h: &mut Harness, m: &Model, snap: Option<Snapshot>) -> Option<Verdict> {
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

pub fn open_scan(fs: Fs, opts: &Options, rng: &mut Rng) -> (Fs, Result<Vec<Entry>, String>) {
    let mut h = match Harness::boot(fs, opts.clone(), Rng::new(rng.next()), None) {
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

pub fn open_flush_close(fs: Fs, opts: &Options, rng: &mut Rng) -> (Fs, Result<Vec<Entry>, String>) {
    let mut h = match Harness::boot(fs, opts.clone(), Rng::new(rng.next()), None) {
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

pub fn half_open(lower: &Option<Vec<u8>>, upper: &Option<Vec<u8>>) -> Bounds {
    use std::ops::Bound;
    Bounds::range((
        lower.clone().map_or(Bound::Unbounded, Bound::Included),
        upper.clone().map_or(Bound::Unbounded, Bound::Excluded),
    ))
}
