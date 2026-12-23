use crate::*;

#[derive(Clone)]
pub struct Params {
    pub ck: CmpKind,
    pub opts: Options,
    pub paranoid: bool,
    pub reuse_logs: bool,
}

pub fn gen_params(rng: &mut Rng, ck: CmpKind) -> Params {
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
    o = if rng.chance(500) && (ck != CmpKind::Fold || env_flag("SIM2_FOLD_BLOOM")) {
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
        reuse_logs: false,
    }
}

pub fn pick_ck(rng: &mut Rng) -> CmpKind {
    match std::env::var("SIM2_CMP").as_deref() {
        Ok("bytewise") => CmpKind::Bytewise,
        Ok("reverse") => CmpKind::Reverse,
        Ok("shortlex") => CmpKind::Shortlex,
        Ok("fold") => CmpKind::Fold,
        _ => *rng.pick(&[
            CmpKind::Bytewise,
            CmpKind::Reverse,
            CmpKind::Shortlex,
            CmpKind::Fold,
            CmpKind::Reverse,
            CmpKind::Shortlex,
            CmpKind::Fold,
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
    pub states: Vec<Model>,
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

pub fn find_prefix(states: &[Model], lo: usize, hi: usize, rec: &[Entry]) -> Option<usize> {
    (lo..=hi.min(states.len() - 1))
        .rev()
        .find(|&j| states[j].v == rec)
}

pub fn state_diff(m: &Model, rec: &[Entry]) -> String {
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
        let mut p = gen_params(&mut rng, ck);
        p.reuse_logs = Rng::new(seed ^ 0x5E05).chance(400);
        p.opts = p.opts.reuse_logs(p.reuse_logs);
        let pool = gen_pool(&mut rng, ck);
        Life {
            p,
            rng,
            fs: Fs::new(),
            states: vec![Model::new(ck)],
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
        if self.p.ck == CmpKind::Fold {
            k.to_ascii_lowercase()
        } else {
            k.to_vec()
        }
    }

    pub fn value(&mut self) -> Vec<u8> {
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

    pub fn gen_batch(&mut self) -> (Ops, WriteBatch) {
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

    pub fn cycle(&mut self) -> Verdict {
        self.cycle_no += 1;
        trace_line(format!(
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
        let mut h = match Harness::boot(fs, self.p.opts.clone(), hrng, budget) {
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

    pub fn known(&mut self, what: &str) -> Verdict {
        self.stat(what);
        Err(("KNOWN-".to_string() + what, String::new()))
    }

    pub fn cycle_inner(&mut self, h: &mut Harness) -> Verdict {
        let hi = self.states.len() - 1;
        if !h.crashed {
            match h.ready.take() {
                Some(Ok(())) => {}
                Some(Err(e)) => {
                    let msg = e.to_string();
                    if h.fs.strict_dir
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
                            trace_line(format!("recovered state {j}"));
                            self.states.truncate(j + 1);
                            self.lo = j;
                            self.acked = j;
                            if self.prev_end == EndMode::Power || !self.p.reuse_logs {
                                self.acked_sync = j;
                            }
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
        let mut snaps: Vec<(Snapshot, Model)> = Vec::new();
        let ops_n = self.rng.range(8, 60);
        let mut flush_rate = 900;
        for _ in 0..ops_n {
            if h.crashed {
                break;
            }
            let cur = self.states.last().unwrap().clone();
            match self.rng.below(100) {
                0..=44 => {
                    let n = self.rng.range(1, 3);
                    let mut ids = Vec::new();
                    let flush = (self.p.reuse_logs && h.rng.chance(flush_rate))
                        .then(|| h.submit(Request::Flush));
                    for _ in 0..n {
                        let (ops, b) = self.gen_batch();
                        let mut next = self.states.last().unwrap().clone();
                        next.apply(&ops);
                        self.states.push(next);
                        let sync = self.rng.chance(400);
                        trace_line(format!(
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
                    if let Some(id) = flush {
                        h.take(id);
                    }
                    flush_rate = 100;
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
                        if let Some(Ok(Response::Snapshot(s))) = h.call(Request::GetSnapshot {
                            options: read_opts(),
                        }) {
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
                    if matches!(h.call(Request::Flush), Some(Ok(_))) {
                        self.acked_sync = self.acked;
                    }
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

    pub fn finish(&mut self, mut h: Harness) -> EndMode {
        let garbage = !self.p.paranoid && self.rng.chance(400);
        trace_line(format!(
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
                self.lo = self.lo.max(self.acked);
                if flush {
                    self.acked_sync = self.lo;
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
                self.lo = self.acked_sync;
                h.power_loss(garbage);
            }
            EndMode::Fresh => {}
        }
        if !h.notes.is_empty() {
            self.pending_notes.extend(h.notes.drain(..));
        }
        trace_line(format!("end mode {end:?} lo now {}", self.lo));
        self.acked = self.lo;
        self.fs = h.into_fs();
        end
    }
}

pub fn scen_cycles(seed: u64) -> (Verdict, BTreeMap<String, u64>) {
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

pub fn judge(life: &mut Life, hi: usize, lo: usize, rec: &[Entry], what: &str) -> Verdict {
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
        let stable = (lo..=hi.min(life.states.len() - 1)).all(|j| life.states[j].get(k) == Some(v));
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
