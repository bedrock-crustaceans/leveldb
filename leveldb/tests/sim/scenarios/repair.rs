use crate::*;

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

pub fn pick_dmg(rng: &mut Rng) -> Dmg {
    *rng.pick(&[
        Dmg::Delete,
        Dmg::Truncate,
        Dmg::BitFlip,
        Dmg::Zero,
        Dmg::Garbage,
    ])
}

pub fn scen_repair(seed: u64) -> (Verdict, BTreeMap<String, u64>) {
    let mut life = Life::new(seed ^ 0xBEEF);
    let r = repair_inner(&mut life, seed);
    (r, life.stats)
}

pub fn repair_inner(life: &mut Life, _seed: u64) -> Verdict {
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
    trace_line(format!("repair variant {variant} lo {lo} hi {hi}"));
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
                    let normal_exact =
                        matches!(&normal, Ok(n) if find_prefix(&life.states, lo, hi, n).is_some());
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
            let mut targets = names_where(&fs, |f| matches!(f, FileId::Manifest(_)));
            targets.extend(names_where(&fs, |f| matches!(f, FileId::Current)));
            if targets.is_empty() {
                return Ok(());
            }
            let t = rrng.pick(&targets).clone();
            let how = pick_dmg(&mut rrng);
            trace_line(format!("v2 damage {t} {how:?}"));
            damage(&mut fs, &t, how, &mut rrng);
            if rrng.chance(300) {
                for t in names_where(&fs, |f| matches!(f, FileId::Manifest(_))) {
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
                    let m = Model {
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
            trace_line(format!(
                "v4 crash during repair at io {k}: crashed={crashed}"
            ));
            let mut h = match Harness::boot(fs, opts.clone(), Rng::new(1), Some(0)) {
                Ok(h) => h,
                Err(e) => bad!("OPEN-REJECTED", "{e}"),
            };
            h.crashed = true;
            if crashed {
                h.power_loss(!life.p.paranoid && rrng.chance(300));
            }
            let mut fs = h.into_fs();
            trace_line(format!(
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
            trace_line(format!("v5 damage {t} {how:?}"));
            damage(&mut fs, &t, how, &mut rrng);
            let kinds = |fs: &Fs| -> String {
                let c = |p: fn(&FileId) -> bool| fs.files.values().filter(|f| p(&f.id)).count();
                format!(
                    "logs {} tables {} manifests {} current {}",
                    c(|f| matches!(f, FileId::Log(_))),
                    c(|f| matches!(f, FileId::Table(_))),
                    c(|f| matches!(f, FileId::Manifest(_))),
                    c(|f| matches!(f, FileId::Current))
                )
            };
            let before = kinds(&fs);
            let nothing_left = !fs.files.values().any(|f| {
                matches!(
                    f.id,
                    FileId::Log(_) | FileId::Table(_) | FileId::Manifest(_) | FileId::Current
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
