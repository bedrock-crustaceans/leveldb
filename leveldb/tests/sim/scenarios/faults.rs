use crate::*;

pub fn boot_with(fs: Fs, opts: &Options, rng: &mut Rng, flt: Faults) -> Result<Harness, Error> {
    let base = Time::ZERO;
    let mut h = Harness::boot_lazy(fs, opts.clone(), Rng::new(rng.next()), base)?;
    h.flt = flt;
    h.pump();
    Ok(h)
}

pub fn prep(seed: u64, force_cache: bool) -> Result<(Life, Fs, Model), (String, String)> {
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
            Model {
                ck: life.p.ck,
                v: s,
            },
        )),
        Err(e) => bad!("PREP-REOPEN-FAIL", "{e}"),
    }
}

pub fn expect_get(h: &mut Harness, m: &Model, key: &[u8], what: &str) -> Verdict {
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

pub fn full_check(h: &mut Harness, m: &Model, pool: &[Vec<u8>], what: &str) -> Verdict {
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

pub fn scen_faults(seed: u64) -> (Verdict, BTreeMap<String, u64>) {
    let mut stats = BTreeMap::new();
    let r = faults_inner(seed, &mut stats);
    (r, stats)
}

pub fn faults_inner(seed: u64, stats: &mut BTreeMap<String, u64>) -> Verdict {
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
                1 => flt.list_extra = vec![FileId::Manifest(leveldb::FileNum::new(big).unwrap())],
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
                    let f = FileId::Manifest(leveldb::FileNum::new(big - 1).unwrap());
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
