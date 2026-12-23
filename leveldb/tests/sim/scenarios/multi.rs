use crate::*;

pub fn scen_multi(seed: u64) -> (Verdict, BTreeMap<String, u64>) {
    let mut stats = BTreeMap::new();
    let r = multi_inner(seed, &mut stats);
    (r, stats)
}

pub fn multi_inner(seed: u64, stats: &mut BTreeMap<String, u64>) -> Verdict {
    let (life, fs, m) = prep(seed, false)?;
    let opts = life.p.opts.clone();
    let pool = life.pool.clone();
    let mut rng = Rng::new(seed ^ 0x3333);
    let mut bump = |k: &str| *stats.entry(k.to_string()).or_insert(0) += 1;
    if rng.chance(120) {
        let other = if life.p.ck == CmpKind::Bytewise {
            CmpKind::Reverse
        } else {
            CmpKind::Bytewise
        };
        let wrong = with_cmp(opts.clone(), other);
        let wrong = if other == CmpKind::Bytewise {
            wrong.comparator(leveldb::BytewiseComparator)
        } else {
            wrong
        };
        let mut h = match boot_with(fs, &wrong, &mut rng, Faults::default()) {
            Ok(h) => h,
            Err(e) => bad!("OPEN-REJECTED", "{e}"),
        };
        return match h.ready.take() {
            Some(Err(e)) if e.kind() == ErrorKind::ComparatorMismatch => {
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

pub fn close_race(
    life: Life,
    fs: Fs,
    m: Model,
    opts: &Options,
    pool: &[Vec<u8>],
    rng: &mut Rng,
    stats: &mut BTreeMap<String, u64>,
) -> Verdict {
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
            options: read_opts(),
        }) {
            iters.push(id);
        }
        if let Some(Ok(Response::Snapshot(s))) = h.call(Request::GetSnapshot {
            options: read_opts(),
        }) {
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
                    options: read_opts(),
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
                    options: read_opts(),
                },
                "newiter",
            ),
            91..=94 => (
                Request::GetSnapshot {
                    options: read_opts(),
                },
                "getsnap",
            ),
            _ => (Request::property(Property::Stats), "prop"),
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
                    matches!(h.engine.status(), Status::Closed)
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
        options: read_opts(),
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
