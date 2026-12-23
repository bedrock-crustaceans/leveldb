use crate::*;

pub fn scen_destroy(seed: u64) -> (Verdict, BTreeMap<String, u64>) {
    let mut life = Life::new(seed ^ 0xDE57);
    let r = destroy_inner(&mut life);
    (r, life.stats)
}

fn destroy_inner(life: &mut Life) -> Verdict {
    for _ in 0..life.rng.range(1, 4) {
        life.cycle()?;
    }
    let mut rng = Rng::new(life.rng.next());
    let mut fs = std::mem::replace(&mut life.fs, Fs::new());
    let mut budget = rng.chance(700).then(|| rng.range(0, 40) as u64);
    let fail_rate = *rng.pick(&[0u32, 0, 50, 200]);
    let end = drive(&mut fs, &mut rng, Destroy::new(), &mut budget, fail_rate);
    if let Some((c, m)) = fs.notes.first() {
        bad!(c, "{m}");
    }
    let power = rng.chance(600);
    fs.crash(power, false, &mut rng);
    let lo = if power { life.acked_sync } else { life.lo };

    let create = rng.chance(500);
    let opts = life.p.opts.clone().create_if_missing(create);
    let (_, rec) = open_scan_get(clone_fs(&fs), life, &opts, &mut rng);
    let destroyed = matches!(end, Some(Ok(())));
    match rec {
        Ok(rec) if create && rec.is_empty() => life.stat("destroy.empty"),
        Ok(rec) if destroyed => bad!("DESTROYED-DATA-IS-BACK", "{} keys", rec.len()),
        Ok(rec) => {
            if find_prefix(&life.states, lo, life.states.len() - 1, &rec).is_none() {
                bad!(
                    "DESTROY-LEFT-PART",
                    "{}",
                    state_diff(&life.states[lo], &rec)
                );
            }
            life.stat("destroy.whole");
        }
        Err(e) if destroyed && create => bad!("DESTROYED-DIRECTORY-IS-UNUSABLE", "{e}"),
        Err(_) => life.stat("destroy.does-not-open"),
    }

    match drive(&mut fs, &mut rng, Destroy::new(), &mut None, 0) {
        Some(Ok(())) => {}
        other => bad!("DESTROY-AGAIN-FAILED", "{other:?}"),
    }
    fs.crash(rng.chance(500), false, &mut rng);
    if !fs.files.is_empty() {
        bad!("DESTROY-LEFT-FILES", "{:?}", fs.files.keys());
    }
    Ok(())
}
