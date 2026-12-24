
/// The revisions the history of `b` names and holds no record of.
async fn zz_holes(b: &Branch, env: &Operator) -> Result<Vec<String>> {
    use dialog_corpus::history::{History as _, TreeHistory};
    let Some(head) = b.revision() else { return Ok(vec![]) };
    let history = TreeHistory::from_root(dialog_capability::Subject::from(b.of().clone()), head.tree.hash(), env);
    let (mut next, mut seen, mut holes) = (vec![head.version()], std::collections::HashSet::new(), Vec::new());
    while let Some(version) = next.pop() {
        if !seen.insert(version) { continue; }
        match history.revision_record(&version).await? {
            Some(record) => next.extend(record.parents.iter().copied()),
            None => holes.push(format!("{version:?}")),
        }
    }
    Ok(holes)
}
async fn zz_data(b: &Branch, env: &Operator) -> Result<std::collections::BTreeSet<String>> {
    let mut all = std::collections::BTreeSet::new();
    for the in ["it/one", "it/many"] {
        let stream = b.claims().select(Selector::new().the(relation(the))).perform(env).await?;
        let facts: Vec<_> = stream.collect().await;
        for item in facts { let fact = item?.to_owned()?; all.insert(format!("{} {} {:?}", fact.the, fact.of, fact.is)); }
    }
    Ok(all)
}

#[derive(Clone, Debug)]
enum ZzOp { Write(usize, Vec<(u64, u64, u64)>), Pull(Vec<(usize, usize)>) }
/// Whether running `ops` leaves a hole: (step, replica, the hole's writer).
async fn zz_run(count: usize, ops: &[ZzOp], say: bool) -> Result<Option<(usize, usize)>> {
    let world = world().await?;
    let env = &world.operator;
    let mut c = Changes::new();
    write(&mut c, "it/one", "it:0", text("base"));
    world.branch.transaction().assert(c).commit().publish().perform(env).await?;
    let mut at = Vec::new();
    for i in 0..count {
        let b = world._repository.branch(format!("r{i}")).open().perform(env).await?;
        b.pull(crate::Download::MinimalRanges).from(&world.branch).perform(env).await?;
        b.refresh(env).await?;
        at.push(b);
    }
    let mut names: std::collections::HashMap<String, String> = Default::default();
    for (step, op) in ops.iter().enumerate() {
        let who: Vec<usize> = match op {
            ZzOp::Write(i, writes) => {
                let mut c = Changes::new();
                for (kind, of, is) in writes {
                    let (of, is) = (format!("it:{of}"), text(["a", "b", "c"][*is as usize]));
                    match kind {
                        0 => write(&mut c, "it/one", &of, is),
                        1 => c.associate(relation("it/many"), entity(&of), is, dialog_corpus::Cardinality::Many),
                        _ => c.dissociate(relation("it/many"), entity(&of), is),
                    }
                }
                at[*i].transaction().assert(c).commit().publish().perform(env).await?;
                vec![*i]
            }
            ZzOp::Pull(pulls) => {
                let mut prepared = Vec::new();
                for (i, from) in pulls { prepared.push((*i, at[*i].pull(crate::Download::MinimalRanges).from(&at[*from]).prepare(env).await?)); }
                for (i, p) in prepared { p.commit(env).await?; }
                pulls.iter().map(|(i, _)| *i).collect()
            }
        };
        for i in who {
            at[i].refresh(env).await?;
            let holes = zz_holes(&at[i], env).await?;
            if say {
                let v = at[i].revision().map(|r| r.version());
                let key = format!("{v:?}");
                let n = names.len();
                let name = names.entry(key).or_insert_with(|| format!("V{n}@r{i}")).clone();
                let holes: Vec<_> = holes.iter().map(|h| names.get(&format!("Some({h})")).cloned().unwrap_or(h.clone())).collect();
                println!("ZZ   {step}: {op:?} -> r{i} at {name} edition {:?} holes {holes:?}", v.map(|v| v.edition));
            }
            if !holes.is_empty() { return Ok(Some((step, i))); }
        }
    }
    Ok(None)
}
fn zz_program(seed: u64) -> (usize, Vec<ZzOp>) {
    let mut x = seed.wrapping_mul(0x9E3779B97F4A7C15);
    let mut next = |n: u64| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; (x >> 11) % n };
    let count = 3 + next(2) as usize;
    let mut ops = Vec::new();
    for step in 0..45 {
        if step < 20 && next(2) == 0 {
            let i = next(count as u64) as usize;
            let writes = (0..=next(2)).map(|_| (next(3), next(2), next(3))).collect();
            ops.push(ZzOp::Write(i, writes));
        } else {
            let mut who: Vec<usize> = (0..count).filter(|_| next(100) < 80).collect();
            if who.is_empty() { who.push(0); }
            ops.push(ZzOp::Pull(who.into_iter().map(|i| (i, (i + 1 + next(count as u64 - 1) as usize) % count)).collect()));
        }
    }
    (count, ops)
}
#[dialog_common::test]
async fn zz_shrink() -> Result<()> {
    let mut found = 0;
    for seed in 1..=400 {
        let (count, mut ops) = zz_program(seed);
        let Some((step, _)) = zz_run(count, &ops, false).await? else { continue };
        ops.truncate(step + 1);
        loop {
            let mut smaller = false;
            let mut at = 0;
            while at < ops.len() {
                let mut tries = vec![{ let mut o = ops.clone(); o.remove(at); o }];
                match &ops[at] {
                    ZzOp::Write(i, w) if w.len() > 1 => for d in 0..w.len() { let mut w = w.clone(); w.remove(d); let mut o = ops.clone(); o[at] = ZzOp::Write(*i, w); tries.push(o); },
                    ZzOp::Pull(p) if p.len() > 1 => for d in 0..p.len() { let mut p = p.clone(); p.remove(d); let mut o = ops.clone(); o[at] = ZzOp::Pull(p); tries.push(o); },
                    _ => {}
                }
                let mut took = false;
                for o in tries { if matches!(zz_run(count, &o, false).await, Ok(Some(_))) { ops = o; smaller = true; took = true; break; } }
                if !took { at += 1; }
            }
            if !smaller { break; }
        }
        println!("ZZ seed {seed}, {count} replicas, {} steps", ops.len());
        zz_run(count, &ops, true).await?;
        found += 1;
        if found == 4 { break; }
    }
    Ok(())
}
