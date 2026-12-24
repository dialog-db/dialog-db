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
#[dialog_common::test]
async fn zz_same_data() -> Result<()> {
    use std::sync::atomic::Ordering::SeqCst;
    static ZZ_RIVAL: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let (mut rivals, mut differ, mut end_differ, mut unsettled, mut shown, mut holed) = (0, 0, 0, 0, 0, 0);
    for mode in [0usize, 1, 2] {
    crate::repository::branch::commit::ZZ_MODE.store(mode, SeqCst);
    (rivals, differ, end_differ, unsettled, shown, holed) = (0, 0, 0, 0, 0, 0);
    let programs = 200u64;
    for seed in 1..=programs { crate::repository::branch::commit::ZZ_CARRY.lock().expect("held").clear();
        let world = world().await?;
        let env = &world.operator;
        let mut x = seed.wrapping_mul(0x9E3779B97F4A7C15);
        let mut next = |n: u64| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; (x >> 11) % n };
        let count = 3 + next(2) as usize;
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
        let mut settled = false; let mut first_hole = false;
        for step in 0..120 {
            if step < 20 && next(2) == 0 {
                let b = &at[next(count as u64) as usize];
                let mut c = Changes::new();
                for _ in 0..=next(2) {
                    let (of, is) = (format!("it:{}", next(2)), text(["a", "b", "c"][next(3) as usize]));
                    match next(3) {
                        0 => write(&mut c, "it/one", &of, is),
                        1 => c.associate(relation("it/many"), entity(&of), is, dialog_corpus::Cardinality::Many),
                        _ => c.dissociate(relation("it/many"), entity(&of), is),
                    }
                }
                b.transaction().assert(c).commit().publish().perform(env).await?;
                b.refresh(env).await?;
                continue;
            }
            let mut who: Vec<usize> = (0..count).filter(|_| next(100) < 80).collect();
            if who.is_empty() { who.push(0); }
            let mut prepared = Vec::new();
            for i in who {
                let from = (i + 1 + next(count as u64 - 1) as usize) % count;
                let before = ZZ_RIVAL.load(SeqCst);
                let p = at[i].pull(crate::Download::MinimalRanges).from(&at[from]).prepare(env).await?;
                if ZZ_RIVAL.load(SeqCst) > before {
                    rivals += 1;
                    let (mine, theirs) = (zz_data(&at[i], env).await?, zz_data(&at[from], env).await?);
                    if mine != theirs {
                        differ += 1;
                        if shown < 5 { shown += 1; println!("ZZ seed {seed} step {step}: only here {:?}, only there {:?}", mine.difference(&theirs).collect::<Vec<_>>(), theirs.difference(&mine).collect::<Vec<_>>()); }
                    }
                }
                prepared.push((i, p));
            }
            for (i, p) in prepared {
                p.commit(env).await?; at[i].refresh(env).await?;
                if !first_hole && !zz_holes(&at[i], env).await?.is_empty() { first_hole = true; if holed < 3 { println!("ZZ seed {seed} step {step}: replica {i} gets a hole"); } }
            }
            let trees: std::collections::BTreeSet<_> = at.iter().map(|b| b.revision().map(|r| r.tree.to_string())).collect();
            if step >= 20 && trees.len() == 1 { settled = true; break; }
        }
        if !settled { unsettled += 1; }
        let mut any = false;
        for b in &at { any |= !zz_holes(b, env).await?.is_empty(); }
        if any { holed += 1; if holed <= 3 { println!("ZZ seed {seed}: a history with holes"); } }
        let first = zz_data(&at[0], env).await?;
        for b in &at[1..] { if zz_data(b, env).await? != first { end_differ += 1; break; } }
    }
    println!("ZZ mode {mode}, {programs} programs: programs unsettled {unsettled}, ending with other data {end_differ}, with a hole in a history {holed}");
    }
    let _ = (rivals, differ);
    Ok(())
}
/// What the context of a replica that dropped its merge says of it.
#[dialog_common::test]
async fn zz_watermark() -> Result<()> {
    use dialog_corpus::history::{History as _, TreeHistory};
    crate::repository::branch::commit::ZZ_MODE.store(0, std::sync::atomic::Ordering::SeqCst);
    let world = world().await?;
    let env = &world.operator;
    let put = async |b: &Branch, of: &str| -> Result<()> {
        let mut c = Changes::new();
        write(&mut c, "it/one", of, text("own"));
        b.transaction().assert(c).commit().publish().perform(env).await?;
        b.refresh(env).await?;
        Ok(())
    };
    put(&world.branch, "it:base").await?;
    let mut at = Vec::new();
    for name in ["a", "b"] {
        let b = world._repository.branch(name).open().perform(env).await?;
        b.pull(crate::Download::MinimalRanges).from(&world.branch).perform(env).await?;
        b.refresh(env).await?;
        put(&b, &format!("it:{name}")).await?;
        at.push(b);
    }
    let (a, b) = (&at[0], &at[1]);
    for _ in 0..2 {
        let into_a = a.pull(crate::Download::MinimalRanges).from(b).prepare(env).await?;
        let into_b = b.pull(crate::Download::MinimalRanges).from(a).prepare(env).await?;
        let (va, vb) = (a.revision().unwrap().version(), b.revision().unwrap().version());
        into_a.commit(env).await?; into_b.commit(env).await?;
        a.refresh(env).await?; b.refresh(env).await?;
        println!("ZZ heads before {va:?} {vb:?}");
        let (na, nb) = (a.revision().unwrap().version(), b.revision().unwrap().version());
        if na == nb {
            let (loser, dropped) = if na == va { (b, vb) } else { (a, va) };
            let says = async |b: &Branch| -> Result<String> {
                let head = b.revision().unwrap();
                let context = crate::repository::branch::context::published_context(&head, &dialog_corpus::history::ContextCache::new(), &dialog_capability::Subject::from(b.of().clone()), env).await?;
                Ok(format!("{:?}", context.map(|c| c.observes(&dropped))))
            };
            println!("ZZ settled; the loser's context observes the dropped merge: {}", says(loser).await?);
            put(loser, "it:more").await?;
            let head = loser.revision().unwrap();
            let record = TreeHistory::from_root(dialog_capability::Subject::from(loser.of().clone()), head.tree.hash(), env).revision_record(&dropped).await?;
            println!("ZZ after one more commit: observes {}, its tree holds the record: {}", says(loser).await?, record.is_some());
        }
    }
    crate::repository::branch::commit::ZZ_MODE.store(0, std::sync::atomic::Ordering::SeqCst);
    Ok(())
}
