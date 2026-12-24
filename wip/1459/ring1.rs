
/// Rounds in which some replicas pull at the same moment, until every
/// replica holds one tree, or `limit`.
#[dialog_common::test]
async fn zz_ring_one() -> Result<()> {
    struct Rng(u64);
    impl Rng {
        fn next(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17;
            (self.0 >> 11) % n
        }
    }
    let limit = 200;
    for count in [2usize, 3, 4] {
        // How many of 100 the chance that each replica pulls in a round;
        // 0: one alone; 100: all; 101: all, each from the next: the ring.
        for chance in [0u64, 30, 60, 100, 101] {
            let (mut settled, mut rounds, mut after, mut mints, mut never) = (0, Vec::new(), Vec::new(), Vec::new(), 0);
            let seeds = if chance == 101 { 1 } else { 20 };
            for seed in 1..=seeds {
                let world = world().await?;
                let env = &world.operator;
                let mut rng = Rng((seed as u64).wrapping_mul(0x9E3779B97F4A7C15));
                let mut c = Changes::new();
                write(&mut c, "it/name", "it:base", text("base"));
                world.branch.transaction().assert(c).commit().publish().perform(env).await?;
                let mut at = Vec::new();
                for i in 0..count {
                    let b = world._repository.branch(format!("r{i}")).open().perform(env).await?;
                    b.pull(crate::Download::MinimalRanges).from(&world.branch).perform(env).await?;
                    b.refresh(env).await?;
                    if i == 0 {
                    let mut c = Changes::new();
                    write(&mut c, "it/name", &format!("it:{i}"), text("own"));
                    b.transaction().assert(c).commit().publish().perform(env).await?;
                    }
                    b.refresh(env).await?;
                    at.push(b);
                }
                let (mut same, mut done, mut minted) = (None, None, 0);
                for round in 1..=limit {
                    let mut who: Vec<usize> = (0..count).filter(|_| rng.next(100) < chance).collect();
                    if who.is_empty() { who.push(rng.next(count as u64) as usize); }
                    let mut prepared = Vec::new();
                    for i in who {
                        let from = if chance == 101 { (i + 1) % count } else { (i + 1 + rng.next(count as u64 - 1) as usize) % count };
                        prepared.push((i, at[i].revision(), at[from].revision(), at[i].pull(crate::Download::MinimalRanges).from(&at[from]).prepare(env).await?));
                    }
                    let mut new = 0;
                    for (i, was, theirs, p) in prepared {
                        p.commit(env).await?;
                        at[i].refresh(env).await?;
                        let now = at[i].revision().map(|r| r.tree);
                        if now != was.map(|r| r.tree) && now != theirs.map(|r| r.tree) { new += 1; }
                    }
                    // Merges minted once every replica holds every fact.
                    if same.is_some() { minted += new; }
                    if same.is_none() {
                        let mut all = true;
                        for b in &at {
                            let stream = b.claims().select(Selector::new().the(relation("it/name"))).perform(env).await?;
                            let facts: Vec<_> = stream.collect().await;
                            all &= facts.len() == 2;
                        }
                        if all { same = Some(round); }
                    }
                    let trees: std::collections::BTreeSet<_> = at.iter().map(|b| b.revision().map(|r| r.tree.to_string())).collect();
                    if trees.len() == 1 { done = Some(round); break; }
                }
                match done {
                    Some(done) => { settled += 1; rounds.push(done); after.push(done - same.unwrap_or(done)); mints.push(minted); }
                    None => { never += 1; mints.push(minted); }
                }
            }
            rounds.sort(); after.sort(); mints.sort();
            let mid = |v: &Vec<i32>| v.get(v.len() / 2).copied();
            println!("ZZ one wrote, {count} replicas, {}: settled {settled}, not in {limit} rounds {never}; rounds median {:?} max {:?}; rounds after all facts are held median {:?} max {:?}; merges minted after that median {:?} max {:?}",
                match chance { 0 => "one at a time".to_string(), 100 => "all at once, random source".into(), 101 => "all at once, ring".into(), c => format!("each with chance {c}%") },
                mid(&rounds), rounds.last(), mid(&after), after.last(), mid(&mints), mints.last());
        }
    }
    Ok(())
}
