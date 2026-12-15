
fn seeing_into(to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "poke": { "the": "unseen/poke", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "poke": true }
            },
            {
                "assert": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "seen" } } }
            }
        ]
    }))?)
}

fn by_the_cycle(error: &str) -> bool {
    error.contains("tself")
        || error.contains("cycle")
        || error.contains("Induction")
        || error.contains("Succession")
}

/// A commit raced with a commit, each going round the cycle: retried
/// where it lost the head, never failed by the cycle, and what the
/// inductive rules derive is what they derive alone.
#[test]
fn rvi_commit_beside_commit() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs: Vec<Entity> = vec!["doc:1".parse()?, "doc:2".parse()?];
    for (what, links) in [("seed", 0usize), ("seed", 20), ("fire", 0), ("fire", 20)] {
        let rounds = number("RVI_ROUNDS", 50);
        let mut bad = 0;
        let mut retried = 0;
        for round in 0..rounds {
            let (branch, closing) = main.block_on(async {
                let (branch, closing) = cyclic(&env, &repo, links).await?;
                commit(&branch, &env, Vec::new(), fact("unseen/base", "doc:2", true)?).await?;
                if what == "seed" {
                    branch
                        .transaction()
                        .assert(seeing()?)
                        .commit()
                        .publish()
                        .perform(&env)
                        .await?;
                } else {
                    commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?).await?;
                    commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:2", true)?).await?;
                }
                anyhow::Ok((branch, closing))
            })?;
            let barrier = std::sync::Barrier::new(3);
            let (branch_ref, env_ref, barrier_ref) = (&branch, &env, &barrier);
            let outcomes: Vec<(usize, Option<String>)> = std::thread::scope(|scope| {
                let committers: Vec<_> = (0..2usize)
                    .map(|at| {
                        scope.spawn(move || {
                            let local = runtime();
                            barrier_ref.wait();
                            let mut tries = 0;
                            loop {
                                tries += 1;
                                let committed = local.block_on(async {
                                    if what == "seed" {
                                        commit(
                                            branch_ref,
                                            env_ref,
                                            Vec::new(),
                                            fact("unseen/poke", &format!("doc:{}", at + 1), true)?,
                                        )
                                        .await
                                    } else {
                                        let began = runs();
                                        let done = branch_ref
                                            .transaction()
                                            .assert(seeing_into(["seen", "seen2"][at])?)
                                            .commit()
                                            .publish()
                                            .perform(env_ref)
                                            .await;
                                        note(began);
                                        done?;
                                        Ok(())
                                    }
                                });
                                match committed {
                                    Ok(()) => return (tries, None),
                                    Err(error) => {
                                        let text = format!("{error:#}");
                                        if by_the_cycle(&text) || tries > 50 {
                                            return (tries, Some(text));
                                        }
                                    }
                                }
                            }
                        })
                    })
                    .collect();
                let reader = scope.spawn(move || {
                    let local = runtime();
                    barrier_ref.wait();
                    let answer = local.block_on(read(branch_ref, env_ref, unseen("p")));
                    (1, answer.err())
                });
                let mut outcomes: Vec<_> = committers
                    .into_iter()
                    .map(|handle| handle.join().expect("no panic"))
                    .collect();
                outcomes.push(reader.join().expect("no panic"));
                outcomes
            });
            let mut why = Vec::new();
            for (at, (tries, error)) in outcomes.iter().enumerate() {
                retried += tries - 1;
                if let Some(error) = error {
                    why.push(format!(
                        "{at} failed after {tries} tries: {}",
                        error.chars().take(200).collect::<String>()
                    ));
                }
            }
            let ended = main.block_on(async {
                anyhow::Ok((
                    read(&branch, &env, unseen("p")).await.map(|a| a.0),
                    read(&branch, &env, unseen("seen")).await.map(|a| a.0),
                    read(&branch, &env, unseen("seen2")).await.map(|a| a.0),
                    quarantined(&branch, &env).await?,
                ))
            })?;
            let seen2 = if what == "fire" { docs.clone() } else { vec![] };
            if ended.0 != Ok(docs.clone())
                || ended.1 != Ok(docs.clone())
                || ended.2 != Ok(seen2)
                || ended.3 != vec![closing.clone()]
            {
                why.push(format!("ends {ended:?}"));
            }
            if !why.is_empty() {
                bad += 1;
                if bad <= 3 {
                    println!("PROBE commit-commit {what} links={links} round {round}: {why:?}");
                }
            }
        }
        println!(
            "PROBE commit-commit {what} links={links}: {rounds} rounds, {bad} bad, {retried} retries for a lost head"
        );
        runs_report(&format!("commit-commit {what} links={links}"));
    }
    Ok(())
}

/// Subscriptions over the cycle polled on threads of their own while
/// commits and reads race: no poll fails, and what each subscription
/// holds at the end is what a fresh read answers.
#[test]
fn rvi_subscriptions_beside_commits() -> Result<()> {
    use std::collections::BTreeMap;
    let main = runtime();
    let (env, repo) = setup(&main);
    for links in [0usize, 20] {
        let rounds = number("RVI_SUB_ROUNDS", 30);
        let mut bad = 0;
        for round in 0..rounds {
            let docs = 6usize;
            let (branch, closing) = main.block_on(async {
                let (branch, closing) = cyclic(&env, &repo, links).await?;
                for at in 2..=docs {
                    commit(
                        &branch,
                        &env,
                        Vec::new(),
                        fact("unseen/base", &format!("doc:{at}"), true)?,
                    )
                    .await?;
                }
                branch
                    .transaction()
                    .assert(seeing()?)
                    .commit()
                    .publish()
                    .perform(&env)
                    .await?;
                if round % 3 == 0 {
                    read(&branch, &env, unseen("p")).await.ok();
                }
                anyhow::Ok((branch, closing))
            })?;
            let done = AtomicBool::new(false);
            let barrier = std::sync::Barrier::new(4);
            let (branch_ref, env_ref, barrier_ref, done_ref) = (&branch, &env, &barrier, &done);
            type Rows = BTreeMap<String, i64>;
            let (held, mut why): (Vec<(String, Rows)>, Vec<String>) =
                std::thread::scope(|scope| {
                    let committer = scope.spawn(move || {
                        let local = runtime();
                        barrier_ref.wait();
                        let mut why = Vec::new();
                        for at in 1..=docs {
                            if let Err(error) = local.block_on(commit(
                                branch_ref,
                                env_ref,
                                Vec::new(),
                                fact("unseen/poke", &format!("doc:{at}"), true).expect("a fact"),
                            )) {
                                why.push(format!("poke {at} failed: {error:#}"));
                            }
                        }
                        done_ref.store(true, Ordering::SeqCst);
                        why
                    });
                    let subscribers: Vec<_> = ["seen", "p", "q"]
                        .into_iter()
                        .map(|relation| {
                            scope.spawn(move || {
                                let local = runtime();
                                let mut subscription = branch_ref.subscribe(unseen(relation));
                                let mut rows: Rows = BTreeMap::new();
                                let mut why = Vec::new();
                                barrier_ref.wait();
                                let mut idle = 0;
                                while idle < 3 {
                                    let finished = done_ref.load(Ordering::SeqCst);
                                    match local.block_on(subscription.poll(env_ref)) {
                                        Ok(Some(delta)) => {
                                            idle = 0;
                                            for row in &delta.asserted {
                                                *rows
                                                    .entry(
                                                        row.get::<Entity>("this")
                                                            .expect("an entity")
                                                            .to_string(),
                                                    )
                                                    .or_default() += 1;
                                            }
                                            for row in &delta.retracted {
                                                *rows
                                                    .entry(
                                                        row.get::<Entity>("this")
                                                            .expect("an entity")
                                                            .to_string(),
                                                    )
                                                    .or_default() -= 1;
                                            }
                                        }
                                        Ok(None) => {
                                            if finished {
                                                idle += 1;
                                            }
                                        }
                                        Err(error) => {
                                            why.push(format!(
                                                "poll of {relation} failed: {}",
                                                format!("{error:#}")
                                                    .chars()
                                                    .take(160)
                                                    .collect::<String>()
                                            ));
                                            if why.len() > 5 || finished {
                                                idle += 1;
                                            }
                                        }
                                    }
                                }
                                rows.retain(|_, count| *count != 0);
                                (relation.to_string(), rows, why)
                            })
                        })
                        .collect();
                    let mut why = committer.join().expect("no panic");
                    let mut held = Vec::new();
                    for subscriber in subscribers {
                        let (relation, rows, more) = subscriber.join().expect("no panic");
                        why.extend(more);
                        held.push((relation, rows));
                    }
                    (held, why)
                });
            for (relation, rows) in held {
                let fresh = main.block_on(read(&branch, &env, unseen(&relation)));
                let fresh: Result<Rows, String> = fresh.map(|answer| {
                    answer
                        .0
                        .iter()
                        .map(|entity| (entity.to_string(), 1))
                        .collect()
                });
                if fresh != Ok(rows.clone()) {
                    why.push(format!(
                        "subscription of {relation} holds {rows:?}, a fresh read answers {fresh:?}"
                    ));
                }
            }
            let quarantined = main.block_on(quarantined(&branch, &env))?;
            if quarantined != vec![closing.clone()] {
                why.push(format!("quarantined ends {quarantined:?}"));
            }
            if !why.is_empty() {
                bad += 1;
                if bad <= 3 {
                    println!(
                        "PROBE subscriptions links={links} round {round}: {} problems: {:?}",
                        why.len(),
                        why.iter().take(4).collect::<Vec<_>>()
                    );
                }
            }
        }
        println!("PROBE subscriptions links={links}: {rounds} rounds, {bad} bad");
        runs_report(&format!("subscriptions links={links}"));
    }
    Ok(())
}
