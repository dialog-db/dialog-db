
/// `unseen/{to}(x) := v :- unseen/{first}(x) = v, unseen/{second}(x) = u`.
fn joining(to: &str, first: &str, second: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "v": { "the": format!("unseen/{first}"), "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
            },
            {
                "assert": { "with": { "v": { "the": format!("unseen/{second}"), "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "u" } } }
            }
        ]
    }))
}

/// The cycle of [`cyclic`] over `docs` documents, with two relations
/// that join both sides of it (`unseen/w2` reads `p` then `q`,
/// `unseen/w3` reads `q` then `p`), the closing rule installed last, a
/// commit of plain facts after it (so the head carries the rules root),
/// and the cycle met once (so its rule is set aside).
async fn joined(env: &Env, repo: &Repo, links: usize, docs: usize) -> Result<(Branch, Entity)> {
    let branch = blind(env, repo).await?;
    commit(
        &branch,
        env,
        vec![negating()?, joining("w2", "p", "q")?, joining("w3", "q", "p")?],
        fact("unseen/base", "doc:1", true)?,
    )
    .await?;
    let closing = match links {
        0 => link("q", "p")?,
        links => {
            let mut chain = vec![link("d0", "p")?];
            for at in 1..links {
                chain.push(link(&format!("d{at}"), &format!("d{}", at - 1))?);
            }
            commit(&branch, env, chain, Changes::new()).await?;
            link("q", &format!("d{}", links - 1))?
        }
    };
    commit(&branch, env, vec![closing.clone()], Changes::new()).await?;
    let mut more = Changes::new();
    for at in 2..=docs {
        more.associate(
            "unseen/base".parse()?,
            format!("doc:{at}").parse()?,
            Value::Boolean(true),
            Cardinality::One,
        );
    }
    commit(&branch, env, Vec::new(), more).await?;
    let p = read(&branch, env, unseen("p")).await;
    assert_eq!(p.as_ref().map(|answer| answer.0.len()), Ok(docs), "{p:?}");
    Ok((branch, closing.this()))
}

/// A relation whose rule joins `unseen/p` and `unseen/q`, read while
/// commits of plain facts land on threads beside it, and, on one thread,
/// held at each point it waits while one lands. A lone reader answers no
/// row: `unseen/q` derives nothing with the closing rule aside. A run
/// that evaluated `unseen/p` without the closing rule and then read
/// `unseen/q`'s rules with it answers a row for every document.
#[test]
fn rvi_a_join_of_both_sides_while_plain_commits_land() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = 5usize;
    // Held, one thread.
    main.block_on(async {
        for links in [0usize, 3] {
            for relation in ["w2", "w3"] {
                for other in ["plain commit", "overlay keys"] {
                    let (branch, _) = joined(&env, &repo, links, docs).await?;
                    let alone = read(&branch, &env, unseen(relation)).await.map(|a| a.0.len());
                    env.on.store(true, Ordering::SeqCst);
                    let polls = held(read(&branch, &env, unseen(relation)), async {}, usize::MAX)
                        .await
                        .2
                        .expect("ends");
                    env.on.store(false, Ordering::SeqCst);
                    let (mut failed, mut wrong, mut most) = (0, 0, 0);
                    let mut first_failure = None;
                    for at in 0..polls {
                        let (branch, _) = joined(&env, &repo, links, docs).await?;
                        let _ = (
                            READS.swap(0, Ordering::SeqCst),
                            TOTAL_RUNS.swap(0, Ordering::SeqCst),
                            MAX_RUNS.swap(0, Ordering::SeqCst),
                        );
                        env.on.store(true, Ordering::SeqCst);
                        let beside = async {
                            match other {
                                "plain commit" => {
                                    commit(&branch, &env, Vec::new(), fact("other/note", "doc:900", true)?)
                                        .await
                                }
                                _ => {
                                    for key in 0..5 {
                                        read_over(&branch, &env, link(&format!("zz{key}"), "base")?, unseen("p"))
                                            .await
                                            .map_err(|error| anyhow::anyhow!(error))?;
                                    }
                                    Ok(())
                                }
                            }
                        };
                        let (answer, beside, _) =
                            held(read(&branch, &env, unseen(relation)), beside, at).await;
                        env.on.store(false, Ordering::SeqCst);
                        beside?;
                        most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                        match answer.map(|a| a.0.len()) {
                            answer if answer == alone => {}
                            Ok(rows) => {
                                wrong += 1;
                                first_failure.get_or_insert(format!("held at {at}/{polls}: {rows} rows"));
                            }
                            Err(error) => {
                                failed += 1;
                                first_failure.get_or_insert(format!("held at {at}/{polls}: {error}"));
                            }
                        }
                    }
                    println!(
                        "PROBE join held {relation} links={links} beside={other}: alone {alone:?}; {polls} points, {failed} failed, {wrong} answered other rows, most runs by one op {most}; first: {first_failure:?}"
                    );
                }
            }
        }
        anyhow::Ok(())
    })?;
    // Threads.
    for links in [0usize, 3] {
        for other in ["plain commit", "overlay keys"] {
            let rounds = number("RVI_JOIN_ROUNDS", 40);
            let (mut wrong, mut failed, mut reads) = (0usize, 0usize, 0usize);
            let mut first = None;
            for _ in 0..rounds {
                let (branch, _) = main.block_on(joined(&env, &repo, links, docs))?;
                let done = AtomicBool::new(false);
                let readers = 4;
                let barrier = std::sync::Barrier::new(readers + 2);
                let (branch_ref, env_ref, barrier_ref, done_ref) = (&branch, &env, &barrier, &done);
                let answers: Vec<(String, Result<usize, String>)> = std::thread::scope(|scope| {
                    let writers: Vec<_> = (0..2usize)
                        .map(|writer| {
                            scope.spawn(move || {
                                let local = runtime();
                                barrier_ref.wait();
                                for turn in 0..30 {
                                    match other {
                                        "plain commit" => {
                                            // A commit that loses the head is tried again.
                                            let _ = local.block_on(commit(
                                                branch_ref,
                                                env_ref,
                                                Vec::new(),
                                                fact("other/note", &format!("doc:{}", 1000 + writer * 100 + turn), true)
                                                    .expect("a fact"),
                                            ));
                                        }
                                        _ => {
                                            let _ = local.block_on(read_over(
                                                branch_ref,
                                                env_ref,
                                                link(&format!("zz{}", writer * 3 + turn % 3), "base").expect("a rule"),
                                                unseen("p"),
                                            ));
                                        }
                                    }
                                }
                                done_ref.store(true, Ordering::SeqCst);
                            })
                        })
                        .collect();
                    let handles: Vec<_> = (0..readers)
                        .map(|at| {
                            scope.spawn(move || {
                                let local = runtime();
                                barrier_ref.wait();
                                let relation = ["w2", "w3"][at % 2];
                                let mut answers = Vec::new();
                                let mut turn = 0;
                                while !done_ref.load(Ordering::SeqCst) || turn < 2 {
                                    turn += 1;
                                    let answer = local
                                        .block_on(read(branch_ref, env_ref, unseen(relation)))
                                        .map(|a| a.0.len());
                                    answers.push((relation.to_string(), answer));
                                }
                                answers
                            })
                        })
                        .collect();
                    for writer in writers {
                        writer.join().expect("no panic");
                    }
                    handles
                        .into_iter()
                        .flat_map(|handle| handle.join().expect("no panic"))
                        .collect()
                });
                for (relation, answer) in answers {
                    reads += 1;
                    match answer {
                        Ok(0) => {}
                        Ok(rows) => {
                            wrong += 1;
                            first.get_or_insert(format!("{relation} answered {rows} rows"));
                        }
                        Err(error) => {
                            failed += 1;
                            first.get_or_insert(format!("{relation} failed: {error}"));
                        }
                    }
                }
                let after = main.block_on(async {
                    (
                        read(&branch, &env, unseen("w2")).await.map(|a| a.0.len()),
                        read(&branch, &env, unseen("w3")).await.map(|a| a.0.len()),
                        read(&branch, &env, unseen("q")).await.map(|a| a.0.len()),
                    )
                });
                if after != (Ok(0), Ok(0), Ok(0)) {
                    first.get_or_insert(format!("the branch ends answering {after:?}"));
                    wrong += 1;
                }
            }
            println!(
                "PROBE join threads links={links} beside={other}: {rounds} rounds, {reads} reads, {wrong} answered rows where a lone reader answers none, {failed} failed; first: {first:?}"
            );
            runs_report(&format!("join threads links={links} beside={other}"));
        }
    }
    Ok(())
}
