
/// `this` with each field of `fields` (name, relation), all booleans.
fn both(fields: &[(&str, &str)]) -> ConceptQuery {
    let mut with = serde_json::Map::new();
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    for (name, the) in fields {
        with.insert(
            name.to_string(),
            json!({ "the": format!("unseen/{the}"), "as": "boolean:" }),
        );
        terms.insert(name.to_string(), Term::<Any>::var(*name));
    }
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": with })).expect("a concept");
    ConceptQuery { predicate, terms }
}

async fn read_rows(branch: &Branch, env: &Env, query: ConceptQuery) -> Result<usize, String> {
    let began = runs();
    let answered = branch
        .query()
        .select(query)
        .perform(env)
        .try_report()
        .await;
    note(began);
    answered
        .map(|(rows, _)| rows.len())
        .map_err(|error| format!("ERR {error:#}").chars().take(200).collect())
}

/// One run that reads `unseen/p` and `unseen/q` both, over a cycle
/// already set aside, held at every point it waits while (a) a commit of
/// plain facts lands, so its rule facts are named by another key from
/// there on, or (b) reads under five other sets of rule facts each meet
/// the cycle, so what was set aside under its key is forgotten. A lone
/// reader answers no row (`unseen/q` derives nothing with the closing
/// rule aside). A run that read `unseen/p` without the closing rule and
/// `unseen/q` with it would answer rows.
#[test]
fn rvi_one_run_reading_both_sides_of_the_cycle() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = 5usize;
    let shapes: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("{p,q}", vec![("p", "p"), ("q", "q")]),
        ("{a:q,z:p}", vec![("a", "q"), ("z", "p")]),
        ("{a:p,z:q}", vec![("a", "p"), ("z", "q")]),
        ("{p,d0}", vec![("p", "p"), ("d0", "d0")]),
        ("{q}", vec![("q", "q")]),
    ];
    main.block_on(async {
        for links in [0usize, 3, 20] {
            for (name, fields) in &shapes {
                if links == 0 && name.contains("d0") {
                    continue;
                }
                for other in ["plain commit", "overlay keys"] {
                    let prepare = || async {
                        let (branch, closing) = cyclic(&env, &repo, links).await?;
                        let mut more = Changes::new();
                        for at in 2..=docs {
                            more.associate(
                                "unseen/base".parse()?,
                                format!("doc:{at}").parse()?,
                                Value::Boolean(true),
                                Cardinality::One,
                            );
                        }
                        commit(&branch, &env, Vec::new(), more).await?;
                        // The cycle is met and its rule set aside.
                        let p = read(&branch, &env, unseen("p")).await;
                        assert_eq!(p.as_ref().map(|answer| answer.0.len()), Ok(docs));
                        anyhow::Ok((branch, closing))
                    };
                    let (branch, _) = prepare().await?;
                    let alone = read_rows(&branch, &env, both(fields)).await;
                    env.on.store(true, Ordering::SeqCst);
                    let polls = held(read_rows(&branch, &env, both(fields)), async {}, usize::MAX)
                        .await
                        .2
                        .expect("ends");
                    env.on.store(false, Ordering::SeqCst);
                    let step = polls.div_ceil(60).max(1);
                    let (mut failed, mut wrong, mut points, mut most) = (0, 0, 0, 0);
                    let mut first_failure = None;
                    for at in (0..polls).step_by(step) {
                        points += 1;
                        let (branch, _) = prepare().await?;
                        let _ = (
                            READS.swap(0, Ordering::SeqCst),
                            TOTAL_RUNS.swap(0, Ordering::SeqCst),
                            MAX_RUNS.swap(0, Ordering::SeqCst),
                        );
                        env.on.store(true, Ordering::SeqCst);
                        let beside = async {
                            match other {
                                "plain commit" => {
                                    commit(
                                        &branch,
                                        &env,
                                        Vec::new(),
                                        fact("other/note", "doc:900", true)?,
                                    )
                                    .await
                                }
                                _ => {
                                    for key in 0..5 {
                                        read_over(
                                            &branch,
                                            &env,
                                            link(&format!("zz{key}"), "base")?,
                                            unseen("p"),
                                        )
                                        .await
                                        .map_err(|error| anyhow::anyhow!(error))?;
                                    }
                                    Ok(())
                                }
                            }
                        };
                        let (answer, beside, _) =
                            held(read_rows(&branch, &env, both(fields)), beside, at).await;
                        env.on.store(false, Ordering::SeqCst);
                        beside?;
                        most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                        match &answer {
                            answer if *answer == alone => {}
                            Ok(rows) => {
                                wrong += 1;
                                first_failure.get_or_insert(format!(
                                    "held at {at}/{polls}: {rows} rows, alone {alone:?}"
                                ));
                            }
                            Err(error) => {
                                failed += 1;
                                first_failure
                                    .get_or_insert(format!("held at {at}/{polls}: {error}"));
                            }
                        }
                        let after = read_rows(&branch, &env, both(fields)).await;
                        if after != alone {
                            first_failure.get_or_insert(format!(
                                "held at {at}/{polls}: a read after answers {after:?}"
                            ));
                        }
                    }
                    println!(
                        "PROBE mix {name} links={links} beside={other}: alone {alone:?}; {points} points of {polls} polls, {failed} failed, {wrong} answered other rows, most runs by one op {most}; first: {first_failure:?}"
                    );
                }
            }
        }
        anyhow::Ok(())
    })?;
    Ok(())
}
