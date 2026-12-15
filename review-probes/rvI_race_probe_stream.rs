
/// A read that yields rows as it goes, over a cycle already set aside,
/// held at points it waits while a commit of plain facts lands: the head
/// the read is pinned at stops carrying the rules root, so the read's
/// rule facts are named by another key for the rest of its run, under
/// which nothing is set aside. A lone reader answers every row.
#[test]
fn rvi_carry_flip_streaming() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = number("RVI_STREAM_DOCS", 40);
    main.block_on(async {
      for relation in ["p", "w"] {
        for links in [0usize, 20] {
            for other in ["plain commit", "nothing", "overlay keys"] {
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
                    // `unseen/w` has two definitions: one answers from
                    // `unseen/base` at once, one reads round the cycle.
                    commit(&branch, &env, vec![link("w", "base")?, link("w", "p")?], Changes::new()).await?;
                    // A commit of plain facts: the head carries the rules root.
                    commit(&branch, &env, Vec::new(), more).await?;
                    // The cycle is met and its rule set aside.
                    let first = read(&branch, &env, unseen(relation)).await;
                    if first.as_ref().map(|answer| answer.0.len()) != Ok(docs) {
                        // A first read that yielded rows before it met the
                        // cycle ends with the error, by design; the next
                        // leaves the rule out.
                        let second = read(&branch, &env, unseen(relation)).await;
                        assert_eq!(
                            second.as_ref().map(|answer| answer.0.len()),
                            Ok(docs),
                            "a lone second read answers every row; the first: {first:?}"
                        );
                    }
                    anyhow::Ok((branch, closing))
                };
                let (branch, _) = prepare().await?;
                env.on.store(true, Ordering::SeqCst);
                let polls = held(read(&branch, &env, unseen(relation)), async {}, usize::MAX)
                    .await
                    .2
                    .expect("ends");
                env.on.store(false, Ordering::SeqCst);
                let step = polls.div_ceil(30).max(1);
                let (mut failed, mut short, mut points, mut most) = (0, 0, 0, 0);
                let mut first_failure = None;
                for at in (0..polls).step_by(step) {
                    points += 1;
                    let (branch, closing) = prepare().await?;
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
                            "overlay keys" => {
                                // Reads under five other sets of rule facts,
                                // each meeting the cycle: more than are kept.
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
                            _ => Ok(()),
                        }
                    };
                    let (answer, beside, _) = held(read(&branch, &env, unseen(relation)), beside, at).await;
                    env.on.store(false, Ordering::SeqCst);
                    beside?;
                    most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                    match &answer {
                        Ok((rows, aside)) if rows.len() == docs && aside.iter().all(|rule| *rule == closing) => {}
                        Ok((rows, _)) => {
                            short += 1;
                            first_failure.get_or_insert(format!("held at {at}/{polls}: {} rows of {docs}", rows.len()));
                        }
                        Err(error) => {
                            failed += 1;
                            first_failure.get_or_insert(format!("held at {at}/{polls}: {error}"));
                        }
                    }
                    let after = read(&branch, &env, unseen(relation)).await;
                    if after.as_ref().map(|answer| answer.0.len()) != Ok(docs) {
                        first_failure.get_or_insert(format!("held at {at}/{polls}: a read after answers {after:?}"));
                    }
                }
                println!(
                    "PROBE stream {relation} links={links} docs={docs} beside={other}: {points} points of {polls} polls, {failed} reads failed, {short} answered other rows, most runs by one op {most}; first: {first_failure:?}"
                );
            }
        }
      }
        anyhow::Ok(())
    })?;
    Ok(())
}
