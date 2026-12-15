
/// `unseen/{to}(x) := v` whenever `unseen/poke(x)` is written and
/// `unseen/{first}(x) = v` and `unseen/{second}(x) = u`.
fn seeing_two(to: &str, first: &str, second: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "poke": { "the": "unseen/poke", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "poke": true }
            },
            {
                "assert": { "with": { "v": { "the": format!("unseen/{first}"), "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "seen" } } }
            },
            {
                "assert": { "with": { "v": { "the": format!("unseen/{second}"), "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "other" } } }
            }
        ]
    }))?)
}

/// The same injection into a commit whose inductive rules read both
/// sides of the cycle: what the commit derives is durable. (1), the
/// carried rules root moving under a commit, cannot happen to a commit
/// on one line that lands (the head moved, so it is refused); it is run
/// for what a commit reading a second line would meet. (2) can.
#[test]
fn rvi_injected_into_a_commit() -> Result<()> {
    use dialog_repository::{RVI_AT, RVI_CALLS, RVI_WHAT};
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = 3usize;
    main.block_on(async {
        let prepare = |links: usize| {
            let (env, repo) = (&env, &repo);
            async move {
                let (branch, closing) = joined(env, repo, links, docs).await?;
                branch
                    .transaction()
                    .assert(seeing()?)
                    .assert(seeing_two("seenpq", "p", "q")?)
                    .assert(seeing_two("seenqp", "q", "p")?)
                    .assert(seeing_two("seenw", "w2", "p")?)
                    .commit()
                    .publish()
                    .perform(env)
                    .await?;
                // Plain facts again, and the cycle met again under the
                // rule facts the head now carries.
                commit(&branch, env, Vec::new(), fact("other/note", "doc:800", true)?).await?;
                let p = read(&branch, env, unseen("p")).await;
                assert_eq!(p.as_ref().map(|answer| answer.0.len()), Ok(docs), "{p:?}");
                anyhow::Ok((branch, closing))
            }
        };
        let ends = |branch: Branch| {
            let env = &env;
            async move {
                let mut ends = Vec::new();
                for relation in ["seen", "seenpq", "seenqp", "seenw", "p", "q"] {
                    ends.push(read(&branch, env, unseen(relation)).await.map(|a| a.0.len()));
                }
                ends
            }
        };
        for what in [1usize, 2] {
            for links in [0usize, 3] {
                let (branch, _) = prepare(links).await?;
                RVI_AT.store(0, Ordering::SeqCst);
                RVI_CALLS.store(0, Ordering::SeqCst);
                commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?).await?;
                let calls = RVI_CALLS.load(Ordering::SeqCst);
                let alone = ends(branch).await;
                let (mut failed, mut wrong, mut most) = (0, 0, 0);
                let mut first = None;
                for at in 1..=calls {
                    let (branch, _) = prepare(links).await?;
                    let _ = (
                        READS.swap(0, Ordering::SeqCst),
                        TOTAL_RUNS.swap(0, Ordering::SeqCst),
                        MAX_RUNS.swap(0, Ordering::SeqCst),
                    );
                    RVI_WHAT.store(what, Ordering::SeqCst);
                    RVI_CALLS.store(0, Ordering::SeqCst);
                    RVI_AT.store(at, Ordering::SeqCst);
                    let committed =
                        commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?).await;
                    RVI_AT.store(0, Ordering::SeqCst);
                    most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                    if let Err(error) = committed {
                        failed += 1;
                        first.get_or_insert(format!("at call {at}/{calls}: the commit failed: {error:#}"));
                        continue;
                    }
                    let ended = ends(branch).await;
                    if ended != alone {
                        wrong += 1;
                        first.get_or_insert(format!("at call {at}/{calls}: ends {ended:?}"));
                    }
                }
                println!(
                    "PROBE inject commit what={} links={links}: alone ends [seen, seenpq, seenqp, seenw, p, q] = {alone:?}; {calls} points, {failed} commits failed, {wrong} ended otherwise, most runs {most}; first: {first:?}",
                    ["", "carry moves", "four other keys learn"][what]
                );
            }
        }
        anyhow::Ok(())
    })?;
    Ok(())
}
