
/// What another thread does at one exact instant, injected (a local,
/// uncommitted hook in `RuleCache::rules_root`, see
/// `rvI_inject_hook.diff`): at the `n`th time a read names its rule
/// facts, (1) a commit of plain facts lands, moving the carried rules
/// root to the head it minted, or (2) reads under four other sets of
/// rule facts each set a rule aside, so what was set aside under this
/// read's rule facts is forgotten. Every `n` of a read is tried. A lone
/// reader's answer is the measure.
#[test]
fn rvi_injected_at_every_naming_of_the_rule_facts() -> Result<()> {
    use dialog_repository::{RVI_AT, RVI_CALLS, RVI_WHAT};
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = 3usize;
    let shapes: Vec<(&str, ConceptQuery)> = vec![
        ("p", unseen("p")),
        ("q", unseen("q")),
        ("w2 (p then q)", unseen("w2")),
        ("w3 (q then p)", unseen("w3")),
        ("{p,q}", both(&[("p", "p"), ("q", "q")])),
        ("{a:q,z:p}", both(&[("a", "q"), ("z", "p")])),
        ("{w2,p}", both(&[("w2", "w2"), ("p", "p")])),
        ("{p,w3}", both(&[("p", "p"), ("w3", "w3")])),
    ];
    main.block_on(async {
        for what in [1usize, 2] {
            for links in [0usize, 3] {
                for (name, query) in &shapes {
                    let (branch, _) = joined(&env, &repo, links, docs).await?;
                    let alone = read_rows(&branch, &env, query.clone()).await;
                    RVI_AT.store(0, Ordering::SeqCst);
                    RVI_CALLS.store(0, Ordering::SeqCst);
                    let again = read_rows(&branch, &env, query.clone()).await;
                    assert_eq!(alone, again);
                    let calls = RVI_CALLS.load(Ordering::SeqCst);
                    let (mut failed, mut wrong, mut most, mut after_wrong) = (0, 0, 0, 0);
                    let mut first = None;
                    for at in 1..=calls {
                        let (branch, _) = joined(&env, &repo, links, docs).await?;
                        let _ = (
                            READS.swap(0, Ordering::SeqCst),
                            TOTAL_RUNS.swap(0, Ordering::SeqCst),
                            MAX_RUNS.swap(0, Ordering::SeqCst),
                        );
                        RVI_WHAT.store(what, Ordering::SeqCst);
                        RVI_CALLS.store(0, Ordering::SeqCst);
                        RVI_AT.store(at, Ordering::SeqCst);
                        let answer = read_rows(&branch, &env, query.clone()).await;
                        RVI_AT.store(0, Ordering::SeqCst);
                        most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                        match &answer {
                            answer if *answer == alone => {}
                            Ok(rows) => {
                                wrong += 1;
                                first.get_or_insert(format!("at call {at}/{calls}: {rows} rows"));
                            }
                            Err(error) => {
                                failed += 1;
                                first.get_or_insert(format!("at call {at}/{calls}: {error}"));
                            }
                        }
                        // The same snapshot cannot be read again; the
                        // branch, read afresh after:
                        let after = read_rows(&branch, &env, query.clone()).await;
                        if after != alone {
                            after_wrong += 1;
                            first.get_or_insert(format!("at call {at}/{calls}: a read after answers {after:?}"));
                        }
                    }
                    println!(
                        "PROBE inject what={} {name} links={links}: alone {alone:?}; {calls} points, {failed} failed, {wrong} answered other rows, {after_wrong} reads after differ, most runs {most}; first: {first:?}",
                        ["", "plain commit lands", "four other keys learn"][what]
                    );
                }
            }
        }
        anyhow::Ok(())
    })?;
    Ok(())
}
