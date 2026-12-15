
// REVIEW PROBE rvF round 2 (not for commit): appended after rvF_missed_cycle_probe.rs.

/// Two crossing cycles of unequal lengths (`lu` links on `p`'s, `lw` on
/// `r`'s), `s := r` installed before `s := p` when `flip`; read on fresh
/// branches in several orders. Whether the orders agree once quiesced.
async fn rvf_grid_case<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    lu: usize,
    lw: usize,
    flip: bool,
) -> Result<bool> {
    let repo = test_repo(session, peer).await;
    let mut outcomes = Vec::new();
    let orders: [&[&str]; 6] = [
        &["p", "r"],
        &["r", "p"],
        &["s"],
        &["q"],
        &["u0", "r"],
        &["w0", "p"],
    ];
    for (at, order) in orders.iter().enumerate() {
        let branch = repo
            .branch(format!("b{at}"))
            .open()
            .perform(session)
            .await?;
        hide_from_analysis(&branch, "unseen/q");
        let mut one = vec![rvf_negating("p", "u0")?];
        if !flip {
            one.push(link("s", "p")?);
        }
        for at in 0..lu {
            one.push(link(&format!("u{at}"), &format!("u{}", at + 1))?);
        }
        one.push(link(&format!("u{lu}"), "q")?);
        if flip {
            commit(&branch, session, vec![link("s", "r")?], base()?).await?;
            commit(&branch, session, one, Changes::new()).await?;
        } else {
            commit(&branch, session, one, base()?).await?;
        }
        commit(&branch, session, vec![link("q", "s")?], Changes::new()).await?;
        let mut two = Vec::new();
        if flip {
            two.push(link("s", "p")?);
        } else {
            two.push(link("s", "r")?);
        }
        for at in 0..lw {
            two.push(link(&format!("w{at}"), &format!("w{}", at + 1))?);
        }
        two.push(link(&format!("w{lw}"), "q")?);
        commit(&branch, session, two, Changes::new()).await?;
        commit(
            &branch,
            session,
            vec![rvf_negating("r", "w0")?],
            Changes::new(),
        )
        .await?;

        let mut failed = Vec::new();
        for relation in order.iter() {
            if let Err(error) = read(&branch, session, unseen(relation)?).await {
                failed.push(format!("{relation}: {error:#}"));
            }
        }
        let mut after = Vec::new();
        for relation in ["p", "r", "q", "s", "u0", "w0"] {
            after.push(read(&branch, session, unseen(relation)?).await?.0.len());
        }
        let mut quarantined =
            rules_under(&branch, session, "dialog.rule/quarantined", "entity:").await?;
        quarantined.sort();
        println!(
            "PROBE grid lu={lu} lw={lw} flip={flip} order={order:?}: p,r,q,s,u0,w0={after:?} quarantined={:?} failed={failed:?}",
            quarantined
                .iter()
                .map(|rule| rule.to_string().chars().skip(5).take(6).collect::<String>())
                .collect::<Vec<_>>()
        );
        outcomes.push((after, quarantined));
    }
    let agree = outcomes.iter().all(|outcome| *outcome == outcomes[0]);
    println!(
        "PROBE grid lu={lu} lw={lw} flip={flip}: {}",
        if agree { "AGREE" } else { "DIVERGE" }
    );
    Ok(agree)
}

/// What `dialog.rule/quarantined` answers right after a commit that set a
/// rule aside, before any read of the cycle.
async fn rvf_report_after_commit<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&main, "unseen/q");
    seeded(&main, session, negating()?).await?;
    main.transaction()
        .assert(seeing()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    commit(&main, session, vec![closing()?], Changes::new()).await?;
    println!(
        "PROBE report: after installing the closing rule, quarantined={:?}",
        rules_under(&main, session, "dialog.rule/quarantined", "entity:").await?
    );
    let mut poke = Changes::new();
    poke.associate(
        "unseen/poke".parse()?,
        document(),
        Value::Boolean(true),
        Cardinality::One,
    );
    commit(&main, session, Vec::new(), poke).await?;
    println!(
        "PROBE report: after the poke commit (no read of the cycle yet), quarantined={:?} error={:?} closing={}",
        rules_under(&main, session, "dialog.rule/quarantined", "entity:").await?,
        rules_under(&main, session, "dialog.rule/error", "text:").await?,
        closing()?.this()
    );
    let (seen, report) = read(&main, session, unseen("seen")?).await?;
    println!(
        "PROBE report: read seen={seen:?} its report names {} set aside",
        set_aside_all(&report.entries()).len()
    );
    // A query whose overlay holds a rule fact reads under another key.
    let other = main
        .query()
        .with(link("zz", "base")?)
        .select(unseen("p")?)
        .perform(session)
        .try_report()
        .await;
    println!(
        "PROBE report: a query with a rule on its overlay reads p: {:?}",
        other
            .map(|(rows, report)| (rows.len(), set_aside_all(&report.entries()).len()))
            .map_err(|e| format!("{e:#}"))
    );
    Ok(())
}

macro_rules! rvf_cases_2 {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn rvf_grid() -> Result<()> {
                let list = |name: &str, default: &str| -> Vec<usize> {
                    std::env::var(name)
                        .unwrap_or_else(|_| default.to_string())
                        .split(',')
                        .filter_map(|each| each.parse().ok())
                        .collect()
                };
                let mut diverged = 0;
                for lu in list("RVF_LU", "0,7,30,60") {
                    for lw in list("RVF_LW", "0,7,30,60") {
                        for flip in [false, true] {
                            let $root = $make;
                            let (session, peer) = $session;
                            if !rvf_grid_case(&session, &peer, lu, lw, flip).await? {
                                diverged += 1;
                            }
                        }
                    }
                }
                println!("PROBE grid: {diverged} cases diverged");
                Ok(())
            }

            #[dialog_common::test]
            async fn rvf_report() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                rvf_report_after_commit(&session, &peer).await
            }

            /// Several threads read the cycle on one branch at once, as
            /// the first reads after a start do.
            #[test]
            fn rvf_concurrent_first_reads() -> Result<()> {
                let runtime = || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("a runtime")
                };
                let rounds: usize = std::env::var("RVF_ROUNDS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(40);
                let links: usize = std::env::var("RVF_LINKS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                let (mut failed, mut extra, mut clean) = (0, 0, 0);
                let main = runtime();
                for round in 0..rounds {
                    let outcome: Result<(Vec<String>, Vec<Entity>, Entity)> =
                        main.block_on(async {
                            let $root = $make;
                            let (session, peer) = $session;
                            let repo = test_repo(&session, &peer).await;
                            let branch = repo.branch("main").open().perform(&session).await?;
                            hide_from_analysis(&branch, "unseen/q");
                            seeded(&branch, &session, negating()?).await?;
                            let mut chain = vec![link("d0", "p")?];
                            for at in 1..=links {
                                chain.push(link(&format!("d{at}"), &format!("d{}", at - 1))?);
                            }
                            commit(&branch, &session, chain, Changes::new()).await?;
                            let closing = link("q", &format!("d{links}"))?;
                            commit(&branch, &session, vec![closing.clone()], Changes::new())
                                .await?;
                            let barrier = std::sync::Barrier::new(4);
                            let results: Vec<String> = std::thread::scope(|scope| {
                                let handles: Vec<_> = (0..4)
                                    .map(|_| {
                                        scope.spawn(|| {
                                            let local = runtime();
                                            barrier.wait();
                                            local.block_on(async {
                                                match read(&branch, &session, unseen("p")?).await {
                                                    Ok((rows, _)) => Ok::<_, anyhow::Error>(
                                                        format!("ok {}", rows.len()),
                                                    ),
                                                    Err(error) => Ok(format!("ERR {error:#}")
                                                        .chars()
                                                        .take(120)
                                                        .collect()),
                                                }
                                            })
                                        })
                                    })
                                    .collect();
                                handles
                                    .into_iter()
                                    .map(|handle| handle.join().expect("joined").expect("read"))
                                    .collect()
                            });
                            let mut quarantined = rules_under(
                                &branch,
                                &session,
                                "dialog.rule/quarantined",
                                "entity:",
                            )
                            .await?;
                            quarantined.sort();
                            Ok((results, quarantined, closing.this()))
                        });
                    let (results, quarantined, closing) = outcome?;
                    let any_failed = results.iter().any(|result| result.starts_with("ERR"));
                    let over = quarantined != vec![closing.clone()];
                    if any_failed {
                        failed += 1;
                    }
                    if over {
                        extra += 1;
                    }
                    if !any_failed && !over {
                        clean += 1;
                    } else {
                        println!(
                            "PROBE concurrent round {round}: reads={results:?} quarantined={:?} (sequential sets aside only {closing})",
                            quarantined.iter().map(ToString::to_string).collect::<Vec<_>>()
                        );
                    }
                }
                println!(
                    "PROBE concurrent links={links}: {rounds} rounds, {clean} clean, {failed} with a failed read, {extra} with another set aside than the sequential one"
                );
                Ok(())
            }
        }
    };
}

mod rvf2 {
    use super::*;
    rvf_cases_2!(volatile, _root = (), test_session_with_peer().await);
    #[cfg(not(target_arch = "wasm32"))]
    rvf_cases_2!(
        filesystem,
        root = tempfile::tempdir()?,
        filesystem_session_with_peer(root.path()).await?
    );
}
