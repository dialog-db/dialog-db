
// REVIEW PROBE rvF (not for commit): appended to missed_cycle_tests.rs.

/// `unseen/{to}(x) := base :- unseen/base(x) = base, unless unseen/{not}(x) = true`.
fn rvf_negating(to: &str, not: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "unseen/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "v" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": format!("unseen/{not}"), "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))
}

/// Two long cycles through one shared rule `q := s`:
///
/// - C1: `p` negates `u0`, `u0 := u1` ... `u{M} := q`, `q := s`, `s := p`;
/// - C2: `r` negates `w0`, `w0 := w1` ... `w{M} := q`, `q := s`, `s := r`.
///
/// Installed: C1's own rules, then `q := s`, then C2's links and `s := r`,
/// then `r`'s rule last. `q := s` is the newest of C1; `r`'s rule is the
/// newest of C2. The same rules and facts on each branch; only the order
/// of the reads differs.
async fn rvf_long_crossing<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    links: usize,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let mut outcomes = Vec::new();
    for (name, order) in [("first", ["p", "r"]), ("second", ["r", "p"])] {
        let branch = repo.branch(name).open().perform(session).await?;
        hide_from_analysis(&branch, "unseen/q");
        let mut one = vec![rvf_negating("p", "u0")?, link("s", "p")?];
        for at in 0..links {
            one.push(link(&format!("u{at}"), &format!("u{}", at + 1))?);
        }
        one.push(link(&format!("u{links}"), "q")?);
        commit(&branch, session, one, base()?).await?;
        commit(&branch, session, vec![link("q", "s")?], Changes::new()).await?;
        let mut two = vec![link("s", "r")?];
        for at in 0..links {
            two.push(link(&format!("w{at}"), &format!("w{}", at + 1))?);
        }
        two.push(link(&format!("w{links}"), "q")?);
        commit(&branch, session, two, Changes::new()).await?;
        commit(&branch, session, vec![rvf_negating("r", "w0")?], Changes::new()).await?;

        let mut set: Vec<Entity> = Vec::new();
        for relation in order {
            let (rows, report) = read(&branch, session, unseen(relation)?).await?;
            let aside = set_aside_all(&report.entries());
            println!(
                "PROBE long crossing links={links} {name}: read {relation} -> rows={rows:?} set aside={:?} cycle lens={:?}",
                aside.iter().map(|(rule, _, _)| rule.to_string()).collect::<Vec<_>>(),
                aside.iter().map(|(_, _, cycle)| cycle.len()).collect::<Vec<_>>()
            );
            for (rule, _, _) in aside {
                if !set.contains(&rule) {
                    set.push(rule);
                }
            }
        }
        // Quiesced: read everything again, twice.
        let mut after = Vec::new();
        for _ in 0..2 {
            for relation in ["p", "r", "q", "s"] {
                after.push(read(&branch, session, unseen(relation)?).await?.0);
            }
        }
        let mut quarantined =
            rules_under(&branch, session, "dialog.rule/quarantined", "entity:").await?;
        quarantined.sort();
        set.sort();
        println!(
            "PROBE long crossing links={links} {name}: FINAL p,r,q,s (x2)={after:?} quarantined={:?}",
            quarantined.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
        outcomes.push((after, quarantined));
    }
    println!(
        "PROBE long crossing links={links}: names K(q:=s)={} R={} P={}",
        link("q", "s")?.this(),
        rvf_negating("r", "w0")?.this(),
        rvf_negating("p", "u0")?.this()
    );
    println!(
        "PROBE long crossing links={links}: REPLICAS {}",
        if outcomes[0] == outcomes[1] { "AGREE" } else { "DIVERGE" }
    );
    Ok(())
}

/// One transaction asserting the closing rule and the write an inductive
/// rule watches; and a pull bringing the closing rule followed by commits
/// of every kind on the receiving branch.
async fn rvf_commits_after_a_pull<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&main, "unseen/q");
    let other = repo.branch("other").open().perform(session).await?;
    seeded(&main, session, negating()?).await?;
    main.transaction()
        .assert(seeing()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    commit(&other, session, vec![closing()?], Changes::new()).await?;
    let pulled = main
        .pull(crate::Download::MinimalRanges)
        .from(&other)
        .perform(session)
        .await;
    println!("PROBE pull closing rule: ok={}", pulled.is_ok());

    // A plain commit, a commit an inductive rule watches, a commit
    // succeeding the derived claim, a commit retracting the base.
    let mut plain = Changes::new();
    plain.associate(
        "unseen/note".parse()?,
        "note:2".parse()?,
        Value::String("more".into()),
        Cardinality::Many,
    );
    let outcome = commit(&main, session, Vec::new(), plain).await;
    println!("PROBE after pull, plain commit: {:?}", outcome.as_ref().map_err(|e| format!("{e:#}")));
    let mut poke = Changes::new();
    poke.associate("unseen/poke".parse()?, document(), Value::Boolean(true), Cardinality::One);
    let outcome = commit(&main, session, Vec::new(), poke).await;
    println!("PROBE after pull, poke commit: {:?}", outcome.as_ref().map_err(|e| format!("{e:#}")));
    let mut claim = Changes::new();
    claim.associate("unseen/p".parse()?, document(), Value::Boolean(false), Cardinality::One);
    let outcome = commit(&main, session, Vec::new(), claim).await;
    println!("PROBE after pull, succeed derived claim: {:?}", outcome.as_ref().map_err(|e| format!("{e:#}")));
    let mut claim = Changes::new();
    claim.associate("unseen/q".parse()?, document(), Value::Boolean(true), Cardinality::One);
    let outcome = commit(&main, session, Vec::new(), claim).await;
    println!("PROBE after pull, write q: {:?}", outcome.as_ref().map_err(|e| format!("{e:#}")));
    let mut poke = Changes::new();
    poke.associate("unseen/poke".parse()?, "doc:2".parse()?, Value::Boolean(true), Cardinality::One);
    poke.associate("unseen/base".parse()?, "doc:2".parse()?, Value::Boolean(true), Cardinality::One);
    let outcome = commit(&main, session, Vec::new(), poke).await;
    println!("PROBE after pull, poke+base doc:2: {:?}", outcome.as_ref().map_err(|e| format!("{e:#}")));
    for relation in ["p", "q", "seen", "poke"] {
        let got = read(&main, session, unseen(relation)?).await;
        println!(
            "PROBE after pull, read {relation}: {:?}",
            got.map(|(rows, report)| (rows, set_aside_all(&report.entries()).len()))
                .map_err(|e| format!("{e:#}"))
        );
    }

    // One transaction: the closing rule and the watched write together,
    // on a fresh branch.
    let single = repo.branch("single").open().perform(session).await?;
    hide_from_analysis(&single, "unseen/q");
    seeded(&single, session, negating()?).await?;
    single
        .transaction()
        .assert(seeing()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut poke = Changes::new();
    poke.associate("unseen/poke".parse()?, document(), Value::Boolean(true), Cardinality::One);
    let outcome = commit(&single, session, vec![closing()?], poke).await;
    println!("PROBE one transaction, rule+poke: {:?}", outcome.as_ref().map_err(|e| format!("{e:#}")));
    for relation in ["p", "q", "seen", "poke"] {
        let got = read(&single, session, unseen(relation)?).await;
        println!(
            "PROBE one transaction, read {relation}: {:?}",
            got.map(|(rows, report)| (rows, set_aside_all(&report.entries()).len()))
                .map_err(|e| format!("{e:#}"))
        );
    }
    Ok(())
}

/// Two branches that pull each other's concurrently committed rule, each
/// hiding `unseen/q`: within one run, do both set aside the same rule and
/// answer alike?
async fn rvf_two_branches_tie<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let a = repo.branch("a").open().perform(session).await?;
    let b = repo.branch("b").open().perform(session).await?;
    hide_from_analysis(&a, "unseen/q");
    hide_from_analysis(&b, "unseen/q");
    seeded(&a, session, negating()?).await?;
    commit(&b, session, vec![closing()?], Changes::new()).await?;
    a.pull(crate::Download::MinimalRanges).from(&b).perform(session).await?;
    b.pull(crate::Download::MinimalRanges).from(&a).perform(session).await?;
    a.pull(crate::Download::MinimalRanges).from(&b).perform(session).await?;
    let mut outcomes = Vec::new();
    for (name, branch, order) in [("a", &a, ["p", "q"]), ("b", &b, ["q", "p"])] {
        let mut set = Vec::new();
        for relation in order {
            let (_, report) = read(branch, session, unseen(relation)?).await?;
            for (rule, _, _) in set_aside_all(&report.entries()) {
                if !set.contains(&rule) {
                    set.push(rule);
                }
            }
        }
        let p = read(branch, session, unseen("p")?).await?.0;
        let q = read(branch, session, unseen("q")?).await?.0;
        println!(
            "PROBE tie {name}: revision={:?} set aside={:?} p={p:?} q={q:?}",
            branch.revision().map(|r| format!("{r:?}").chars().take(60).collect::<String>()),
            set.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
        outcomes.push((set, p, q));
    }
    println!(
        "PROBE tie: negating={} closing={} BRANCHES {}",
        negating()?.this(),
        closing()?.this(),
        if outcomes[0] == outcomes[1] { "AGREE" } else { "DIVERGE" }
    );
    Ok(())
}

macro_rules! rvf_cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn rvf_long_crossing_cycles() -> Result<()> {
                for links in [50usize, 20, 4] {
                    let $root = $make;
                    let (session, peer) = $session;
                    rvf_long_crossing(&session, &peer, links).await?;
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn rvf_commits_after_pull() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                rvf_commits_after_a_pull(&session, &peer).await
            }

            #[dialog_common::test]
            async fn rvf_tie() -> Result<()> {
                for _ in 0..6 {
                    let $root = $make;
                    let (session, peer) = $session;
                    rvf_two_branches_tie(&session, &peer).await?;
                }
                Ok(())
            }
        }
    };
}

mod rvf {
    use super::*;
    rvf_cases!(volatile, _root = (), test_session_with_peer().await);
    #[cfg(not(target_arch = "wasm32"))]
    rvf_cases!(
        filesystem,
        root = tempfile::tempdir()?,
        filesystem_session_with_peer(root.path()).await?
    );
}
