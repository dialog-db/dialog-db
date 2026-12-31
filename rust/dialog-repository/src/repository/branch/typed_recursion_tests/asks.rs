//! The rows of a cycle of rules keep no fact's cause, or whether it was
//! deduced, and a rule of the cycle picks none of them by an order. A
//! commit over which a rule asks one of these of its own cycle is refused,
//! `RuleError::Unkept`, and writes nothing, whether the rule that asks or
//! one closing the cycle is written last. Where a peer wrote one of them,
//! the last written of the cycle is set aside. That refuses no commit.
//!
//! A rule outside the cycle is not judged here: a pick is made among the
//! rows of the finished cycle, and a read asking the rest is refused itself.
//!
//! What the graph of names clears is checked by the program in every case
//! of this suite (`QueryEnv::assert_judged`).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_query::session::FactDetail;
use serde_json::json;

use super::*;

/// Every detail a stored rule asks of a fact itself. No definition says one
/// that asks its cause, and one that picks reads the relation's concept, whose
/// field picks: [`laid_scenario`] lays both over a read.
const EVERY: [FactDetail; 1] = [FactDetail::Deduced];

/// `to` of an entity from its `from`, the value copied, the read asking
/// `asked` of the fact. A cause is that of an `x/n` of the entity as well: a variable of one place asks for nothing.
fn moving(order: Order, to: &str, from: &str, asked: Option<FactDetail>) -> Result<DeductiveRule> {
    order.rule(copying(to, from, asked))
}

/// [`moving`], which waits for what [`needed`] derives.
fn waiting(order: Order, to: &str, from: &str, asked: Option<FactDetail>) -> Result<DeductiveRule> {
    let (_, needed) = needed()?;
    let rule = copying_beside(to, from, asked, &needed);
    Ok(order.rule(rule)?.needing(vec![needed])?)
}

/// What [`moving`] compiles, reading `needed` beside it.
fn copying_beside(
    to: &str,
    from: &str,
    asked: Option<FactDetail>,
    needed: &str,
) -> serde_json::Value {
    let mut rule = copying(to, from, asked);
    let when = rule["when"].as_array_mut();
    when.expect("premises").push(json!({
        "assert": { "the": { "symbol:": needed }, "cardinality": "many" },
        "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "d" } } }
    }));
    rule
}

/// What [`moving`] compiles.
fn copying(to: &str, from: &str, asked: Option<FactDetail>) -> serde_json::Value {
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut read = json!({
        "assert": { "the": { "symbol:": from }, "cardinality": "many" },
        "where": { "of": var("this"), "is": var("v") }
    });
    let mut beside = json!({
        "assert": { "the": { "symbol:": "x/n" }, "cardinality": "many" },
        "where": { "of": var("this"), "is": var("n") }
    });
    let mut when = Vec::new();
    match asked {
        None => {}
        Some(FactDetail::Cause) => {
            read["where"]["cause"] = var("asked");
            beside["where"]["cause"] = var("asked");
            when.push(beside);
        }
        Some(FactDetail::Deduced) => read["where"]["deduced"] = json!(true),
        Some(FactDetail::Pick) => {
            read["assert"]["pick"] = json!({ "aggregate": "max", "listed": [] });
        }
    }
    when.push(read);
    json!({
        "deduce": [{
            "attribute": { "the": to, "cardinality": "many" },
            "of": var("this"),
            "is": var("v")
        }],
        "when": when
    })
}

/// Commit `rule` on `branch`, and expect the commit refused for it: `asked`
/// is asked of `x/v`, on the cycle of `x/v` and `y/w`, by the rule itself or
/// by the rule held `by`. Nothing is written, and `x/v` answers as before.
async fn refused<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
    asked: FactDetail,
    by: &[&DeductiveRule],
) -> Result<()> {
    let mut by: Vec<Entity> = by.iter().map(|rule| rule.this()).collect();
    by.sort();
    let name = format!("{asked:?}, by {by:?}");
    let before = branch.revision();
    let answers = read(branch, operator, "x/v", None).await?;
    let aside = set_aside(branch, operator).await?;
    let committed = install(branch, operator, &[rule]).await;
    let round = vec![on("x/v")?, on("y/w")?];
    assert!(
        matches!(
            &committed,
            Err(CommitError::InvalidRule {
                rule: named,
                reason: RuleError::Unkept { relation, asked: of, cycle, by: held, .. },
            }) if *named == rule.this()
                && *relation == round[0]
                && *of == asked
                && *cycle == round
                && *held == by
        ),
        "{name}: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "{name}: nothing is written");
    assert_eq!(read(branch, operator, "x/v", None).await?, answers);
    assert_eq!(set_aside(branch, operator).await?, aside, "{name}");
    Ok(())
}

/// A rule of the cycle that asks: refused, and so is the rule that closes the
/// cycle through it.
async fn member_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let base = moving(order, "x/v", "x/n", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    for asked in EVERY {
        let asks = moving(order, "y/w", "x/v", Some(asked))?;
        let branch = seeded(&repo, operator, &format!("last-{asked:?}")).await?;
        install(&branch, operator, &[&base, &back]).await?;
        refused(&branch, operator, &asks, asked, &[]).await?;
        let branch = seeded(&repo, operator, &format!("first-{asked:?}")).await?;
        install(&branch, operator, &[&base, &asks]).await?;
        refused(&branch, operator, &back, asked, &[&asks]).await?;
    }
    Ok(())
}

/// A rule outside the cycle that asks is saved and stays, whichever is written
/// last, and the cycle answers. A pick is made among its finished rows.
async fn outside_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let base = moving(order, "x/v", "x/n", None)?;
    let on = moving(order, "y/w", "x/v", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    for asked in [FactDetail::Deduced, FactDetail::Pick] {
        let asks = moving(order, "z/o", "x/v", Some(asked))?;
        for (at, last) in [&asks, &back].into_iter().enumerate() {
            let branch = seeded(&repo, operator, &format!("{at}-{asked:?}")).await?;
            let other = if at == 0 { &back } else { &asks };
            install(&branch, operator, &[&base, &on, other]).await?;
            install(&branch, operator, &[last]).await?;
            assert!(set_aside(&branch, operator).await?.0.is_empty());
            let answered = ["x/v", "y/w", "z/o"];
            let count = if asked == FactDetail::Pick { 3 } else { 2 };
            for the in &answered[..count] {
                assert_eq!(
                    read(&branch, operator, the, None).await?,
                    vec![row(&alice, "natural:1")],
                    "{asked:?} {at}: {the}"
                );
            }
        }
    }
    Ok(())
}

/// The cycle a rule asks may be closed through a rule that waited for a
/// relation, or the rule that asks waited itself. One the commit withdraws
/// counts for nothing.
async fn found_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (derives, needed) = needed()?;
    let asked = Some(FactDetail::Deduced);
    let base = moving(order, "x/v", "x/n", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    let asks = moving(order, "y/w", "x/v", asked)?;

    // Rules beside the cycle that read it.
    let branch = seeded(&repo, operator, "beside").await?;
    let after = moving(order, "z/p", "y/w", None)?;
    let other = moving(order, "z/q", "x/v", None)?;
    install(&branch, operator, &[&base, &asks, &after, &other]).await?;
    refused(&branch, operator, &back, FactDetail::Deduced, &[&asks]).await?;

    // The cycle is closed by a rule that waited.
    let branch = seeded(&repo, operator, "waiting").await?;
    let waits = waiting(order, "x/v", "y/w", None)?;
    install(&branch, operator, &[&base, &asks]).await?;
    install(&branch, operator, &[&waits]).await?;
    refused(&branch, operator, &derives, FactDetail::Deduced, &[&asks]).await?;

    // The rule that asks waited, and comes into force.
    let branch = seeded(&repo, operator, "waits").await?;
    let waits = waiting(order, "y/w", "x/v", asked)?;
    install(&branch, operator, &[&base, &back]).await?;
    install(&branch, operator, &[&waits]).await?;
    refused(&branch, operator, &derives, FactDetail::Deduced, &[&waits]).await?;

    // A rule that reads what a fold concludes waits for it, and says so or
    // not under one name: the two are one rule that asks.
    let branch = seeded(&repo, operator, "twice").await?;
    let stands = order.rule(copying_beside("y/w", "x/v", asked, &needed))?;
    install(&branch, operator, &[&base, &derives]).await?;
    install(&branch, operator, &[&stands, &waits]).await?;
    assert_eq!(stands.this(), waits.this());
    refused(&branch, operator, &back, FactDetail::Deduced, &[&stands]).await?;

    let branch = seeded(&repo, operator, "withdrawn").await?;
    install(&branch, operator, &[&base, &asks]).await?;
    let transaction = branch.transaction().retract(asks.clone());
    let transaction = transaction.assert(back.clone());
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// One a peer wrote is set aside, and the rest answers. It refuses no commit,
/// not even one writing it again; one asking anew is refused beside it.
async fn arriving_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let base = moving(order, "x/v", "x/n", None)?;
    let on = moving(order, "y/w", "x/v", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    for asked in EVERY {
        let theirs = &moving(order, "y/w", "x/v", Some(asked))?;
        let branch = seeded(&repo, operator, &format!("arriving-{asked:?}")).await?;
        install(&branch, operator, &[&base, &on, &back]).await?;
        plant(&branch, operator, &[theirs]).await?;
        let left_out = async || {
            let (aside, errors) = set_aside(&branch, operator).await?;
            assert_eq!(aside, vec![theirs.this()], "{asked:?}");
            assert!(
                errors.iter().any(|(rule, reason)| {
                    *rule == theirs.this() && reason.starts_with("unkept:")
                }),
                "{errors:?}"
            );
            for the in ["x/v", "y/w"] {
                assert_eq!(
                    read(&branch, operator, the, None).await?,
                    vec![row(&alice, "natural:1")]
                );
            }
            anyhow::Ok(())
        };
        left_out().await?;
        install(&branch, operator, &[theirs]).await?;
        let more = moving(order, "z/p", "x/v", None)?;
        install(&branch, operator, &[&more]).await?;
        left_out().await?;
        let own = moving(order, "x/v", "x/v", Some(FactDetail::Deduced))?;
        refused(&branch, operator, &own, FactDetail::Deduced, &[]).await?;
    }
    Ok(())
}

/// [`copying`] of an entry of the dictionary `app.list`, named as `app.list/`
/// and its key, or of a relation, into the entry under `key`.
fn listing(
    order: Order,
    key: &str,
    from: &str,
    asked: Option<FactDetail>,
) -> Result<DeductiveRule> {
    let mut rule = copying("app.list", from, asked);
    let head = &mut rule["deduce"][0];
    head["attribute"]["the"] = json!({ "domain": "app.list", "keyed": "dictionary" });
    head["key"] = json!({ "text:": key });
    if let Some(entry) = from.strip_prefix("app.list/") {
        let read = rule["when"].as_array_mut().and_then(|when| when.last_mut());
        let read = read.expect("the read of `from`");
        read["assert"]["the"] = json!({ "domain": "app.list", "keyed": "dictionary" });
        read["where"]["key"] = json!({ "text:": entry });
    }
    order.rule(rule)
}

/// The entries of the dictionary `app.list` under `key`, read through the
/// collection: a read of the relation of that name runs none of its rules.
async fn listed<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    key: &str,
) -> Result<Vec<String>> {
    let rows = branch.select(entries(key)?);
    spelled(&rows.perform(operator).try_vec().await?)
}

/// The query of [`listed`].
fn entries(key: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "value": {
        "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many"
    } } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "value"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    let key = Term::Constant(Value::String(key.to_string()));
    terms.insert("value/key".to_string(), key);
    Ok(ConceptQuery { predicate, terms })
}

/// The same of the entries of a keyed collection that are on a cycle: the
/// commit is refused, whether the rule that asks or the one that closes the
/// cycle is written last, and of a peer's rules the last written of the cycle
/// is set aside. Beside a cycle of other entries the same rule is saved, and
/// answers.
async fn entries_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let one = vec![row(&alice, "natural:1")];
    let base = listing(order, "x", "x/n", None)?;
    let on = listing(order, "y", "app.list/z", None)?;
    let back = listing(order, "x", "app.list/y", None)?;
    for asked in [FactDetail::Deduced] {
        let asks = listing(order, "z", "app.list/x", Some(asked))?;
        let name = format!("{asked:?}");

        for (last, held, by) in [
            (&asks, [&base, &on, &back], vec![]),
            (&back, [&base, &on, &asks], vec![asks.this()]),
            (&on, [&base, &back, &asks], vec![asks.this()]),
        ] {
            let branch = format!("{name}-{}", last.this());
            let branch = seeded(&repo, operator, &branch.replace(':', "-")).await?;
            install(&branch, operator, &held).await?;
            let before = branch.revision();
            let refused = install(&branch, operator, &[last]).await;
            assert!(
                matches!(
                    &refused,
                    Err(CommitError::InvalidRule {
                        rule,
                        reason: RuleError::Unkept { asked: of, by: held, .. },
                    }) if *rule == last.this() && *of == asked && *held == by
                ),
                "{name}: {refused:?}"
            );
            assert_eq!(branch.revision(), before, "{name}: nothing is written");
            assert!(set_aside(&branch, operator).await?.0.is_empty(), "{name}");
        }

        let rules = [&base, &on, &back, &asks];
        for first in 0..rules.len() {
            let branch = seeded(&repo, operator, &format!("{name}-peer-{first}")).await?;
            for at in 0..rules.len() {
                plant(&branch, operator, &[rules[(first + at) % rules.len()]]).await?;
            }
            let (aside, errors) = set_aside(&branch, operator).await?;
            let last = (first + rules.len() - 1) % rules.len();
            // The base is of no cycle, so the one before it is the last.
            let last = if last == 0 { &asks } else { rules[last] };
            assert_eq!(aside, vec![last.this()], "{name}, from {first}");
            assert!(
                matches!(errors.as_slice(), [(_, reason)] if reason.starts_with("unkept:")),
                "{errors:?}"
            );
            assert_eq!(listed(&branch, operator, "x").await?, one, "{name}");
            if asked == FactDetail::Deduced {
                let answers = listed(&branch, operator, "z").await?;
                let gone = last.this() == asks.this();
                assert_eq!(answers.is_empty(), gone, "{name}: {answers:?}");
                let derived = listed(&branch, operator, "y").await?;
                let gone = gone || last.this() == on.this();
                assert_eq!(derived.is_empty(), gone, "{name}: {derived:?}");
            }
        }

        let beside = listing(order, "y", "app.list/x", None)?;
        for (at, held) in [
            [&base, &beside, &back, &asks],
            [&asks, &base, &beside, &back],
        ]
        .into_iter()
        .enumerate()
        {
            let branch = seeded(&repo, operator, &format!("{name}-beside-{at}")).await?;
            for rule in held {
                install(&branch, operator, &[rule]).await?;
            }
            assert!(set_aside(&branch, operator).await?.0.is_empty(), "{name}");
            assert_eq!(listed(&branch, operator, "x").await?, one, "{name}");
            assert_eq!(listed(&branch, operator, "y").await?, one, "{name}");
            if asked == FactDetail::Deduced {
                assert_eq!(listed(&branch, operator, "z").await?, one, "{name}");
            }
        }
    }
    Ok(())
}

/// Of a cycle one rule of which asks, a peer's among them, the rule written
/// last is set aside, and of one revision the one of the greatest identity: the
/// same on a replica that held the others first and on one that gets all at
/// once. So a peer that closes such a cycle takes no rule of it out that
/// answered.
async fn revisions_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let one = vec![row(&alice, "natural:1")];
    let base = moving(order, "x/v", "x/n", None)?;
    let on = moving(order, "y/w", "x/v", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    let beside = moving(order, "z/p", "x/v", None)?;
    for asked in EVERY {
        let asks = &moving(order, "y/w", "x/v", Some(asked))?;
        let greatest = match asks.this() > back.this() {
            true => asks,
            false => &back,
        };
        for (case, mine, theirs, last) in [
            ("the peer closes", vec![&on, asks], vec![&back], &back),
            ("the peer asks", vec![&on, &back], vec![asks], asks),
            ("in one", vec![&on], vec![&back, asks], greatest),
        ] {
            let name = format!("{asked:?}, {case}");
            let named = |of: &str| format!("{of}-{name}").replace([' ', ',', '/'], "-");
            let held = seeded(&repo, operator, &named("held")).await?;
            install(&held, operator, &[&base, &beside]).await?;
            for rule in mine {
                install(&held, operator, &[rule]).await?;
            }
            let peers = repo.branch(named("peers").as_str()).open();
            let peers = peers.perform(operator).await?;
            pull(&peers, &held, operator).await?;
            plant(&peers, operator, &theirs).await?;
            pull(&held, &peers, operator).await?;
            let fresh = repo.branch(named("fresh").as_str()).open();
            let fresh = fresh.perform(operator).await?;
            pull(&fresh, &peers, operator).await?;
            for replica in [&held, &peers, &fresh] {
                let (aside, errors) = set_aside(replica, operator).await?;
                assert_eq!(aside, vec![last.this()], "{name}");
                let itself = last.this() == asks.this();
                assert!(
                    matches!(errors.as_slice(), [(_, reason)]
                        if reason.starts_with("unkept:")
                            && itself != reason.contains(&asks.this().to_string())),
                    "{name}: {errors:?}"
                );
                // The cycle's relations by themselves, and through a rule
                // outside it that asks nothing, answer alike.
                for the in ["x/v", "y/w", "z/p"] {
                    assert_eq!(read(replica, operator, the, None).await?, one, "{name}");
                }
            }
        }
    }
    Ok(())
}

/// A rule of a cycle that asks a fact's cause, of a relation or of an entry, or
/// that picks, laid over a read of the cycle: it is left out and reported for
/// that, and the cycle answers. No definition says one that asks a cause, so a
/// branch that holds the cycle refuses it, and sets aside the body an older
/// release stored of it.
async fn laid_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let one = vec![row(&alice, "natural:1")];
    let relations = [
        moving(order, "x/v", "x/n", None)?,
        moving(order, "y/w", "x/v", None)?,
        moving(order, "x/v", "y/w", None)?,
    ];
    let listings = [
        listing(order, "x", "x/n", None)?,
        listing(order, "y", "app.list/x", None)?,
        listing(order, "x", "app.list/y", None)?,
    ];
    let (relation, entry) = (query("y/w", None, None)?, entries("y")?);
    for (name, held, asked, asks, read) in [
        (
            "a cause",
            &relations,
            FactDetail::Cause,
            moving(order, "y/w", "x/v", Some(FactDetail::Cause))?,
            &relation,
        ),
        (
            "an entry's cause",
            &listings,
            FactDetail::Cause,
            listing(order, "y", "app.list/x", Some(FactDetail::Cause))?,
            &entry,
        ),
        (
            "a pick",
            &relations,
            FactDetail::Pick,
            moving(order, "y/w", "x/v", Some(FactDetail::Pick))?.laid(),
            &relation,
        ),
    ] {
        let branch = seeded(&repo, operator, &name.replace([' ', '\''], "-")).await?;
        install(&branch, operator, &held.each_ref()).await?;
        for turn in ["laid alone", "laid beside its body"] {
            let layer = laying(branch.query(), [&asks]);
            let answer = layer.select(read.clone()).perform(operator);
            let report = answer.report();
            assert_eq!(spelled(&answer.try_vec().await?)?, one, "{name}, {turn}");
            let entries = report.entries();
            assert!(
                entries.iter().any(|entry| matches!(
                    entry,
                    Entry::RuleSkipped { rule, reason: RuleError::Unkept { asked: of, .. }, .. }
                        if *rule == asks.this() && *of == asked
                )),
                "{name}, {turn}: {entries:?}"
            );
            if asked == FactDetail::Cause && turn == "laid alone" {
                assert_never_held(&branch, operator, &asks).await?;
                let answer = branch.select(read.clone()).perform(operator);
                assert_eq!(spelled(&answer.try_vec().await?)?, one, "{name}");
                assert!(set_aside(&branch, operator).await?.0.is_empty(), "{name}");
            }
        }
    }
    Ok(())
}

macro_rules! cases {
    ($provider:ident, $setup:ident = $root:expr, $session:expr, { $($name:ident => $scenario:ident,)* }) => {
        mod $provider {
            use super::*;

            $(
                #[dialog_common::test]
                async fn $name() -> Result<()> {
                    let $setup = $root;
                    let (session, peer) = $session;
                    for order in Order::ALL {
                        $scenario(&session, &peer, order).await?;
                    }
                    Ok(())
                }
            )*
        }
    };
}

macro_rules! providers {
    ($cases:tt) => {
        // The volatile provider needs no root.
        cases!(volatile, _root = (), test_session_with_peer().await, $cases);

        // Native only: the filesystem provider is the native one. In the
        // browser a branch is kept in IndexedDB and OPFS, and the web run
        // of the `volatile` cases pins the same scenarios there.
        #[cfg(not(target_arch = "wasm32"))]
        cases!(
            filesystem,
            root = tempfile::tempdir()?,
            filesystem_session_with_peer(root.path()).await?,
            $cases
        );
    };
}

providers!({
    it_refuses_a_rule_of_a_cycle_asking_what_no_row_keeps => member_scenario,
    it_keeps_a_rule_outside_a_cycle_that_asks => outside_scenario,
    it_refuses_a_rule_that_asks_beside_rules_that_wait => found_scenario,
    it_sets_a_peers_rule_that_asks_aside => arriving_scenario,
    it_leaves_out_a_laid_rule_of_a_cycle_that_asks => laid_scenario,
    it_refuses_a_rule_asking_an_entry_of_a_cycle => entries_scenario,
    it_sets_the_same_rule_aside_on_every_replica_where_one_asks => revisions_scenario,
});
