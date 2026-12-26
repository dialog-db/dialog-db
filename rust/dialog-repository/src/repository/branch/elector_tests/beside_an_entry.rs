//! An elector whose rule reads an entry of a keyed collection, or concludes
//! one, beside a rule of another entry of it.

use std::slice::from_ref;

use super::*;
use crate::{CommitError, RuleError};

/// `(?p :app/top ?t)` for each `e/at`, electing as `apply` says, where
/// `:app.best/z` holds something.
fn top_with_an_entry(apply: &str) -> Result<DeductiveRule> {
    let z = json!({
        "assert": { "the": best(), "cardinality": "one" },
        "where": { "of": variable("p"), "is": variable("u"), "key": { "text:": "z" } }
    });
    rule(
        json!({
            "attribute": { "the": "app/top", "cardinality": "one" },
            "of": variable("p"),
            "is": variable("t"),
            "elect": { "apply": apply }
        }),
        vec![each("e/at", "t"), z],
    )
}

/// The entry `key` of the collection, for each `from`.
fn entry_of(key: &str, elect: Option<&str>, from: &str) -> Result<DeductiveRule> {
    entry(json!({ "text:": key }), elect, vec![each(from, "t")])
}

/// `app/top`, read by a premise under one and by a concept that names its
/// field otherwise.
async fn tops<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<[Vec<u128>; 2]> {
    let named = Premise::Assert(serde_json::from_value::<Proposition>(json!({
        "assert": { "with": { "summit": { "the": "app/top", "cardinality": "one" } } },
        "where": { "this": variable("p"), "summit": variable("value") }
    }))?);
    let named = PremiseQuery::new(vec![named], ["p", "value"])?.this("p")?;
    Ok([
        numbers(branch, session, read("app/top")?).await?,
        numbers(branch, session, named).await?,
    ])
}

/// How `rules` reach `branch`: each in a commit, all in one, or as a peer's.
#[derive(Clone, Copy, Debug)]
enum Arrival {
    Each,
    Together,
    Peer,
}

const ARRIVALS: [Arrival; 3] = [Arrival::Each, Arrival::Together, Arrival::Peer];

async fn land<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
    arrival: Arrival,
) -> Result<Result<(), CommitError>> {
    let commits: Vec<&[DeductiveRule]> = match arrival {
        Arrival::Each => rules.chunks(1).collect(),
        Arrival::Together => vec![rules],
        Arrival::Peer => {
            arriving(branch, session, rules).await?;
            branch.refresh(session).await?;
            return Ok(Ok(()));
        }
    };
    for commit in commits {
        let mut transaction = branch.transaction();
        for rule in commit {
            transaction = transaction.assert(rule);
        }
        if let Err(refused) = transaction.commit().publish().perform(session).await {
            return Ok(Err(refused));
        }
    }
    Ok(Ok(()))
}

/// A rule of another entry of a collection says nothing of how a rule that
/// reads an entry of it elects.
async fn elects_beside_an_entry<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    for (apply, expected) in [("max", 5), ("min", 1)] {
        let elector = top_with_an_entry(apply)?;
        let beside = entry_of("x", None, "p/lo")?;
        for (order, rules) in [
            ("alone", vec![elector.clone()]),
            ("elector first", vec![elector.clone(), beside.clone()]),
            ("elector last", vec![beside, elector]),
        ] {
            for arrival in ARRIVALS {
                let why = format!("{apply}, {order}, {arrival:?}");
                let branch = repo.branch(why.replace([',', ' '], "-").as_str());
                let branch = branch.open().perform(session).await?;
                // Not in order, so that the newest is neither.
                write(&branch, session, &[("e/at", 1)]).await?;
                write(&branch, session, &[("e/at", 5), ("p/lo", 7)]).await?;
                write(&branch, session, &[("e/at", 3), ("app.best/z", 4)]).await?;
                land(&branch, session, &rules, arrival).await??;
                assert_eq!(
                    tops(&branch, session).await?,
                    [vec![expected], vec![expected]],
                    "{why}"
                );
                assert_eq!(set_aside(&branch, session).await?, 0, "{why}");
            }
        }
    }
    Ok(())
}

/// An elector that reads what it elects is seen to, whether or not a rule
/// derives another entry of a collection its rule reads.
async fn refuses_beside_an_entry<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let itself = rule(
        json!({
            "attribute": { "the": "app/top", "cardinality": "one" },
            "of": variable("p"),
            "is": variable("t"),
            "elect": { "apply": "max" }
        }),
        vec![
            one("app/top", variable("t")),
            json!({
                "assert": { "the": best(), "cardinality": "one" },
                "where": { "of": variable("p"), "is": variable("u"), "key": { "text:": "z" } }
            }),
        ],
    )?;
    let beside = entry_of("x", None, "p/lo")?;
    for (order, rules) in [
        ("alone", vec![itself.clone()]),
        ("elector first", vec![itself.clone(), beside.clone()]),
        ("elector last", vec![beside, itself.clone()]),
    ] {
        for arrival in ARRIVALS {
            let why = format!("{order}, {arrival:?}");
            let branch = repo.branch(why.replace([',', ' '], "-").as_str());
            let branch = branch.open().perform(session).await?;
            let landed = land(&branch, session, &rules, arrival).await?;
            match arrival {
                Arrival::Peer => {
                    assert_eq!(
                        rules_set_aside(&branch, session).await?,
                        [itself.this()],
                        "{why}"
                    );
                }
                _ => assert!(
                    matches!(
                        &landed,
                        Err(CommitError::InvalidRule {
                            rule,
                            reason: RuleError::ElectedRecursion { .. },
                        }) if *rule == itself.this()
                    ),
                    "{why}: {landed:?}"
                ),
            }
        }
    }
    Ok(())
}

/// An entry that elects, read by the rule of every entry of its collection:
/// the elector is on a loop through the entries that rule concludes. A
/// commit is refused, and a peer's rules leave the branch working. Both
/// went on without end.
async fn ends_over_the_rule_of_every_entry<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let greatest = entry_of("z", Some("max"), "e/at")?;
    let every = entry(
        variable("k"),
        None,
        vec![
            best_of("p", "z"),
            json!({
                "assert": { "the": { "symbol:": "p/key" }, "cardinality": "many" },
                "where": { "of": variable("p"), "is": variable("k") }
            }),
        ],
    )?;
    let key = AttributeStatement {
        is: Value::String("y".into()),
        ..claim("p/key", 0)?
    };
    for (order, rules) in [
        ("elector first", [greatest.clone(), every.clone()]),
        ("elector last", [every, greatest]),
    ] {
        for arrival in ARRIVALS {
            let why = format!("{order}, {arrival:?}");
            let name = why.replace([',', ' '], "-");
            let branch = repo.branch(name.as_str()).open().perform(session).await?;
            write(&branch, session, &FACTS).await?;
            let landed = land(&branch, session, &rules, arrival).await?;
            if !matches!(arrival, Arrival::Peer) {
                assert!(
                    matches!(
                        &landed,
                        Err(CommitError::InvalidRule {
                            reason: RuleError::ElectedRecursion { .. },
                            ..
                        })
                    ),
                    "{why}: {landed:?}"
                );
                continue;
            }
            // The branch opens, and one of the two is reported.
            let branch = repo.branch(name.as_str()).open().perform(session).await?;
            let aside = rules_set_aside(&branch, session).await?;
            assert_eq!(aside.len(), 1, "{why}");
            assert!(rules.iter().any(|rule| rule.this() == aside[0]), "{why}");
            // What does not read the collection answers as before, and
            // commits land, a rule of another entry's among them.
            branch
                .transaction()
                .assert(key.clone())
                .commit()
                .publish()
                .perform(session)
                .await?;
            install(&branch, session, from_ref(&top("max")?)).await?;
            assert_eq!(
                numbers(&branch, session, read("app/top")?).await?,
                [5],
                "{why}"
            );
            install(&branch, session, &[entry_of("x", None, "p/dflt")?]).await?;
            assert_eq!(entries(&branch, session, "x").await?, first(2), "{why}");
            assert_eq!(set_aside(&branch, session).await?, 1, "{why}");
        }
    }
    Ok(())
}

/// A rule that elects at each key it binds ranks every entry, one on a loop
/// too, whether or not another entry elects by a rule of its own: a commit is
/// refused, and of a peer's rules the last that closes the loop is set aside:
/// the entry's own rule or the one that elects at each key, whichever arrived
/// after the other. With all three kept the entry had the newest.
async fn elects_every_entry_beside_one<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let z = entry_of("z", Some("max"), "r/d")?;
    let mut itself = best_of("p", "x");
    itself["assert"]["cardinality"] = json!("many");
    let itself = entry(json!({ "text:": "x" }), None, vec![itself])?;
    let every = entry(
        variable("k"),
        Some("max"),
        vec![
            each("r/c", "t"),
            json!({
                "assert": { "the": { "symbol:": "p/key" }, "cardinality": "many" },
                "where": { "of": variable("p"), "is": variable("k") }
            }),
        ],
    )?;
    let key = AttributeStatement {
        is: Value::String("x".into()),
        ..claim("p/key", 0)?
    };
    for (at, order) in orders(&[z, itself.clone(), every.clone()])
        .into_iter()
        .enumerate()
    {
        for arrival in ARRIVALS {
            let why = format!("{at}, {arrival:?}");
            let name = why.replace(", ", "-");
            let branch = repo.branch(name.as_str()).open().perform(session).await?;
            for fact in [("r/c", 4), ("r/c", 9), ("r/c", 6), ("r/d", 2)] {
                write(&branch, session, &[fact]).await?;
            }
            write(&branch, session, &[("app.best/x", 7)]).await?;
            branch
                .transaction()
                .assert(key.clone())
                .commit()
                .publish()
                .perform(session)
                .await?;
            let landed = land(&branch, session, &order, arrival).await?;
            if !matches!(arrival, Arrival::Peer) {
                assert!(
                    matches!(
                        &landed,
                        Err(CommitError::InvalidRule {
                            reason: RuleError::ElectedRecursion { .. },
                            ..
                        })
                    ),
                    "{why}: {landed:?}"
                );
                continue;
            }
            let last = order
                .iter()
                .map(DeductiveRule::this)
                .rfind(|rule| [itself.this(), every.this()].contains(rule))
                .expect("both are in every order");
            // Left alone, the entry's own rule gives what is stored.
            let greatest = if last == itself.this() { 9 } else { 7 };
            let aside = rules_set_aside(&branch, session).await?;
            assert_eq!(aside, [last], "{why}");
            assert_eq!(
                entries(&branch, session, "x").await?,
                first(greatest),
                "{why}"
            );
            assert_eq!(entries(&branch, session, "z").await?, first(2), "{why}");
        }
    }
    Ok(())
}

/// The keys of the collection holding `is`, read as `declared`, and what each
/// was read as.
async fn holding<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    declared: Option<&str>,
    is: Json,
) -> Result<Vec<String>> {
    let mut field = json!({ "the": best(), "cardinality": "one" });
    if let Some(declared) = declared {
        field["as"] = json!(declared);
    }
    let constant = is.get("?").is_none();
    let premise = json!({
        "assert": { "with": { "value": field } },
        "where": { "this": variable("p"), "value": is, "value/key": variable("key") }
    });
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(premise)?);
    // A number written out binds nothing to select.
    let selected = ["p", "key", "value"];
    let selected = &selected[..if constant { 2 } else { 3 }];
    let query = PremiseQuery::new(vec![premise], selected.iter().copied())?.this("p")?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut found: Vec<String> = rows
        .iter()
        .map(|row| format!("{:?} {:?}", row.get("key"), row.get("value")))
        .collect();
    found.sort();
    Ok(found)
}

/// An entry an elector gives answers a number as it does where no loop of
/// rules is beside it: one written out is met by the number the elector
/// elected, and not by what the type of the read makes of it.
async fn meets_the_number_elected<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let z = entry_of("z", Some("max"), "e/at")?;
    let plain = entry_of("x", None, "p/lo")?;
    // `x` and `y` read each other, so the collection is on a cycle.
    let there = entry(json!({ "text:": "y" }), None, vec![best_of("p", "x")])?;
    let back = entry(json!({ "text:": "x" }), None, vec![best_of("p", "y")])?;
    let apart = repo.branch("apart").open().perform(session).await?;
    let looped = repo.branch("looped").open().perform(session).await?;
    let float = |the: &str, is: f64| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            is: Value::Float(is),
            ..claim(the, 0)?
        })
    };
    for branch in [&apart, &looped] {
        for (the, is) in [("e/at", 1.5), ("e/at", 3.75), ("e/at", 3.25), ("p/lo", 2.5)] {
            branch
                .transaction()
                .assert(float(the, is)?)
                .commit()
                .publish()
                .perform(session)
                .await?;
        }
        install(branch, session, &[z.clone(), plain.clone(), there.clone()]).await?;
    }
    install(&looped, session, &[back]).await?;
    assert_eq!(set_aside(&looped, session).await?, 0);

    let mut met = 0;
    for declared in [
        None,
        Some("float:"),
        Some("integer:"),
        Some("natural:"),
        Some("decimal:1"),
    ] {
        for is in [
            variable("value"),
            json!({ "float:": 3.75 }),
            json!({ "float:": 3.25 }),
            json!({ "natural:": 3 }),
            json!({ "natural:": 4 }),
            json!({ "float:": 2.5 }),
        ] {
            let why = format!("{declared:?} {is}");
            let expected = holding(&apart, session, declared, is.clone()).await?;
            assert_eq!(
                holding(&looped, session, declared, is).await?,
                expected,
                "{why}"
            );
            met += expected.len();
        }
    }
    assert!(met > 6, "the reads meet something: {met}");
    let written = json!({ "float:": 3.75 });
    let found = holding(&looped, session, None, written).await?;
    assert_eq!(found.len(), 1, "the greatest: {found:?}");
    Ok(())
}

/// The entry `z` that elects, as a field of a concept of several fields that
/// a rule of another entry is concluded from, so that the concept and the
/// collection are on a loop and `z` is not.
async fn elects_in_a_concept_on_a_loop<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let whole = |key: &str, value: &str| {
        json!({
            "assert": { "with": {
                "mark": { "the": "app/mark", "cardinality": "one" },
                "best": { "the": best(), "cardinality": "one" }
            } },
            "where": {
                "this": variable("p"),
                "mark": variable("m"),
                "best": variable(value),
                "best/key": { "text:": key }
            }
        })
    };
    let asked = |key: &str| -> Result<PremiseQuery> {
        let premise = Premise::Assert(serde_json::from_value::<Proposition>(whole(key, "value"))?);
        Ok(PremiseQuery::new(vec![premise], ["p", "value"])?.this("p")?)
    };
    for (apply, expected) in [("max", 5), ("min", 1)] {
        let z = entry_of("z", Some(apply), "e/at")?;
        let x = entry(json!({ "text:": "x" }), None, vec![whole("y", "t")])?;
        for (order, rules) in [
            ("no loop", vec![z.clone()]),
            ("elector first", vec![z.clone(), x.clone()]),
            ("elector last", vec![x, z]),
        ] {
            for arrival in ARRIVALS {
                let why = format!("{apply}, {order}, {arrival:?}");
                let branch = repo.branch(why.replace([',', ' '], "-").as_str());
                let branch = branch.open().perform(session).await?;
                // Not in order, so that the newest is neither.
                write(&branch, session, &[("e/at", 1), ("app/mark", 1)]).await?;
                write(&branch, session, &[("e/at", 5), ("app.best/y", 7)]).await?;
                write(&branch, session, &[("e/at", 3)]).await?;
                land(&branch, session, &rules, arrival).await??;
                assert_eq!(
                    numbers(&branch, session, asked("z")?).await?,
                    vec![expected],
                    "{why}"
                );
                assert_eq!(
                    entries(&branch, session, "z").await?,
                    first(expected),
                    "{why}"
                );
                assert_eq!(set_aside(&branch, session).await?, 0, "{why}");
            }
        }
    }
    Ok(())
}

/// The entry `z`, or a relation of its own, that elects what `y` holds,
/// beside a rule of `x` that reads it and every entry: `x` and the collection
/// are on a loop, and what elects and the `y` it reads are not, whatever rule
/// `y` has. So the rules land in every order, whichever of them came first.
async fn elects_what_another_entry_holds<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let every = || {
        json!({
            "assert": { "the": best(), "cardinality": "many" },
            "where": { "of": variable("p"), "is": variable("t"), "key": variable("k") }
        })
    };
    let x = |reads: Vec<Json>| entry(json!({ "text:": "x" }), None, reads);
    let z = entry(
        json!({ "text:": "z" }),
        Some("max"),
        vec![best_of("p", "y")],
    )?;
    let top = rule(
        json!({
            "attribute": { "the": "app/top", "cardinality": "one" },
            "of": variable("p"),
            "is": variable("t"),
            "elect": { "apply": "max" }
        }),
        vec![best_of("p", "y")],
    )?;
    let electing = [
        ("entry", [z, x(vec![every()])?]),
        ("relation", [top, x(vec![every(), each("app/top", "u")])?]),
    ];
    for (elects, on_loop) in &electing {
        for (of, y, expected) in [
            ("stored", None, 4),
            ("derived", Some(entry_of("y", None, "e/at")?), 3),
            ("elected", Some(entry_of("y", Some("max"), "e/at")?), 5),
        ] {
            let rules: Vec<_> = on_loop.iter().cloned().chain(y).collect();
            let mut copied = None;
            for (at, order) in orders(&rules).iter().enumerate() {
                for arrival in ARRIVALS {
                    let why = format!("{elects}, {of}, {at}, {arrival:?}");
                    let branch = repo.branch(why.replace(", ", "-").as_str());
                    let branch = branch.open().perform(session).await?;
                    write(&branch, session, &[("app.best/y", 4)]).await?;
                    for at in [1, 5, 3] {
                        write(&branch, session, &[("e/at", at)]).await?;
                    }
                    land(&branch, session, order, arrival).await??;
                    assert_eq!(set_aside(&branch, session).await?, 0, "{why}");
                    let found = entries(&branch, session, "y").await?;
                    assert_eq!(found, first(expected), "{why}");
                    if *elects == "entry" {
                        let found = entries(&branch, session, "z").await?;
                        assert_eq!(found, first(expected), "{why}");
                    } else {
                        let found = tops(&branch, session).await?;
                        assert_eq!(found, [vec![expected], vec![expected]], "{why}");
                    }
                    let found = entries(&branch, session, "x").await?;
                    assert_eq!(found.len(), 1, "{why}: {found:?}");
                    assert_eq!(*copied.get_or_insert(found.clone()), found, "{why}");
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_elects_what_another_entry_holds_beside_a_loop() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    elects_what_another_entry_holds(&session, &peer).await
}

#[dialog_common::test]
async fn it_elects_an_entry_in_a_concept_on_a_loop() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    elects_in_a_concept_on_a_loop(&session, &peer).await
}

#[dialog_common::test]
async fn it_meets_the_number_elected_beside_a_loop() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    meets_the_number_elected(&session, &peer).await
}

#[dialog_common::test]
async fn it_elects_every_entry_beside_one_that_elects() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    elects_every_entry_beside_one(&session, &peer).await
}

#[dialog_common::test]
async fn it_elects_beside_a_rule_of_another_entry() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    elects_beside_an_entry(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_an_elector_reading_itself_beside_a_rule_of_another_entry() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refuses_beside_an_entry(&session, &peer).await
}

#[dialog_common::test]
async fn it_ends_over_a_rule_of_every_entry_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    ends_over_the_rule_of_every_entry(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_ends_over_a_rule_of_every_entry_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_ends_over_a_rule_of_every_entry_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    ends_over_the_rule_of_every_entry(&session, &peer).await
}
