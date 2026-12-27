//! The rows of a cycle of rules keep no fact's cause, or whether it was
//! deduced, and a rule of the cycle picks none of them by an order. A
//! commit over which a rule asks a relation on a cycle one of these is
//! refused, `RuleError::Unkept`, and writes nothing, whether the rule that
//! asks or one closing the cycle is written last. Where a peer wrote one of
//! them and the rule that asks is one of the cycle, the last written is set
//! aside; one outside it is itself. That refuses no commit.
//!
//! What the graph of names clears is checked by the program in every case
//! of this suite (`QueryEnv::assert_judged`).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_query::session::FactDetail;
use serde_json::json;

use super::*;

/// Every detail a read may ask of a fact.
const EVERY: [FactDetail; 3] = [FactDetail::Cause, FactDetail::Deduced, FactDetail::Pick];

/// `to` of an entity from its `from`, the value copied, the read asking
/// `asked` of the fact. A cause is that of an `x/n` of the entity as well: a variable of one place asks for nothing.
fn moving(order: Order, to: &str, from: &str, asked: Option<FactDetail>) -> Result<DeductiveRule> {
    order.rule(copying(to, from, asked))
}

/// [`moving`], which waits for `q/d`.
fn waiting(order: Order, to: &str, from: &str, asked: Option<FactDetail>) -> Result<DeductiveRule> {
    let rule = copying_beside(to, from, asked);
    Ok(order.rule(rule)?.needing(vec!["q/d".to_string()])?)
}

/// What [`moving`] compiles, reading `q/d` beside it.
fn copying_beside(to: &str, from: &str, asked: Option<FactDetail>) -> serde_json::Value {
    let mut rule = copying(to, from, asked);
    let when = rule["when"].as_array_mut();
    when.expect("premises").push(json!({
        "assert": { "the": { "symbol:": "q/d" }, "cardinality": "many" },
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

/// A rule outside the cycle that asks: the same, but for a pick, which is
/// made among the rows of the finished cycle.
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
    for asked in EVERY {
        let asks = moving(order, "z/o", "x/v", Some(asked))?;
        let last = seeded(&repo, operator, &format!("last-{asked:?}")).await?;
        install(&last, operator, &[&base, &on, &back]).await?;
        let first = seeded(&repo, operator, &format!("first-{asked:?}")).await?;
        install(&first, operator, &[&base, &on, &asks]).await?;
        if asked != FactDetail::Pick {
            refused(&last, operator, &asks, asked, &[]).await?;
            refused(&first, operator, &back, asked, &[&asks]).await?;
            continue;
        }
        install(&last, operator, &[&asks]).await?;
        install(&first, operator, &[&back]).await?;
        for branch in [&last, &first] {
            assert_eq!(
                read(branch, operator, "z/o", None).await?,
                vec![row(&alice, "natural:1")]
            );
        }
    }
    Ok(())
}

/// A rule that asks may be reached through others alone, or wait for a
/// relation: it is found by what it reads. One the commit withdraws counts for
/// nothing.
async fn found_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let cause = Some(FactDetail::Cause);
    let base = moving(order, "x/v", "x/n", None)?;
    let on = moving(order, "y/w", "x/v", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    let asks = moving(order, "z/o", "x/v", cause)?;

    // Rules that lead to what is asked of, and rules the asking one leads to.
    let branch = seeded(&repo, operator, "beside").await?;
    let after = moving(order, "z/p", "z/o", None)?;
    let other = moving(order, "z/q", "x/v", None)?;
    install(&branch, operator, &[&base, &on, &asks, &after, &other]).await?;
    refused(&branch, operator, &back, FactDetail::Cause, &[&asks]).await?;

    // The cycle is closed by a rule that waited.
    let branch = seeded(&repo, operator, "waiting").await?;
    let waits = waiting(order, "x/v", "y/w", None)?;
    install(&branch, operator, &[&base, &on, &asks]).await?;
    install(&branch, operator, &[&waits]).await?;
    let derives = moving(order, "q/d", "x/s", None)?;
    refused(&branch, operator, &derives, FactDetail::Cause, &[&asks]).await?;

    // The rule that asks waited, and comes into force.
    let branch = seeded(&repo, operator, "waits").await?;
    let waits = waiting(order, "z/o", "x/v", cause)?;
    install(&branch, operator, &[&base, &on, &back]).await?;
    install(&branch, operator, &[&waits]).await?;
    refused(&branch, operator, &derives, FactDetail::Cause, &[&waits]).await?;

    // Two rules held apart, one of which waited, are one that asks.
    let branch = seeded(&repo, operator, "twice").await?;
    let stands = order.rule(copying_beside("z/o", "x/v", cause))?;
    install(&branch, operator, &[&base, &on, &derives]).await?;
    install(&branch, operator, &[&stands, &waits]).await?;
    let both = &[&stands, &waits];
    refused(&branch, operator, &back, FactDetail::Cause, both).await?;

    let branch = seeded(&repo, operator, "withdrawn").await?;
    install(&branch, operator, &[&base, &on, &asks]).await?;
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
        let inside = moving(order, "y/w", "x/v", Some(asked))?;
        let outside = moving(order, "z/o", "x/v", Some(asked))?;
        let mut theirs = vec![inside];
        if asked != FactDetail::Pick {
            theirs.push(outside);
        }
        for (at, theirs) in theirs.iter().enumerate() {
            let branch = seeded(&repo, operator, &format!("arriving-{asked:?}-{at}")).await?;
            install(&branch, operator, &[&base, &on, &back]).await?;
            plant(&branch, operator, &[theirs]).await?;
            let left_out = async || {
                let (aside, errors) = set_aside(&branch, operator).await?;
                assert_eq!(aside, vec![theirs.this()], "{asked:?} {at}");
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
            let own = moving(order, "z/q", "x/v", Some(FactDetail::Cause))?;
            refused(&branch, operator, &own, FactDetail::Cause, &[]).await?;
        }
    }
    Ok(())
}

/// [`copying`] of an entry of the dictionary `app.list`, or of a relation,
/// into another: `Err` the name of a relation, `Ok` the key of an entry.
fn listing(
    order: Order,
    to: Result<&str, &str>,
    from: &str,
    asked: Option<FactDetail>,
) -> Result<DeductiveRule> {
    let mut rule = copying(to.unwrap_or_else(|relation| relation), from, asked);
    if let Ok(key) = to {
        let head = &mut rule["deduce"][0];
        head["attribute"]["the"] = json!({ "domain": "app.list", "keyed": "dictionary" });
        head["key"] = json!({ "text:": key });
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
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "value": {
        "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many"
    } } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "value"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    let key = Term::Constant(Value::String(key.to_string()));
    terms.insert("value/key".to_string(), key);
    let rows = branch.select(ConceptQuery { predicate, terms });
    spelled(&rows.perform(operator).try_vec().await?)
}

/// The same of the entries of a keyed collection that are on a cycle: the
/// commit is refused, whether the rule that asks or the one that closes the
/// cycle is written last, and of a peer's rules one is set aside: the one
/// that asks from outside, or the last written of the cycle.
async fn entries_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let one = vec![row(&alice, "natural:1")];
    let base = listing(order, Ok("x"), "x/n", None)?;
    let on = listing(order, Ok("y"), "app.list/x", None)?;
    let back = listing(order, Ok("x"), "app.list/y", None)?;
    for asked in [FactDetail::Cause, FactDetail::Deduced] {
        for (at, to) in [Err("z/o"), Ok("z")].into_iter().enumerate() {
            let asks = listing(order, to, "app.list/x", Some(asked))?;
            let name = format!("{asked:?}-{at}");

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
                let last = match (to, last) {
                    (Err(_), _) | (_, 0) => &asks,
                    _ => rules[last],
                };
                assert_eq!(aside, vec![last.this()], "{name}, from {first}");
                assert!(
                    matches!(errors.as_slice(), [(_, reason)] if reason.starts_with("unkept:")),
                    "{errors:?}"
                );
                assert_eq!(listed(&branch, operator, "x").await?, one, "{name}");
                let derived = listed(&branch, operator, "y").await?;
                let gone = last.this() == on.this();
                assert_eq!(derived.is_empty(), gone, "{name}: {derived:?}");
                if asked == FactDetail::Deduced {
                    let answers = match to {
                        Ok(key) => listed(&branch, operator, key).await?,
                        Err(relation) => read(&branch, operator, relation, None).await?,
                    };
                    let gone = last.this() == asks.this();
                    assert_eq!(answers.is_empty(), gone, "{name}: {answers:?}");
                }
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
///
/// One that asks from outside is set aside itself, whichever is written last:
/// a read of the cycle's relation does not know of it, and has to answer the
/// same to it.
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
        for outside in [true, false] {
            // A pick is made outside a cycle.
            if outside && asked == FactDetail::Pick {
                continue;
            }
            let to = if outside { "z/o" } else { "y/w" };
            let asks = &moving(order, to, "x/v", Some(asked))?;
            let greatest = match asks.this() > back.this() {
                true => asks,
                false => &back,
            };
            for (case, mine, theirs, last) in [
                ("the peer opens it", vec![&back, asks], vec![&on], &on),
                ("the peer closes", vec![&on, asks], vec![&back], &back),
                ("the peer asks", vec![&on, &back], vec![asks], asks),
                ("in one", vec![&on], vec![&back, asks], greatest),
            ] {
                // Inside, that commit is refused, as `member_scenario` pins.
                if !outside && case == "the peer opens it" {
                    continue;
                }
                let closer = if case == "the peer opens it" {
                    &on
                } else {
                    &back
                };
                let last = if outside { asks } else { last };
                let name = format!("{asked:?} into {to}, {case}");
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
                                && itself != reason.contains(&asks.this().to_string())
                                && outside == reason.contains(&closer.this().to_string())),
                        "{name}: {errors:?}"
                    );
                    // The cycle's relations by themselves, and through a rule
                    // outside it that asks nothing, answer alike.
                    for the in ["x/v", "y/w", "z/p"] {
                        assert_eq!(read(replica, operator, the, None).await?, one, "{name}");
                    }
                    let outside = read(replica, operator, "z/o", None).await?;
                    assert!(outside.is_empty(), "{name}: {outside:?}");
                }
            }
        }
    }
    Ok(())
}

/// A rule that asks a cycle from outside goes only where that cycle is there
/// without the others that go. Of cycles in a row, each closed by a rule that
/// asks the one before, the first of those rules goes and takes its cycle
/// along, so the next stands and closes a cycle, and the one after goes: in
/// whichever order they were written, on every replica. A commit of a rule that
/// asks a cycle that is gone so is taken.
async fn in_a_row_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    // A rule that closes the cycle of `to` and `from`, and asks `of`.
    let closing = |to: &str, from: &str, of: &str| {
        let mut rule = copying(to, from, None);
        let premises = rule["when"].as_array_mut().expect("premises");
        premises.push(json!({
            "assert": { "the": { "symbol:": of }, "cardinality": "many" },
            "where": {
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "asked" } },
                "deduced": true
            }
        }));
        order.rule(rule)
    };
    let base = [
        moving(order, "p/a", "x/n", None)?,
        moving(order, "p/b", "p/a", None)?,
        moving(order, "p/a", "p/b", None)?,
        moving(order, "p/c", "x/n", None)?,
        moving(order, "p/c", "p/d", None)?,
        moving(order, "p/e", "x/n", None)?,
        moving(order, "p/e", "p/f", None)?,
    ];
    let base: Vec<_> = base.iter().collect();
    let deduced = Some(FactDetail::Deduced);
    let first = closing("p/d", "p/c", "p/a")?;
    let second = closing("p/f", "p/e", "p/c")?;
    let beside = moving(order, "z/o", "p/c", deduced)?;
    let last = moving(order, "z/o", "p/e", deduced)?;
    // A cycle that closes over a rule of its own that asks: of these the last
    // written goes, `p/h` or `p/g`, and `z/q`, which asks that cycle from
    // outside, stays.
    let inside = moving(order, "p/h", "p/g", deduced)?;
    let closes = moving(order, "p/g", "p/h", None)?;
    let stays = moving(order, "z/q", "p/g", deduced)?;
    let goes = moving(order, "z/o", "p/a", deduced)?;
    for (at, last) in [&inside, &closes].into_iter().enumerate() {
        let other = if at == 0 { &closes } else { &inside };
        for (from, written) in [
            [&stays, &goes, other, last],
            [other, &stays, last, &goes],
            [other, last, &goes, &stays],
        ]
        .into_iter()
        .enumerate()
        {
            let held = seeded(&repo, operator, &format!("both-{at}-{from}")).await?;
            install(&held, operator, &base).await?;
            let peers = repo
                .branch(format!("both-peers-{at}-{from}").as_str())
                .open();
            let peers = peers.perform(operator).await?;
            pull(&peers, &held, operator).await?;
            for rule in written {
                plant(&peers, operator, &[rule]).await?;
                pull(&held, &peers, operator).await?;
            }
            let fresh = repo
                .branch(format!("both-fresh-{at}-{from}").as_str())
                .open();
            let fresh = fresh.perform(operator).await?;
            pull(&fresh, &peers, operator).await?;
            let mut gone = vec![last.this(), goes.this()];
            gone.sort();
            for replica in [&held, &peers, &fresh] {
                let (mut aside, _) = set_aside(replica, operator).await?;
                aside.sort();
                assert_eq!(aside, gone, "{at} {from}");
            }
        }
    }

    let two = [&first, &beside];
    let three = [&first, &second, &last];
    let programs: [(&[&DeductiveRule], Vec<&DeductiveRule>); 2] =
        [(&two, vec![&first]), (&three, vec![&first, &last])];
    for (at, (rules, goes)) in programs.into_iter().enumerate() {
        let mut goes: Vec<Entity> = goes.iter().map(|rule| rule.this()).collect();
        goes.sort();
        let turns = (0..rules.len()).flat_map(|from| [(from, false), (from, true)]);
        for (from, back) in turns {
            let mut written = rules.to_vec();
            written.rotate_left(from);
            if back {
                written.reverse();
            }
            let name = format!("{at}-{from}-{back}");
            let held = seeded(&repo, operator, &format!("held-{name}")).await?;
            install(&held, operator, &base).await?;
            let peers = repo.branch(format!("peers-{name}").as_str()).open();
            let peers = peers.perform(operator).await?;
            pull(&peers, &held, operator).await?;
            for rule in written {
                plant(&peers, operator, &[rule]).await?;
                pull(&held, &peers, operator).await?;
            }
            let fresh = repo.branch(format!("fresh-{name}").as_str()).open();
            let fresh = fresh.perform(operator).await?;
            pull(&fresh, &peers, operator).await?;
            for replica in [&held, &peers, &fresh] {
                let (mut aside, _) = set_aside(replica, operator).await?;
                aside.sort();
                assert_eq!(aside, goes, "{name}");
                let outside = read(replica, operator, "z/o", None).await?;
                assert_eq!(outside.is_empty(), at == 1, "{name}: {outside:?}");
            }
        }
    }

    let branch = seeded(&repo, operator, "saved").await?;
    install(&branch, operator, &base).await?;
    plant(&branch, operator, &[&first]).await?;
    install(&branch, operator, &[&beside]).await?;
    assert!(!read(&branch, operator, "z/o", None).await?.is_empty());
    let (aside, _) = set_aside(&branch, operator).await?;
    assert_eq!(aside, vec![first.this()]);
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
    it_refuses_a_rule_outside_a_cycle_asking_what_no_row_keeps => outside_scenario,
    it_finds_the_rule_that_asks_by_what_it_reads => found_scenario,
    it_sets_a_peers_rule_that_asks_aside => arriving_scenario,
    it_refuses_a_rule_asking_an_entry_of_a_cycle => entries_scenario,
    it_sets_the_same_rule_aside_on_every_replica_where_one_asks => revisions_scenario,
    it_keeps_a_rule_that_asks_a_cycle_gone_with_another_that_asks => in_a_row_scenario,
});
