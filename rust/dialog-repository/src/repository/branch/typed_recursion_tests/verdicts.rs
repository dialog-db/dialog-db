//! That a verdict on a commit follows from the rules in force before and
//! after it, and from nothing else: not the order or the split into
//! commits they were written in, not a rule that does not resolve, not a
//! rule out of force, and not how many attributes a rule concludes. And
//! that what is reported as set aside is what no read answers.
//!
//! The chosen programs are ones found wrong once; the generated ones
//! compare small programs of the same shapes over every order and split.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use dialog_query::EvaluationError;

use super::caused::{committed_over, entry_from, from_entry, orders, refused_for, replace};
use super::*;

/// `y/w` as text of an entity whose `x/v` is read as text twice, by one
/// concept: with a rule concluding `x/v` as text beside it, no covering
/// rule of that concept compiles.
fn reads_twice(order: Order) -> Result<DeductiveRule> {
    order.rule(serde_json::json!({
        "deduce": { "with": { "p": { "the": "y/w", "as": "text:" } } },
        "when": [{
            "assert": { "with": {
                "p": { "the": "x/v", "as": "text:" },
                "q": { "the": "x/v", "as": "text:" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "p": { "?": { "name": "p" } },
                "q": { "?": { "name": "q" } }
            }
        }]
    }))
}

/// `heads`, each a relation and its type, of an entity from its `from`
/// read as `from_as`: one rule with a head per relation.
pub(super) fn many_headed(
    order: Order,
    heads: &[(&str, Option<&str>)],
    from: &str,
    from_as: Option<&str>,
) -> Result<DeductiveRule> {
    let writes: Vec<serde_json::Value> = heads
        .iter()
        .map(|(the, as_)| {
            serde_json::json!({
                "attribute": field(the, *as_),
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "v" } }
            })
        })
        .collect();
    order.rule(serde_json::json!({
        "deduce": writes,
        "when": [{
            "assert": { "with": { "value": field(from, from_as) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } }
            }
        }]
    }))
}

/// A rule whose concept no covering rule compiles for, beside a rule it
/// has nothing to do with: whoever wrote them and in whichever order, a
/// commit reading what they conclude is accepted.
async fn unresolved_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { t, .. } = Program::new(order)?;
    let twice = reads_twice(order)?;
    let reading = copy(order, "z/a", None, "y/w", Some("text:"))?;
    let (branch, committed) =
        committed_over(&repo, operator, "peer", &[&t, &twice], &[], &[&reading]).await?;
    committed?;
    let (_, unrelated) = entities()?;
    assert_eq!(
        read(&branch, operator, "x/w", None).await?,
        vec![row(&unrelated, "text:w")],
        "an unrelated read answers"
    );
    for (name, rules) in [("t-first", [&t, &twice]), ("t-last", [&twice, &t])] {
        let branch = seeded(&repo, operator, name).await?;
        for rule in rules {
            install(&branch, operator, &[rule]).await?;
        }
        install(&branch, operator, &[&reading]).await?;
    }
    Ok(())
}

/// A peer's cycle typed twice, whose text rule is retracted and another
/// asserted: refused as one commit as it is as two, the second refused.
/// One that retracts the text rule and asserts it again changes nothing,
/// and is accepted.
async fn split_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let x = copy(order, "x/v", Some("text:"), "x/m", Some("text:"))?;
    let base = [&i1, &i2, &r, &t];
    let (one, committed) = committed_over(&repo, operator, "one", &base, &[&t], &[&x]).await?;
    assert_eq!(refused_for("one", &committed), x.this());
    quarantined(&repo, operator, "one", &one, &base).await?;
    let (two, committed) = committed_over(&repo, operator, "two", &base, &[&t], &[]).await?;
    committed?;
    let committed = install(&two, operator, &[&x]).await;
    assert_eq!(refused_for("two", &committed), x.this());
    assert_eq!(set_aside(&two, operator).await?, (vec![], vec![]));
    let (again, committed) = committed_over(&repo, operator, "again", &base, &[&t], &[&t]).await?;
    committed?;
    quarantined(&repo, operator, "again", &again, &base).await?;
    Ok(())
}

/// A rule with two heads that causes a typed recursion is the one named,
/// by its own identity, whether it gives the cycle its type or closes the
/// cycle, and whatever is written beside it; laid over a read it is the one
/// left out.
/// From a peer it is reported set aside under that identity.
async fn heads_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let typing = many_headed(
        order,
        &[("x/v", Some("text:")), ("z/h", None)],
        "x/s",
        Some("text:"),
    )?;
    let closing = many_headed(
        order,
        &[("y/w", None), ("z/h", None)],
        "x/v",
        Some("integer:"),
    )?;
    for (name, base, cause) in [
        ("typing", [&i1, &i2, &r], &typing),
        ("closing", [&i1, &i2, &t], &closing),
    ] {
        // An innocent rule of a lesser identity, and one of a greater,
        // each outside the cycle or concluding into it with no type.
        for least in [true, false] {
            for (into, as_) in [("z/i", Some("integer:")), ("x/v", None)] {
                let innocent = (0..1000)
                    .map(|at| copy(order, into, as_, &format!("x/q{at}"), as_))
                    .find(|rule| {
                        rule.as_ref()
                            .map_or(true, |rule| (rule.this() < cause.this()) == least)
                    })
                    .ok_or_else(|| anyhow::anyhow!("no innocent rule"))??;
                let name = format!("{name}-{least}-{}", into.replace('/', "-"));
                let branch = seeded(&repo, operator, &name).await?;
                install(&branch, operator, &base).await?;
                let committed = install(&branch, operator, &[&innocent, cause]).await;
                assert_eq!(refused_for(&name, &committed), cause.this(), "{name}");
                // Laid over a read it is the one left out.
                let layer = branch.query().with(&innocent);
                let beside = layer
                    .select(query("x/v", None, None)?)
                    .perform(operator)
                    .try_vec()
                    .await?;
                let (laid, beside) = ([&innocent, cause], spelled(&beside)?);
                let read = ("x/v", None);
                let left_out = [cause.this()];
                answers_without(&branch, operator, &laid, read, &beside, &left_out, &name).await?;
            }
        }
    }
    // The one rule typing the cycle that can be set aside is reported by
    // its own identity, and its other head still answers.
    let branch = seeded(&repo, operator, "peer").await?;
    let every = [&i1, &i2, &r, &typing];
    plant(&branch, operator, &every).await?;
    quarantined(&repo, operator, "peer", &branch, &every).await?;
    Ok(())
}

/// A rule waiting for a relation no rule derives is not in force: it
/// types no cycle, and the commit bringing it into force is judged for
/// what it then does. Laid over a query, it or the rule it waits for fails
/// nothing: once in force it is left out.
async fn waiting_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, .. } = Program::new(order)?;
    let integers = [&i1, &i2, &r];
    let waiting = waiting_copy(order, "x/v", "x/s")?;
    let deriving = needed()?.0;
    let other = copy(order, "z/i", None, "x/m", None)?;
    let integer = vec![row(&alice, "integer:1")];

    // Whoever wrote the waiting rule, the rule it waits for is refused,
    // and named.
    for (name, planted) in [("peer", true), ("local", false)] {
        let branch = seeded(&repo, operator, name).await?;
        install(&branch, operator, &integers).await?;
        // Laid it waits too, and nothing is left out.
        let laid = [&waiting];
        answers_without(&branch, operator, &laid, ("x/v", None), &integer, &[], name).await?;
        if planted {
            plant(&branch, operator, &[&waiting]).await?;
        } else {
            install(&branch, operator, &[&waiting]).await?;
        }
        assert_eq!(
            read(&branch, operator, "x/v", None).await?,
            integer,
            "{name}"
        );
        // Laid over a read, what it waits for puts it in force, and it is
        // left out: it counts from then.
        let (laid, left_out) = ([&deriving], [waiting.this()]);
        let read_as = ("x/v", None);
        answers_without(&branch, operator, &laid, read_as, &integer, &left_out, name).await?;
        let committed = install(&branch, operator, &[&other, &deriving]).await;
        assert_eq!(refused_for(name, &committed), deriving.this(), "{name}");
        assert_eq!(
            read(&branch, operator, "x/v", None).await?,
            integer,
            "{name}: the integers still answer"
        );
    }
    // The other way round, the waiting rule is in force as it is written.
    let branch = seeded(&repo, operator, "last").await?;
    install(&branch, operator, &integers).await?;
    install(&branch, operator, &[&deriving]).await?;
    let (laid, left_out) = ([&waiting], [waiting.this()]);
    let read_as = ("x/v", None);
    answers_without(
        &branch, operator, &laid, read_as, &integer, &left_out, "last",
    )
    .await?;
    let committed = install(&branch, operator, &[&waiting]).await;
    assert_eq!(refused_for("last", &committed), waiting.this());
    // What it waits for withdrawn in the same commit, it is not.
    replace(&branch, operator, &[&deriving], &[&waiting]).await?;
    assert_eq!(read(&branch, operator, "x/v", None).await?, integer);
    Ok(())
}

/// A cycle that goes through an entry of a keyed collection, one of its rules
/// reading the entry by its relation: a rule's read of the relation runs the
/// collection's rules, so it is a cycle of `x/v` too. The rule that types it a
/// second time is set aside and reported, and every read answers the others.
async fn reported_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let pool = pool(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    let rules = ["i1", "t", "entry-of-x", "x-of-relation"].map(|name| &pool[name]);
    plant(&branch, operator, &rules).await?;
    assert_eq!(
        read(&branch, operator, "x/v", None).await?,
        vec![row(&alice, "integer:1")]
    );
    let entries = read_entries(&branch, operator).await?;
    assert!(
        entries.contains(&row(&alice, "integer:1")),
        "the entry is derived from the integer: {entries:?}"
    );
    let (aside, errors) = set_aside(&branch, operator).await?;
    assert_eq!(aside.len(), 1, "one rule is set aside: {errors:?}");
    assert!(
        errors
            .iter()
            .all(|(rule, error)| *rule == aside[0] && error.starts_with("typed-recursion: ")),
        "{errors:?}"
    );
    Ok(())
}

/// `x/v` of an entity as an integer from its `k.d/c`, read by a premise
/// naming the attribute and no concept; under `unless`, from its `x/n`
/// where it has no `k.d/c`.
fn from_attribute(order: Order, unless: bool) -> Result<DeductiveRule> {
    let read = |is: serde_json::Value| {
        serde_json::json!({
            "assert": { "the": { "symbol:": "k.d/c" }, "cardinality": "many" },
            "where": { "of": { "?": { "name": "this" } }, "is": is }
        })
    };
    from_read(order, unless, read)
}

/// [`from_attribute`], the premise naming the entry of the dictionary `k.d`.
fn from_entry_read(order: Order, unless: bool) -> Result<DeductiveRule> {
    from_read(order, unless, |is| {
        serde_json::json!({
            "assert": { "the": { "domain": "k.d", "keyed": "dictionary" }, "cardinality": "many" },
            "where": { "of": { "?": { "name": "this" } }, "key": { "text:": "c" }, "is": is }
        })
    })
}

/// `x/v` of an entity as an integer from what `read` gives; under `unless`,
/// from its `x/n` where it gives nothing.
fn from_read(
    order: Order,
    unless: bool,
    read: impl Fn(serde_json::Value) -> serde_json::Value,
) -> Result<DeductiveRule> {
    let deduce = serde_json::json!({ "with": { "v": field("x/v", Some("integer:")) } });
    order.rule(match unless {
        false => serde_json::json!({ "deduce": deduce, "when": [read(serde_json::json!({ "?": { "name": "v" } }))] }),
        true => serde_json::json!({
            "deduce": deduce,
            "when": [{
                "assert": { "with": { "value": field("x/n", Some("integer:")) } },
                "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "v" } } }
            }],
            "unless": [read(serde_json::json!({ "?": {} }))]
        }),
    })
}

/// The entry of the dictionary `k.d` under `c` as an integer from `x/n`,
/// where `k.d/c`, read as a relation, holds nothing.
fn entry_unless(order: Order) -> Result<DeductiveRule> {
    order.rule(serde_json::json!({
        "deduce": [{
            "attribute": {
                "the": { "domain": "k.d", "keyed": "dictionary" },
                "as": "integer:",
                "cardinality": "many"
            },
            "of": { "?": { "name": "this" } },
            "key": { "text:": "c" },
            "is": { "?": { "name": "v" } }
        }],
        "when": [{
            "assert": { "with": { "value": field("x/n", Some("integer:")) } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "v" } } }
        }],
        "unless": [{
            "assert": { "with": { "value": field("k.d/c", None) } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": {} } }
        }]
    }))
}

/// `k.d/c`, as a relation, from the entry of `k.d` under `c`: with
/// [`entry_unless`], a cycle through absence between the two names.
fn own_of_entry(order: Order) -> Result<DeductiveRule> {
    order.rule(serde_json::json!({
        "deduce": { "with": { "w": { "the": "k.d/c" } } },
        "when": [{
            "assert": { "with": { "entry": {
                "the": { "domain": "k.d", "keyed": "dictionary" },
                "as": "integer:",
                "cardinality": "many"
            } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "entry": { "the": { "text:": "c" }, "is": { "?": { "name": "w" } } }
            }
        }]
    }))
}

/// The entry of `k.d` under `c` read by a premise, beside rules concluding the
/// relation `k.d/c` and rules concluding the entry: the read runs the
/// collection's rules, so it closes a cycle through the entry whether a rule
/// of the relation is held, waits or is in force. A rule typing that cycle a
/// second time is refused, and from a peer set aside, before any read; the
/// same read under `unless` closes a cycle through absence, which is set aside
/// before any read too.
///
/// A premise that names the relation runs the collection's rules as well, here
/// in a rule laid over the read.
async fn attribute_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let pool = pool(order)?;
    let (reads, tests) = (
        from_entry_read(order, false)?,
        from_entry_read(order, true)?,
    );
    let by_attribute = pool["x-of-attribute"].clone().laid();
    for (own, name) in [
        (None, "none"),
        (Some("own-waiting"), "waits"),
        (Some("own"), "holds"),
    ] {
        let mut base = vec![&pool["i1"], &pool["entry-of-x"], &reads];
        base.extend(own.map(|own| &pool[own]));
        let every: Vec<&DeductiveRule> = base.iter().copied().chain([&pool["t"]]).collect();
        let branch = seeded(&repo, operator, name).await?;
        install(&branch, operator, &base).await?;
        let before = branch.revision();
        let committed = install(&branch, operator, &[&pool["t"]]).await;
        assert_eq!(refused_for(name, &committed), pool["t"].this(), "{name}");
        assert_eq!(branch.revision(), before, "{name}: nothing is written");
        let once = seeded(&repo, operator, &format!("{name}-once")).await?;
        let committed = install(&once, operator, &every).await;
        assert!(
            every
                .iter()
                .any(|rule| rule.this() == refused_for(name, &committed)),
            "{name}: one of the rules written is named"
        );
        // The relation's own rule written last changes no verdict.
        if let Some(own) = own {
            let last = seeded(&repo, operator, &format!("{name}-last")).await?;
            install(&last, operator, &base[..3]).await?;
            let committed = install(&last, operator, &[&pool[own], &pool["t"]]).await;
            assert_eq!(refused_for(name, &committed), pool["t"].this(), "{name}");
        }

        let planted = seeded(&repo, operator, &format!("{name}-peer")).await?;
        plant(&planted, operator, &base).await?;
        plant(&planted, operator, &[&pool["t"]]).await?;
        let (aside, _) = set_aside(&planted, operator).await?;
        assert_eq!(aside, vec![pool["t"].this()], "{name}: before any read");
        assert_eq!(
            read(&planted, operator, "x/v", None).await?,
            vec![row(&alice, "integer:1")],
            "{name}"
        );

        let under = seeded(&repo, operator, &format!("{name}-laid")).await?;
        base.remove(2);
        install(&under, operator, &base).await?;
        let layer = laying(under.query(), [&by_attribute, &pool["t"]]);
        let answer = layer.select(query("x/v", None, None)?).perform(operator);
        let report = answer.report();
        answer.try_vec().await?;
        let entries = report.entries();
        assert!(
            entries.iter().any(|entry| matches!(
                entry,
                Entry::RuleSkipped {
                    reason: RuleError::TypedRecursion { .. },
                    ..
                }
            )),
            "{name}, laid: {entries:?}"
        );

        let mut absent = base;
        absent.push(&tests);
        let branch = seeded(&repo, operator, &format!("{name}-unless")).await?;
        install(&branch, operator, &absent).await?;
        let (aside, errors) = set_aside(&branch, operator).await?;
        assert_eq!(aside.len(), 1, "{name}: before any read: {errors:?}");
        assert!(
            errors
                .iter()
                .any(|(rule, error)| *rule == aside[0] && error.starts_with("cycle: ")),
            "{name}: {errors:?}"
        );
    }
    Ok(())
}

/// The rules a generated program is drawn from, by name.
fn pool(order: Order) -> Result<BTreeMap<&'static str, DeductiveRule>> {
    let Program { i1, i2, r, t, r2 } = Program::new(order)?;
    let text = Some("text:");
    let named = serde_json::json!({ "text:": "c" });
    let own = copy(order, "k.d/c", text, "x/s", text)?;
    Ok(BTreeMap::from([
        ("own-waiting", waiting_copy(order, "k.d/c", "x/s")?),
        ("own", own),
        ("x-of-attribute", from_attribute(order, false)?),
        ("x-unless-attribute", from_attribute(order, true)?),
        ("entry-unless", entry_unless(order)?),
        ("own-of-entry", own_of_entry(order)?),
        ("i1", i1),
        ("i2", i2),
        ("r", r),
        ("t", t),
        ("r2", r2),
        ("x", copy(order, "x/v", text, "x/m", text)?),
        (
            "float",
            copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?,
        ),
        ("untyped", copy(order, "x/v", None, "x/b", None)?),
        ("twice", reads_twice(order)?),
        ("both", both_in(order)?),
        (
            "typing",
            many_headed(order, &[("x/v", text), ("z/h", None)], "x/m", text)?,
        ),
        (
            "closing",
            many_headed(
                order,
                &[("y/w", None), ("z/h", None)],
                "x/v",
                Some("integer:"),
            )?,
        ),
        ("waiting", waiting_copy(order, "x/v", "x/m")?),
        ("deriving", needed()?.0),
        ("entry", entry_from(order, &named, "integer:", "y/w")?),
        ("entry-text", entry_from(order, &named, "text:", "x/s")?),
        ("from-entry", from_entry(order, "integer:", true)?),
        ("from-relation", from_entry(order, "integer:", false)?),
        ("entry-of-x", entry_from(order, &named, "integer:", "x/v")?),
        (
            "x-of-relation",
            copy(order, "x/v", Some("integer:"), "k.d/c", Some("integer:"))?,
        ),
    ]))
}

/// Every way to write `items` as commits in turn: each order of each
/// partition, the rules of one commit in the order given.
fn splits(items: &[&'static str]) -> Vec<Vec<Vec<&'static str>>> {
    let positions: Vec<usize> = (0..items.len()).collect();
    let mut every: BTreeSet<Vec<Vec<&'static str>>> = BTreeSet::new();
    for order in orders(&positions) {
        for cuts in 0..1usize << items.len().saturating_sub(1) {
            let mut split = vec![Vec::new()];
            for (at, position) in order.iter().enumerate() {
                if at > 0 && cuts & (1 << (at - 1)) != 0 {
                    split.push(Vec::new());
                }
                split.last_mut().expect("a commit").push(items[*position]);
            }
            every.insert(split);
        }
    }
    every.into_iter().collect()
}

/// What a commit did: accepted, or refused naming a rule and a relation.
type Verdict = Option<(Entity, Entity)>;

fn verdict(name: &str, committed: Result<(), CommitError>) -> Verdict {
    match committed {
        Ok(()) => None,
        Err(CommitError::InvalidRule {
            rule,
            reason: RuleError::TypedRecursion { relation, .. },
        }) => Some((rule, relation)),
        Err(other) => panic!("{name}: no other error: {other:?}"),
    }
}

/// What a read of every entry of the dictionaries `k.d` answers on
/// `branch`, spelled.
async fn read_entries<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "value": {
            "the": { "domain": "k.d", "keyed": "dictionary" },
            "cardinality": "many"
        }
    }}))?;
    let mut terms = Parameters::new();
    for name in ["this", "value", "value/key"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    spelled(&rows)
}

/// What a branch sets aside, and what it answers each of some reads with.
type State = (
    Option<Vec<(Entity, Entity)>>,
    Vec<(&'static str, Option<Vec<String>>)>,
);

/// What `branch` sets aside and answers: comparable between branches.
/// `None` for a read that fails, as one over `twice` beside a rule
/// concluding `x/v` as text does.
async fn state<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<State> {
    let aside = answered::<_, Entity>(branch, operator, "dialog.rule/quarantined", "entity:")
        .await
        .ok();
    if let Some(aside) = &aside {
        let errors: BTreeSet<Entity> =
            answered::<_, String>(branch, operator, "dialog.rule/error", "text:")
                .await?
                .into_iter()
                .filter(|(_, error)| !error.starts_with("needs: "))
                .map(|(rule, _)| rule)
                .collect();
        let listed: BTreeSet<Entity> = aside.iter().map(|(rule, _)| rule.clone()).collect();
        assert_eq!(errors, listed, "both reports name the same rules");
    }
    let mut answers = Vec::new();
    for (name, the, as_) in [
        ("x/v", "x/v", None),
        ("integers", "x/v", Some("integer:")),
        ("texts", "x/v", Some("text:")),
        ("y/w", "y/w", None),
        ("z/h", "z/h", None),
        ("k.d/c", "k.d/c", None),
    ] {
        answers.push((name, read(branch, operator, the, as_).await.ok()));
    }
    answers.push(("entries", read_entries(branch, operator).await.ok()));
    Ok((aside, answers))
}

/// The rules of [`pool`] that test for absence.
const ABSENT: [&str; 2] = ["entry-unless", "x-unless-attribute"];

/// Programs drawn from [`pool`], over a clean base and over one a peer
/// broke. Each written set is committed in every order and split: a split
/// lands exactly where one commit of the set does, whatever rule a commit
/// is refused for causes it (some of the others land, and do not with it
/// beside them), what lands sets aside and answers the same, and the
/// rules laid over a read of the relation get the commit's verdict. What
/// is reported set aside is not answered, and what is not is.
///
/// A program with a rule testing for absence ([`ABSENT`]) is compared by
/// its verdicts alone: of a cycle through absence the newest rule is set
/// aside, so the order of the commits decides which, and what answers.
async fn generated_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    seed: u64,
    programs: usize,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let pool = pool(Order::Written)?;
    let names: Vec<&'static str> = pool.keys().copied().collect();
    let rules = |names: &[&'static str]| -> Vec<&DeductiveRule> {
        names.iter().map(|name| &pool[name]).collect()
    };
    let mut state_of = seed;
    let mut draw = |below: usize| -> usize {
        // SplitMix64: the same programs on every platform.
        state_of = state_of.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state_of;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % below as u64) as usize
    };
    let bases: [&[&'static str]; 9] = [
        &[],
        &["i1", "i2"],
        &["i1", "i2", "r"],
        &["i1", "i2", "r", "t"],
        &["i2", "r", "waiting"],
        &["entry", "from-entry"],
        &["i1", "t", "entry-of-x", "x-of-relation"],
        &["i1", "entry-of-x", "own-waiting"],
        &["entry-unless", "own-of-entry"],
    ];
    let serial = Cell::new(0usize);
    let mut landed = 0usize;
    let mut refused = 0usize;
    for program in 0..programs {
        let base = bases[program % bases.len()];
        let mut written: Vec<&'static str> = Vec::new();
        let size = 2 + draw(2);
        while written.len() < size {
            let name = names[draw(names.len())];
            if !written.contains(&name) && !base.contains(&name) {
                written.push(name);
            }
        }
        let what = format!("{base:?} then {written:?}");
        let absent = base
            .iter()
            .chain(&written)
            .any(|name| ABSENT.contains(name));
        let fresh = async || -> Result<Branch> {
            serial.set(serial.get() + 1);
            let branch = seeded(&repo, operator, &format!("g{}", serial.get())).await?;
            plant(&branch, operator, &rules(base)).await?;
            Ok(branch)
        };
        let branch = fresh().await?;
        let once = verdict(&what, install(&branch, operator, &rules(&written)).await);
        let expected = match &once {
            None => Some(state(&branch, operator).await?),
            Some(_) => None,
        };
        // Laid over a read, the same rules fail nothing: they answer, and
        // are set aside, as where a peer wrote them.
        let laid = fresh().await?;
        let peers = fresh().await?;
        plant(&peers, operator, &rules(&written)).await?;
        let laying = rules(&written)
            .into_iter()
            .fold(laid.query(), |layer, rule| layer.with(rule));
        for (the, as_) in [
            ("x/v", None),
            ("k.d/c", None),
            ("dialog.rule/quarantined", Some("entity:")),
        ] {
            let selected = laying
                .select(query(the, as_, None)?)
                .perform(operator)
                .try_vec()
                .await;
            let held = peers
                .query()
                .select(query(the, as_, None)?)
                .perform(operator)
                .try_vec()
                .await;
            match (&selected, &held) {
                (Ok(selected), Ok(held)) => assert_eq!(
                    spelled(selected)?,
                    spelled(held)?,
                    "{what}: laid over {the}"
                ),
                // No read reaches `twice` beside a rule concluding `x/v`
                // as text, whatever else holds.
                (Err(EvaluationError::Store(_)), Err(EvaluationError::Store(_)))
                    if written.contains(&"twice") => {}
                _ => panic!("{what}: laid over {the}: {selected:?}, a peer's {held:?}"),
            }
        }
        for split in splits(&written) {
            let branch = fresh().await?;
            let mut held: Vec<&'static str> = base.to_vec();
            let mut stopped = false;
            for commit in &split {
                let name = format!("{what}: {split:?}");
                let answer = verdict(&name, install(&branch, operator, &rules(commit)).await);
                if let Some((named, _)) = answer {
                    // The rule named is one of the commit's, and causes
                    // it: some of the others land, and not with it.
                    let position = commit
                        .iter()
                        .position(|rule| pool[rule].this() == named)
                        .unwrap_or_else(|| panic!("{name}: names a rule not written"));
                    let others: Vec<&'static str> = commit
                        .iter()
                        .copied()
                        .filter(|rule| *rule != commit[position])
                        .collect();
                    let mut causes = false;
                    for subset in 0..1usize << others.len() {
                        let mut some: Vec<&'static str> = others
                            .iter()
                            .enumerate()
                            .filter(|(at, _)| subset & (1 << at) != 0)
                            .map(|(_, rule)| *rule)
                            .collect();
                        serial.set(serial.get() + 1);
                        let probe = seeded(&repo, operator, &format!("g{}", serial.get())).await?;
                        plant(&probe, operator, &rules(&held)).await?;
                        if !some.is_empty()
                            && install(&probe, operator, &rules(&some)).await.is_err()
                        {
                            continue;
                        }
                        some = vec![commit[position]];
                        if install(&probe, operator, &rules(&some)).await.is_err() {
                            causes = true;
                            break;
                        }
                    }
                    assert!(causes, "{name}: {} is innocent", commit[position]);
                    stopped = true;
                    break;
                }
                held.extend(commit);
            }
            assert_eq!(
                stopped,
                once.is_some(),
                "{what}: {split:?} and one commit: {once:?}"
            );
            if let Some(expected) = &expected {
                let state = state(&branch, operator).await?;
                assert!(
                    absent || state == *expected,
                    "{what}: {split:?}: {state:?}, and in one commit {expected:?}"
                );
            }
        }
        match expected {
            Some((aside, answers)) => {
                landed += 1;
                // The integer of I1 and the text of T are of no other
                // rule: each answers exactly where it is not set aside.
                let every: Vec<&'static str> = base.iter().chain(&written).copied().collect();
                let every_answer: BTreeMap<_, _> = answers.into_iter().collect();
                for (name, read, relation, value) in [
                    ("i1", "x/v", "x/v", "integer:1"),
                    ("t", "x/v", "x/v", "text:one"),
                    ("entry-text", "entries", "k.d/_symbol", "text:one"),
                ] {
                    if !every.contains(&name) {
                        continue;
                    }
                    let relation = on(relation)?;
                    let (Some(aside), Some(answers)) = (&aside, &every_answer[read]) else {
                        continue;
                    };
                    let held = !aside
                        .iter()
                        .any(|(rule, of)| *rule == pool[name].this() && *of == relation);
                    let answers = answers.iter().any(|row| row.ends_with(value));
                    assert_eq!(held, answers, "{what}: {name} is reported as it answers");
                }
            }
            None => refused += 1,
        }
    }
    assert!(
        landed * 4 > programs && refused * 8 > programs,
        "both verdicts are drawn: {landed} landed, {refused} refused"
    );
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr, {
        $($name:ident => $scenario:ident),* $(,)?
    }) => {
        mod $provider {
            use super::*;

            $(
                #[dialog_common::test]
                async fn $name() -> Result<()> {
                    let $root = $make;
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
    it_commits_beside_a_peers_rule_whose_concept_does_not_resolve => unresolved_scenario,
    it_judges_one_commit_as_the_commits_it_splits_into => split_scenario,
    it_names_the_rule_with_two_heads_that_causes_a_typed_recursion => heads_scenario,
    it_judges_a_rule_waiting_for_a_relation_once_it_is_in_force => waiting_scenario,
    it_reports_no_rule_every_read_answers => reported_scenario,
    it_sees_a_cycle_through_a_relation_whose_rules_are_not_in_force => attribute_scenario,
});

#[dialog_common::test]
async fn it_judges_generated_programs_alike_in_every_order_and_split() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    generated_scenario(&session, &peer, 1229, 30).await
}
