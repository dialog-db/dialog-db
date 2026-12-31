//! A rule that tests, under `unless`, for what it concludes itself. It
//! answers nothing: the analysis sets it aside and it is reported. It stops
//! no read of what it concludes, no effect and no subscription (#1843): no
//! rule a read makes of it, re-headed onto the concept read, split by
//! relation or rewritten within a layer, fails the read.
//!
//! A commit writing one is refused, `RuleError::TestsItself`, and writes
//! nothing. So is one that tests for a part of what it concludes; a peer's
//! answers the rest.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::*;
use dialog_query::InductiveRule;
use serde_json::{Value as Json, json};

/// The variable `name`.
fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A premise reading `relations` of the entity `this`, each a text into the
/// variable of its name.
fn reads(relations: &[(&str, &str)]) -> Json {
    let mut with = serde_json::Map::new();
    let mut terms = serde_json::Map::new();
    terms.insert("this".into(), var("this"));
    for (name, the) in relations {
        with.insert(name.to_string(), json!({ "the": the, "as": "text:" }));
        terms.insert(name.to_string(), var(name));
    }
    json!({ "assert": { "with": with }, "where": terms })
}

/// The relations `concludes` of an entity, from its `x/a` and `x/b`, unless
/// `test` holds.
fn unless(order: Order, concludes: &[(&str, &str)], test: Json) -> Result<DeductiveRule> {
    order.rule(json!({
        "deduce": { "with": reads(concludes)["assert"]["with"] },
        "when": [reads(&[("a", "x/a")]), reads(&[("b", "x/b")])],
        "unless": [test]
    }))
}

/// A test of `y/a` by its attribute.
fn by_attribute() -> Json {
    json!({
        "assert": { "the": { "symbol:": "y/a" }, "cardinality": "many" },
        "where": { "of": var("this"), "is": var("a") }
    })
}

/// Each rule that tests for all it concludes.
fn testing_itself(order: Order) -> Result<Vec<(&'static str, DeductiveRule)>> {
    let a = [("a", "y/a")];
    let both = [("a", "y/a"), ("b", "x/b")];
    let mut optional = reads(&both);
    optional["assert"]["with"]["a"]["optional"] = json!(true);
    let mut layered = reads(&both);
    layered["assert"]["with"]["a"]["in"] = json!("memory:");
    Ok(vec![
        // The rule of #1843.
        ("among others", unless(order, &a, reads(&both))?),
        // The very concept it concludes.
        ("as it concludes it", unless(order, &a, reads(&a))?),
        ("by its attribute", unless(order, &a, by_attribute())?),
        ("where it is there", unless(order, &a, optional)?),
        // In the layer it concludes in.
        ("in a layer", unless(order, &a, layered)?),
    ])
}

/// What a branch holds of `y/a` beside the rule testing for it.
#[derive(Clone, Copy, Debug)]
struct Held {
    /// Alice's is stored.
    stored: bool,
    /// Another rule concludes bob's. Without one a read may take the rule
    /// tested as the one source of the relation, and skip a step.
    another: bool,
}

/// Every [`Held`].
fn every_held() -> impl Iterator<Item = Held> {
    [true, false]
        .into_iter()
        .flat_map(|stored| [true, false].map(|another| Held { stored, another }))
}

/// `x/a` and `x/b` of alice and `x/c` of bob, on a new branch with what is
/// `held` of `y/a`: bob's is concluded from `x/c`.
async fn prepared<S: PeerSpace>(
    order: Order,
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
    held: Held,
) -> Result<Branch> {
    let branch = seeded(repo, operator, name).await?;
    let (alice, _) = entities()?;
    let mut facts = branch
        .transaction()
        .assert(the!("x/a").of(alice.clone()).is("a".to_string()))
        .assert(the!("x/b").of(alice.clone()).is("b".to_string()))
        .assert(
            the!("x/c")
                .of("id:bob".parse::<Entity>()?)
                .is("c".to_string()),
        );
    if held.stored {
        facts = facts.assert(the!("y/a").of(alice).is("stored".to_string()));
    }
    facts.commit().publish().perform(operator).await?;
    if held.another {
        let another = copy(order, "y/a", Some("text:"), "x/c", Some("text:"))?;
        install(&branch, operator, &[&another]).await?;
    }
    Ok(branch)
}

/// What a read of `y/a` answers where no rule testing for it does.
fn answers(held: Held) -> Vec<String> {
    let alice = held.stored.then(|| "id:alice text:stored".to_string());
    let bob = held.another.then(|| "id:bob text:c".to_string());
    alice.into_iter().chain(bob).collect()
}

/// The `y/a` and the `other` of each entity that has both, on `branch`.
async fn both<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    other: &str,
) -> Result<Vec<(String, String)>> {
    let read = reads(&[("a", "y/a"), ("b", other)]);
    let predicate: ConceptDescriptor = serde_json::from_value(read["assert"].clone())?;
    let mut terms = Parameters::new();
    for operand in ["this", "a", "b"] {
        terms.insert(operand.to_string(), Term::<Any>::var(operand));
    }
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    rows.iter()
        .map(|row| Ok((row.get::<String>("a")?, row.get::<String>("b")?)))
        .collect()
}

/// Every read of what the rules here conclude answers on `branch`: `y/a`
/// by itself and beside `x/b`, and `x/b`.
async fn answers_as_held<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    held: Held,
    name: &str,
) -> Result<()> {
    let text = Some("text:");
    assert_eq!(
        read(branch, operator, "y/a", text).await?,
        answers(held),
        "{name}"
    );
    assert_eq!(
        read(branch, operator, "y/a", None).await?,
        answers(held),
        "{name}: under no type"
    );
    assert_eq!(
        read(branch, operator, "x/b", text).await?,
        ["id:alice text:b"],
        "{name}"
    );
    let both = both(branch, operator, "x/b").await?;
    let expected = held.stored.then(|| ("stored".to_string(), "b".to_string()));
    assert_eq!(both, Vec::from_iter(expected), "{name}: both at once");
    Ok(())
}

/// Commit `rule` on `branch`, and expect the commit refused for it, as
/// testing for `y/a`, and nothing written.
async fn refused<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
    name: &str,
) -> Result<()> {
    let before = branch.revision();
    let committed = install(branch, operator, &[rule]).await;
    assert!(
        matches!(
            &committed,
            Err(CommitError::InvalidRule {
                rule: named,
                reason: RuleError::TestsItself { relation, unless },
            }) if *named == rule.this() && relation == "y/a" && unless.contains(relation)
        ),
        "{name}: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "{name}: nothing is written");
    Ok(())
}

/// Written here it is refused, with the relation and what its `unless`
/// reads named, and nothing is written. One no definition says is refused as
/// that.
async fn written_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    for held in every_held() {
        let Held { stored, another } = held;
        let branch = prepared(
            order,
            &repo,
            operator,
            &format!("written-{stored}-{another}"),
            held,
        )
        .await?;
        for (name, rule) in testing_itself(order)? {
            if unsaid(&rule).is_some() {
                let before = branch.revision();
                let committed = install(&branch, operator, &[&rule]).await;
                assert!(
                    matches!(
                        &committed,
                        Err(CommitError::InvalidRule { rule: named, reason: RuleError::IllTyped { .. } })
                            if *named == rule.this()
                    ),
                    "{name}: {committed:?}"
                );
                assert_eq!(branch.revision(), before, "{name}: nothing is written");
            } else {
                refused(&branch, operator, &rule, name).await?;
            }
            answers_as_held(&branch, operator, held, name).await?;
            assert!(set_aside(&branch, operator).await?.0.is_empty(), "{name}");
        }
    }
    Ok(())
}

/// From a peer it is set aside and reported, and every read answers as it
/// did without it, a commit and a pull later too. It refuses no commit, not
/// even one writing it again. One no definition says is no rule of the branch,
/// and is left out of a read it is laid over.
async fn arriving_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    for (at, (name, theirs)) in testing_itself(order)?.into_iter().enumerate() {
        for held in every_held() {
            let Held { stored, another } = held;
            let name = &format!("{name}, {held:?}");
            let branch = prepared(
                order,
                &repo,
                operator,
                &format!("{at}-{stored}-{another}"),
                held,
            )
            .await?;
            if unsaid(&theirs).is_some() {
                assert_never_held(&branch, operator, &theirs).await?;
                assert!(set_aside(&branch, operator).await?.0.is_empty(), "{name}");
                answers_as_held(&branch, operator, held, name).await?;
                let layer = laying(branch.query(), [&theirs]);
                let answer = layer
                    .select(query("y/a", Some("text:"), None)?)
                    .perform(operator);
                let report = answer.report();
                let rows = spelled(&answer.try_vec().await?)?;
                assert_eq!(rows, answers(held), "{name}: laid");
                let entries = report.entries();
                assert!(
                    entries.iter().any(|entry| matches!(
                        entry,
                        Entry::RuleSkipped { rule, .. } if *rule == theirs.this()
                    )),
                    "{name}: laid: {entries:?}"
                );
                continue;
            }
            plant(&branch, operator, &[&theirs]).await?;

            let left_out = async |when: &str| {
                let (aside, errors) = set_aside(&branch, operator).await?;
                assert_eq!(aside, [theirs.this()], "{name}: {when}");
                assert!(
                    errors.iter().any(|(rule, reason)| {
                        *rule == theirs.this() && reason.starts_with("cycle:")
                    }),
                    "{name}: {when}: {errors:?}"
                );
                answers_as_held(&branch, operator, held, &format!("{name}: {when}")).await
            };
            left_out("arrived").await?;

            let said = the!("x/d").of(alice.clone()).is("d".to_string());
            let commit = branch.transaction().assert(said).commit().publish();
            commit.perform(operator).await?;
            left_out("after a commit").await?;

            let far = repo.branch(format!("far-{at}-{stored}-{another}"));
            let far = far.open().perform(operator).await?;
            let said = the!("x/e").of(alice.clone()).is("e".to_string());
            let commit = far.transaction().assert(said).commit().publish();
            commit.perform(operator).await?;
            pull(&branch, &far, operator).await?;
            left_out("after a pull").await?;

            install(&branch, operator, &[&theirs]).await?;
            left_out("written again").await?;
        }
    }
    Ok(())
}

/// One that tests for part of what it concludes is refused where it is
/// written. A peer's answers the rest: `y/c` holds, and `y/a` is what is
/// stored and what another rule concludes. A read splits such a rule by
/// relation, and its head of `y/a` tests for that very relation.
async fn part_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let concludes = [("a", "y/a"), ("b", "y/c")];
    let tests = [reads(&[("a", "y/a")]), by_attribute()];
    for (at, test) in tests.into_iter().enumerate() {
        let rule = unless(order, &concludes, test)?;
        for held in every_held() {
            let Held { stored, another } = held;
            let name = &format!("{at}-{stored}-{another}");
            let branch = prepared(order, &repo, operator, name, held).await?;
            refused(&branch, operator, &rule, name).await?;
            plant(&branch, operator, &[&rule]).await?;
            answers_as_held(&branch, operator, held, name).await?;
            assert_eq!(set_aside(&branch, operator).await?.0, [rule.this()]);
            let rest = read(&branch, operator, "y/c", Some("text:")).await?;
            assert_eq!(rest, ["id:alice text:b"], "{name}");
            install(&branch, operator, &[&rule]).await?;
        }
    }
    Ok(())
}

/// A test of what is written of the relation alone goes round no cycle, nor
/// does one of a layer the rule does not conclude in, and both are accepted
/// and answer. A cycle through an `unless` that takes two rules is no rule's
/// by itself, and the commit closing it is refused as that,
/// `RuleError::Closes`. A rule of one a peer closed is set aside, and the
/// relation answers.
async fn accepted_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let a = [("a", "y/a")];

    let mut written = by_attribute();
    written["where"]["deduced"] = json!(false);
    let mut elsewhere = reads(&[("a", "y/a"), ("b", "x/b")]);
    elsewhere["assert"]["with"]["a"]["in"] = json!("session:");
    let held = Held {
        stored: true,
        another: true,
    };
    for (name, test) in [("written-alone", written), ("another-layer", elsewhere)] {
        let rule = unless(order, &a, test)?;
        let branch = prepared(order, &repo, operator, name, held).await?;
        install(&branch, operator, &[&rule]).await?;
        assert!(set_aside(&branch, operator).await?.0.is_empty(), "{name}");
        assert_eq!(
            read(&branch, operator, "y/a", Some("text:")).await?,
            ["id:alice text:a", "id:alice text:stored", "id:bob text:c"],
            "{name}"
        );
    }

    for held in every_held() {
        let Held { stored, another } = held;
        let name = &format!("two-{stored}-{another}");
        let branch = prepared(order, &repo, operator, name, held).await?;
        let tests = unless(order, &a, reads(&[("a", "y/d")]))?;
        let back = copy(order, "y/d", Some("text:"), "y/a", Some("text:"))?;
        install(&branch, operator, &[&back]).await?;
        let before = branch.revision();
        let committed = install(&branch, operator, &[&tests]).await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::InvalidRule { rule, reason: RuleError::Closes { .. } })
                    if *rule == tests.this()
            ),
            "{name}: {committed:?}"
        );
        assert_eq!(branch.revision(), before, "{name}: nothing is written");
        plant(&branch, operator, &[&tests]).await?;
        assert_eq!(set_aside(&branch, operator).await?.0, [tests.this()]);
        answers_as_held(&branch, operator, held, name).await?;
    }

    // Of a rule concluding two relations only the head on the cycle is set
    // aside, and what it gave is in no read of both relations either.
    for held in every_held() {
        let Held { stored, another } = held;
        let name = &format!("two-of-two-{stored}-{another}");
        let branch = prepared(order, &repo, operator, name, held).await?;
        let concludes = [("a", "y/a"), ("b", "y/c")];
        let tests = unless(order, &concludes, reads(&[("a", "y/d")]))?;
        let back = copy(order, "y/d", Some("text:"), "y/a", Some("text:"))?;
        install(&branch, operator, &[&back]).await?;
        let before = branch.revision();
        let committed = install(&branch, operator, &[&tests]).await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::InvalidRule { rule, reason: RuleError::Closes { .. } })
                    if *rule == tests.this()
            ),
            "{name}: {committed:?}"
        );
        assert_eq!(branch.revision(), before, "{name}: nothing is written");
        plant(&branch, operator, &[&tests]).await?;
        assert_eq!(set_aside(&branch, operator).await?.0, [tests.this()]);
        answers_as_held(&branch, operator, held, name).await?;
        let rest = read(&branch, operator, "y/c", Some("text:")).await?;
        assert_eq!(rest, ["id:alice text:b"], "{name}");
        let expected = stored.then(|| ("stored".to_string(), "b".to_string()));
        assert_eq!(
            both(&branch, operator, "y/c").await?,
            Vec::from_iter(expected),
            "{name}"
        );
    }
    Ok(())
}

/// A rule concludes `y/a` in `session:` unless `y/d` holds, and another `y/d`
/// from `y/a` in the layer it names. Where that is `session:` the two close a
/// cycle, through the layer the head names, and the commit is refused as one,
/// as it is where the read names no layer, which reads `session:` too. Where
/// it is `memory:` no rule concludes what it reads: both are accepted and
/// answer. The same where the read holds the relation beside another.
async fn head_layer_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let held = Held {
        stored: true,
        another: false,
    };
    let mut tests = json!({
        "deduce": { "with": reads(&[("a", "y/a")])["assert"]["with"] },
        "when": [reads(&[("a", "x/a")]), reads(&[("b", "x/b")])],
        "unless": [reads(&[("a", "y/d")])]
    });
    tests["deduce"]["with"]["a"]["in"] = json!("session:");
    let tests = order.rule(tests)?;
    let alone = [("a", "y/a")];
    let beside = [("a", "y/a"), ("b", "x/b")];
    let named = |layer: &str| Some(json!(layer));
    let cases = [
        ("session", named("session:"), true),
        ("none", None, true),
        ("memory", named("memory:"), false),
    ];
    let cases = cases.iter().flat_map(|case| {
        let reads: [&[(&str, &str)]; 2] = [&alone, &beside];
        reads.map(|fields| (case, fields))
    });
    for ((layer, named, closes), fields) in cases {
        let closes = *closes;
        let mut premise = reads(fields);
        if let Some(layer) = named {
            premise["assert"]["with"]["a"]["in"] = layer.clone();
        }
        let back = order.rule(json!({
            "deduce": { "with": reads(&[("a", "y/d")])["assert"]["with"] },
            "when": [premise]
        }))?;
        for last in [&tests, &back] {
            let first = if last == &tests { &back } else { &tests };
            let name = &format!("head-{layer}-{}-{}", fields.len(), last == &tests);
            let branch = prepared(order, &repo, operator, name, held).await?;
            install(&branch, operator, &[first]).await?;
            let before = branch.revision();
            let committed = install(&branch, operator, &[last]).await;
            if closes {
                assert!(
                    matches!(
                        &committed,
                        Err(CommitError::InvalidRule { rule, reason: RuleError::Closes { .. } })
                            if *rule == last.this()
                    ),
                    "{name}: {committed:?}"
                );
                assert_eq!(branch.revision(), before, "{name}: nothing is written");
                plant(&branch, operator, &[last]).await?;
                assert_eq!(set_aside(&branch, operator).await?.0, [last.this()]);
            } else {
                committed?;
                assert!(set_aside(&branch, operator).await?.0.is_empty(), "{name}");
                assert_eq!(
                    read(&branch, operator, "y/d", Some("text:")).await?,
                    ["id:alice text:stored"],
                    "{name}"
                );
            }
        }
    }
    Ok(())
}

/// On `y/a`, copies it into `log/seen`, where it is not there.
fn effect() -> Result<InductiveRule> {
    let mut head = reads(&[("a", "log/seen")]);
    head["assert"]["with"]["a"]["cardinality"] = json!("many");
    Ok(serde_json::from_value(json!({
        "assert!": { "with": head["assert"]["with"] },
        "when": [reads(&[("a", "y/a")])],
        "unless": [head]
    }))?)
}

/// Each entity and value `rows` give, sorted.
fn rows_of(rows: &[ConceptConclusion]) -> Result<Vec<(String, String)>> {
    let mut read = rows
        .iter()
        .map(|row| {
            let this = row.get::<Entity>("this")?.to_string();
            Ok((this, row.get::<String>("a")?))
        })
        .collect::<Result<Vec<_>>>()?;
    read.sort();
    Ok(read)
}

/// What an effect wrote, what a subscription holds and what reads `:in` each
/// layer answer once a commit gives another entity a `y/a`, on a branch with
/// `theirs` from a peer where one is given. That `y/a` is concluded where
/// `another` rule concludes it, and written where none does.
async fn follows<S: PeerSpace>(
    order: Order,
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
    another: bool,
    theirs: Option<&DeductiveRule>,
) -> Result<Vec<Vec<(String, String)>>> {
    let asked = |the: &str, layer: Option<Json>| -> Result<ConceptQuery> {
        let mut read = reads(&[("a", the)]);
        read["assert"]["with"]["a"]["cardinality"] = json!("many");
        let mut terms = Parameters::new();
        for operand in ["this", "a"] {
            terms.insert(operand.to_string(), Term::<Any>::var(operand));
        }
        if let Some(layer) = layer {
            if layer.is_object() {
                terms.insert("where".to_string(), Term::<Any>::var("where"));
            }
            read["assert"]["with"]["a"]["in"] = layer;
        }
        let predicate = serde_json::from_value(read["assert"].clone())?;
        Ok(ConceptQuery { predicate, terms })
    };
    let held = Held {
        stored: true,
        another,
    };
    let branch = prepared(order, repo, operator, name, held).await?;
    let commit = branch.transaction().assert(effect()?).commit().publish();
    commit.perform(operator).await?;
    if let Some(theirs) = theirs {
        plant(&branch, operator, &[theirs]).await?;
    }
    let mut live = branch.subscribe(asked("y/a", None)?);
    let mut held = BTreeSet::new();
    let first = live.poll(operator).await?.expect("a first answer");
    held.extend(rows_of(&first.asserted)?);

    let carol: Entity = "id:carol".parse()?;
    let later = "later".to_string();
    let transaction = branch
        .transaction()
        .assert(the!("x/ok").of(carol.clone()).is(true));
    let transaction = match another {
        true => transaction.assert(the!("x/c").of(carol).is(later)),
        false => transaction.assert(the!("y/a").of(carol).is(later)),
    };
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    let change = live.poll(operator).await?.expect("a change");
    for gone in rows_of(&change.retracted)? {
        held.remove(&gone);
    }
    held.extend(rows_of(&change.asserted)?);

    let mut answers = vec![held.into_iter().collect()];
    for query in [
        asked("log/seen", None)?,
        asked("y/a", Some(json!("memory:")))?,
        asked("y/a", Some(json!("session:")))?,
        asked("y/a", Some(var("where")))?,
    ] {
        let rows = branch.select(query).perform(operator).try_vec().await?;
        answers.push(rows_of(&rows)?);
    }
    Ok(answers)
}

/// An effect fires, a subscription follows and a read `:in` a layer answers
/// beside such a rule from a peer as they do without it.
async fn followed_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let carol = ("id:carol".to_string(), "later".to_string());
    let mut rules = testing_itself(order)?;
    let part = unless(order, &[("a", "y/a"), ("b", "y/c")], reads(&[("a", "y/a")]))?;
    rules.push(("for part of it", part));
    for another in [true, false] {
        let name = format!("without-{another}");
        let without = follows(order, &repo, operator, &name, another, None).await?;
        for (at, answered) in without.iter().enumerate() {
            // No fact here lies in the session layer and no rule concludes
            // there: what is written and what is concluded are in memory.
            let found = at != 3;
            assert_eq!(answered.contains(&carol), found, "{at}: {answered:?}");
        }
        for (at, (what, theirs)) in rules.iter().enumerate() {
            let name = format!("with-{at}-{another}");
            let with = follows(order, &repo, operator, &name, another, Some(theirs)).await?;
            assert_eq!(with, without, "{what}, another: {another}");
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
    it_refuses_a_rule_testing_for_what_it_concludes => written_scenario,
    it_sets_a_peers_rule_testing_for_what_it_concludes_aside => arriving_scenario,
    it_follows_what_a_peers_rule_tests_for => followed_scenario,
    it_refuses_a_rule_testing_for_part_of_what_it_concludes_and_answers_a_peers => part_scenario,
    it_accepts_what_no_rule_tests_for_by_itself => accepted_scenario,
    it_follows_a_cycle_through_the_layer_a_head_names => head_layer_scenario,
});
