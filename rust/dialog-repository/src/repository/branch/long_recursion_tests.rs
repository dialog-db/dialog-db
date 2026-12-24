//! A recursion follows a chain of facts however long it is, and one that
//! makes values without end is refused (#1307).
//!
//! A chain takes a round of the recursion for each of its facts, and a peer
//! writes as many facts as it likes. In each case the rules and the facts
//! arrive as a peer's do. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{ConceptConclusion, ConceptQuery, EvaluationError, Parameters, Term};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": var(is) }
    })
}

/// A rule writing `the` of `?of` as `?is` where `when` holds.
fn rule(the: &str, of: &str, is: &str, when: Vec<Json>) -> Json {
    json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var(of),
            "is": var(is)
        }],
        "when": when
    })
}

/// `?is` is one more than `?of`.
fn more(of: &str, is: &str) -> Json {
    json!({
        "assert": "math/sum",
        "where": { "of": var(of), "with": { "natural:": 1 }, "is": var(is) }
    })
}

/// What the start leads to, each with what the start holds.
fn reaching() -> Vec<Json> {
    vec![
        rule("l/to", "a", "s", vec![read("l/start", "a", "s")]),
        rule(
            "l/to",
            "b",
            "s",
            vec![read("l/to", "a", "s"), read("l/next", "a", "b")],
        ),
    ]
}

/// The same, each with how many steps away it is.
fn measuring() -> Vec<Json> {
    vec![
        rule("l/far", "a", "s", vec![read("l/start", "a", "s")]),
        rule(
            "l/far",
            "b",
            "n",
            vec![
                read("l/far", "a", "m"),
                read("l/next", "a", "b"),
                more("m", "n"),
            ],
        ),
    ]
}

/// A count of the start that goes up without end.
fn counting() -> Vec<Json> {
    vec![
        rule("l/count", "a", "s", vec![read("l/start", "a", "s")]),
        rule(
            "l/count",
            "a",
            "n",
            vec![read("l/count", "a", "m"), more("m", "n")],
        ),
    ]
}

/// A count of the start that goes up to what the start holds as its most.
fn counting_to_most() -> Vec<Json> {
    vec![
        rule("l/count", "a", "s", vec![read("l/start", "a", "s")]),
        rule(
            "l/count",
            "a",
            "n",
            vec![
                read("l/count", "a", "m"),
                read("l/most", "a", "most"),
                json!({ "assert": "<", "where": { "of": var("m"), "with": var("most") } }),
                more("m", "n"),
            ],
        ),
    ]
}

fn link(at: usize) -> Entity {
    format!("link:{at}").parse().expect("an entity")
}

fn leads(facts: &mut Changes, from: usize, to: usize) -> Result<()> {
    facts.associate(
        "l/next".parse()?,
        link(from),
        Value::Entity(link(to)),
        Cardinality::Many,
    );
    Ok(())
}

/// `rules`, and a chain of `length` links from the start, as a peer writes
/// them.
fn chain(rules: Vec<Json>, length: usize) -> Result<Changes> {
    let mut arrived = Changes::new();
    for rule in rules {
        serde_json::from_value::<DeduceDescriptor>(rule)?
            .compile()?
            .assert(&mut arrived);
    }
    arrived.associate(
        "l/start".parse()?,
        link(0),
        Value::UnsignedInt(0),
        Cardinality::Many,
    );
    for at in 0..length {
        leads(&mut arrived, at, at + 1)?;
    }
    Ok(arrived)
}

fn asking(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "x": { "the": the, "cardinality": "many" } } }),
        )?,
        terms,
    })
}

/// What each row says of what.
fn rows(rows: &[ConceptConclusion]) -> BTreeSet<(String, u128)> {
    rows.iter()
        .map(|row| match row.source().value_of("x") {
            Some(Value::UnsignedInt(number)) => (row.entity().to_string(), *number),
            other => panic!("no number: {other:?}"),
        })
        .collect()
}

/// A chain a peer wrote is followed to its end by a select, by a
/// subscription as it gets longer, and by a commit whose rule reads what
/// the recursion derives.
async fn chain_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for length in [1_500, 5_000] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let rules = reaching().into_iter().chain(measuring()).collect();
        let mut arrived = chain(rules, length)?;
        // Writes how far the end the application marks is.
        let mut marking = rule(
            "l/length",
            "a",
            "n",
            vec![read("l/end", "a", "e"), read("l/far", "a", "n")],
        );
        marking["induce"] = json!({ "assert": marking["deduce"].take() });
        marking.as_object_mut().expect("a rule").remove("deduce");
        serde_json::from_value::<InduceDescriptor>(marking)?
            .compile()?
            .assert(&mut arrived);
        arrive(&branch, session, arrived).await?;
        branch.refresh(session).await?;

        let expected = |the: &str, length: usize| -> BTreeSet<(String, u128)> {
            (0..=length)
                .map(|at| {
                    let far = if the == "l/far" { at as u128 } else { 0 };
                    (link(at).to_string(), far)
                })
                .collect()
        };
        let mut subscriptions = Vec::new();
        for the in ["l/to", "l/far"] {
            let selected = branch
                .query()
                .select(asking(the)?)
                .perform(session)
                .try_vec()
                .await?;
            assert!(rows(&selected) == expected(the, length), "{the} {length}");
            let mut subscription = branch.subscribe(asking(the)?);
            let first = subscription.poll(session).await?.expect("an answer");
            assert!(
                rows(&first.asserted) == expected(the, length),
                "{the} {length}"
            );
            subscriptions.push((the, subscription));
        }

        let mut facts = Changes::new();
        leads(&mut facts, length, length + 1)?;
        facts.associate(
            "l/end".parse()?,
            link(length + 1),
            Value::Boolean(true),
            Cardinality::Many,
        );
        branch
            .transaction()
            .assert(facts)
            .commit()
            .publish()
            .perform(session)
            .await?;
        for (the, subscription) in &mut subscriptions {
            let next = subscription.poll(session).await?.expect("an answer");
            let far = if *the == "l/far" { length + 1 } else { 0 };
            assert_eq!(
                rows(&next.asserted),
                BTreeSet::from([(link(length + 1).to_string(), far as u128)])
            );
            assert!(next.retracted.is_empty());
        }
        let marked = branch
            .query()
            .select(asking("l/length")?)
            .perform(session)
            .try_vec()
            .await?;
        assert_eq!(
            rows(&marked),
            BTreeSet::from([(link(length + 1).to_string(), length as u128 + 1)])
        );
    }
    Ok(())
}

/// A recursion a peer wrote that counts without end, by itself or by going
/// round a cycle of facts, is refused, and every other read answers and a
/// commit lands as before.
async fn endless_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let length = 1_200;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let rules = reaching()
        .into_iter()
        .chain(measuring())
        .chain(counting())
        .collect();
    let mut arrived = chain(rules, length)?;
    leads(&mut arrived, length, 0)?;
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;

    for the in ["l/count", "l/far"] {
        let selected = branch
            .query()
            .select(asking(the)?)
            .perform(session)
            .try_vec()
            .await;
        assert!(
            matches!(selected, Err(EvaluationError::FixpointDivergence { .. })),
            "{the}"
        );
    }

    let mut subscription = branch.subscribe(asking("l/to")?);
    let first = subscription.poll(session).await?.expect("an answer");
    assert_eq!(rows(&first.asserted).len(), length + 1);
    let mut facts = Changes::new();
    leads(&mut facts, length, length + 1)?;
    branch
        .transaction()
        .assert(facts)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let next = subscription.poll(session).await?.expect("an answer");
    assert_eq!(
        rows(&next.asserted),
        BTreeSet::from([(link(length + 1).to_string(), 0)])
    );
    Ok(())
}

/// A count kept live, whose most a commit raises past where it is stopped,
/// is refused as one read afresh is, and not followed on: working out which
/// rows lost the most they were counted under stays among the rows held. It
/// answers again once the most is lowered.
async fn raised_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let most = |most: u128| -> Result<Changes> {
        let mut facts = Changes::new();
        let is = Value::UnsignedInt(most);
        facts.associate("l/most".parse()?, link(0), is, Cardinality::Many);
        Ok(facts)
    };
    arrive(&branch, session, chain(counting_to_most(), 0)?).await?;
    arrive(&branch, session, most(10)?).await?;
    branch.refresh(session).await?;
    let mut subscription = branch.subscribe(asking("l/count")?);
    let first = subscription.poll(session).await?.expect("an answer");
    assert_eq!(rows(&first.asserted).len(), 11);

    for (before, after) in [(10, 1_000_000_000), (1_000_000_000, 20)] {
        branch
            .transaction()
            .retract(most(before)?)
            .assert(most(after)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let selected = branch
            .query()
            .select(asking("l/count")?)
            .perform(session)
            .try_vec()
            .await;
        let live = subscription.poll(session).await;
        if after == 20 {
            assert_eq!(rows(&selected?).len(), 21);
            assert_eq!(rows(&live?.expect("an answer").asserted).len(), 10);
        } else {
            assert!(matches!(
                selected,
                Err(EvaluationError::FixpointDivergence { .. })
            ));
            assert!(
                live.as_ref()
                    .is_err_and(|error| error.to_string().contains("did not converge")),
                "a live read is refused as a fresh one"
            );
        }
    }
    Ok(())
}

/// How far each thing is, worked out by two relations in turn: one holds
/// what is an even number of steps away and one what is an odd number.
fn measuring_in_turn() -> Vec<Json> {
    let mut rules = vec![rule("l/even", "a", "s", vec![read("l/start", "a", "s")])];
    for (to, from) in [("l/odd", "l/even"), ("l/even", "l/odd")] {
        let when = vec![
            read(from, "a", "m"),
            read("l/next", "a", "b"),
            more("m", "n"),
        ];
        rules.push(rule(to, "b", "n", when));
    }
    rules
}

/// Around the round the derivations are followed from, a recursion answers
/// as below it: a live chain that grows past it by a link and shrinks again,
/// two relations that take turns, and a relation read for many things by one
/// rule. Each live answer is what a read afresh answers.
async fn threshold_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    // What is `n` links away is found in round `n + 1`.
    let length = 998;
    let mut rules: Vec<Json> = measuring().into_iter().chain(measuring_in_turn()).collect();
    rules.push(rule(
        "l/marked",
        "a",
        "n",
        vec![read("l/end", "a", "e"), read("l/far", "a", "n")],
    ));
    let mut arrived = chain(rules, length)?;
    let marks = |at: usize| at.is_multiple_of(50);
    for at in (0..=length + 4).filter(|at| marks(*at)) {
        let is = Value::Boolean(true);
        arrived.associate("l/end".parse()?, link(at), is, Cardinality::Many);
    }
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;

    let expected = |the: &str, length: usize| -> BTreeSet<(String, u128)> {
        (0..=length)
            .filter(|at| match the {
                "l/even" => at % 2 == 0,
                "l/odd" => at % 2 == 1,
                "l/marked" => marks(*at),
                _ => true,
            })
            .map(|at| (link(at).to_string(), at as u128))
            .collect()
    };
    let asked = ["l/far", "l/even", "l/odd", "l/marked"];
    let mut live = Vec::new();
    for the in asked {
        let mut subscription = branch.subscribe(asking(the)?);
        let first = subscription.poll(session).await?.expect("an answer");
        let held = rows(&first.asserted);
        assert!(held == expected(the, length), "{the}");
        live.push((the, subscription, held));
    }
    let lengths = [999, 1_000, 1_001, 1_002, 1_001, 1_000, 999, 998];
    let mut before = length;
    for length in lengths {
        let mut link = Changes::new();
        leads(&mut link, before.min(length), before.max(length))?;
        let transaction = branch.transaction();
        let transaction = if length > before {
            transaction.assert(link)
        } else {
            transaction.retract(link)
        };
        transaction.commit().publish().perform(session).await?;
        before = length;
        for (the, subscription, held) in &mut live {
            if let Some(next) = subscription.poll(session).await? {
                for row in rows(&next.retracted) {
                    assert!(held.remove(&row), "{the} {length} {row:?}");
                }
                held.extend(rows(&next.asserted));
            }
            assert!(*held == expected(the, length), "{the} {length}, live");
            let afresh = branch
                .query()
                .select(asking(the)?)
                .perform(session)
                .try_vec()
                .await?;
            assert!(
                rows(&afresh) == expected(the, length),
                "{the} {length}, afresh"
            );
        }
    }
    for (the, subscription, _) in &live {
        if *the != "l/marked" {
            assert_eq!(subscription.recomputes(), 1, "{the} is carried on");
        }
    }
    Ok(())
}

/// The most a count about one thing answers for is the same whichever order
/// its rules and facts arrive in.
async fn most_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for backwards in [false, true] {
        for (most, answers) in [(999, true), (1_999, true), (2_000, false)] {
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            let mut bound = Changes::new();
            let is = Value::UnsignedInt(most);
            bound.associate("l/most".parse()?, link(0), is, Cardinality::Many);
            let mut rules = counting_to_most();
            if backwards {
                rules.reverse();
                arrive(&branch, session, bound).await?;
                for rule in rules {
                    let mut arrived = Changes::new();
                    serde_json::from_value::<DeduceDescriptor>(rule)?
                        .compile()?
                        .assert(&mut arrived);
                    arrive(&branch, session, arrived).await?;
                }
                arrive(&branch, session, chain(Vec::new(), 0)?).await?;
            } else {
                arrive(&branch, session, chain(rules, 0)?).await?;
                arrive(&branch, session, bound).await?;
            }
            branch.refresh(session).await?;
            let selected = branch
                .query()
                .select(asking("l/count")?)
                .perform(session)
                .try_vec()
                .await;
            if answers {
                let expected = (0..=most).map(|at| (link(0).to_string(), at)).collect();
                assert!(rows(&selected?) == expected, "{most} {backwards}");
            } else {
                assert!(
                    matches!(selected, Err(EvaluationError::FixpointDivergence { .. })),
                    "{most} {backwards}"
                );
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_alike_around_the_round_it_follows_from_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    threshold_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_answers_alike_around_the_round_it_follows_from_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_alike_around_the_round_it_follows_from_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    threshold_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_counts_to_the_same_most_in_any_order_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    most_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_counts_to_the_same_most_in_any_order_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_counts_to_the_same_most_in_any_order_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    most_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_follows_a_chain_of_any_length_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    chain_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_follows_a_chain_of_any_length_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_a_chain_of_any_length_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    chain_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_a_recursion_without_end_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    endless_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_refuses_a_recursion_without_end_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_recursion_without_end_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    endless_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_a_live_count_raised_past_its_end_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    raised_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_refuses_a_live_count_raised_past_its_end_on_a_volatile_branch` pins
/// the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_live_count_raised_past_its_end_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    raised_scenario(&session, &peer).await
}
