//! A subscription follows the first rule for one entry of a keyed
//! collection, and its last one going (#1276). A rule reads the entry
//! `k.d/c` through the collection `k.d` while no rule concludes `k.d/c`
//! itself, so the first such rule changes what it reads. Run on the
//! volatile and the filesystem providers, the rule committed here and
//! arriving from a peer.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;
use std::slice::from_ref;

use anyhow::{Result, ensure};
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Subscription};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var("e"), "is": var("v") }
    })
}

fn rule(notation: Json) -> Result<DeductiveRule> {
    Ok(serde_json::from_value::<DeduceDescriptor>(notation)?.compile()?)
}

/// `the` of an entity is what its `from` is.
fn deriving(the: &str, from: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var("e"),
            "is": var("v")
        }],
        "when": [read(from)]
    }))
}

/// The entry `c` of the collection `k.d` is what `from` is.
fn entering(from: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": [{
            "attribute": {
                "the": { "domain": "k.d", "keyed": "dictionary" },
                "cardinality": "many"
            },
            "of": var("e"),
            "is": var("v"),
            "key": "c"
        }],
        "when": [read(from)]
    }))
}

/// How the watched relation `x/v` reads the entry `k.d/c`.
#[derive(Clone, Copy, Debug)]
enum Reader {
    /// It is the entry.
    Entry,
    /// It is `x/n`, beside the entry if there is one.
    Optional,
    /// It is `x/n`, where there is no entry.
    Negated,
    /// It is `x/w`, which a rule of its own reads from the entry.
    Through,
    /// It is the entry, read together with `x/n` of the same thing.
    Beside,
}

impl Reader {
    fn rules(self) -> Result<Vec<DeductiveRule>> {
        let entry = |is: &str| {
            let mut entry = read("k.d/c");
            entry["where"]["is"] = var(is);
            entry
        };
        let head = |is: &str| {
            json!([{
                "attribute": { "the": "x/v", "cardinality": "many" },
                "of": var("e"),
                "is": var(is)
            }])
        };
        Ok(match self {
            Reader::Entry => vec![deriving("x/v", "k.d/c")?],
            Reader::Through => vec![deriving("x/v", "x/w")?, deriving("x/w", "k.d/c")?],
            Reader::Beside => {
                let mut beside = read("x/n");
                beside["where"]["is"] = var("n");
                vec![rule(json!({
                    "deduce": head("v"),
                    "when": [beside, entry("v")]
                }))?]
            }
            Reader::Optional => {
                let mut optional = entry("o");
                optional["assert"]["optional"] = json!(true);
                vec![rule(json!({
                    "deduce": head("s"),
                    "when": [
                        read("x/n"),
                        optional,
                        { "assert": "coalesce",
                          "where": { "source": var("o"), "fallback": 0, "is": var("s") } }
                    ]
                }))?]
            }
            Reader::Negated => vec![rule(json!({
                "deduce": head("v"),
                "when": [read("x/n")],
                "unless": [entry("v")]
            }))?],
        })
    }
}

fn select(the: &str) -> Result<PremiseQuery> {
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(read(the))?);
    Ok(PremiseQuery::new(vec![premise], ["e", "v"])?)
}

/// The entry read as a concept, by itself or with `x/n` beside it.
fn select_concept(beside: bool) -> Result<PremiseQuery> {
    let field = |the: &str| json!({ "the": the, "cardinality": "many" });
    let mut with = json!({ "v": field("k.d/c") });
    let mut terms = json!({ "this": var("e"), "v": var("v") });
    if beside {
        with["n"] = field("x/n");
        terms["n"] = var("n");
    }
    let premise = json!({ "assert": { "with": with }, "where": terms });
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(premise)?);
    Ok(PremiseQuery::new(vec![premise], ["e", "v"])?)
}

fn spelled(rows: &[PremiseRow]) -> BTreeSet<String> {
    rows.iter()
        .map(|row| format!("{:?} {:?}", row.get("e"), row.get("v")))
        .collect()
}

/// Two entities with `x/n`, and nothing stored of `k.d`, `x/v` or `q/q`.
fn facts() -> Result<Vec<AttributeStatement>> {
    [("person:alice", 1u128), ("person:bob", 7)]
        .into_iter()
        .map(|(of, is)| {
            Ok(AttributeStatement {
                the: Relation::from("x/n".parse::<CorpusRelation>()?),
                of: of.parse::<Entity>()?,
                is: Value::UnsignedInt(is),
                cardinality: Some(Cardinality::Many),
            })
        })
        .collect()
}

/// Land the rules of one step: committed here, or as a peer's arrive.
async fn land<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
    here: bool,
    added: bool,
) -> Result<()> {
    if here {
        let mut transaction = branch.transaction();
        for rule in rules {
            transaction = match added {
                true => transaction.assert(rule),
                false => transaction.retract(rule),
            };
        }
        transaction.commit().publish().perform(session).await?;
    } else {
        let mut changes = Changes::new();
        for rule in rules {
            match added {
                true => rule.assert(&mut changes),
                false => rule.retract(&mut changes),
            }
        }
        arrive(branch, session, changes).await?;
        branch.refresh(session).await?;
    }
    Ok(())
}

/// The collection's rule reads one relation and the entry's own the other,
/// one of which holds facts: at each step, `held` agrees with a select.
async fn follows<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    reader: Reader,
    (collection, own): (&str, &str),
    here: bool,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction();
    for fact in facts()? {
        transaction = transaction.assert(fact);
    }
    transaction.commit().publish().perform(session).await?;

    // The derived relation, and the entry asked for directly: by its name, and
    // as a concept.
    let mut live: Vec<(PremiseQuery, Subscription<PremiseQuery>, BTreeSet<String>)> = [
        select("x/v")?,
        select("k.d/c")?,
        select_concept(false)?,
        select_concept(true)?,
    ]
    .into_iter()
    .map(|query| (query.clone(), branch.subscribe(query), BTreeSet::new()))
    .collect();

    let mut first = reader.rules()?;
    let entry = entering(collection)?;
    first.push(entry.clone());
    // Each of these concludes what the entry is, whoever concludes that.
    let same = !matches!(reader, Reader::Optional | Reader::Negated);
    let own = [deriving("k.d/c", own)?];
    let second = [deriving("k.d/c", "q/r")?];
    let mut moved = false;
    for (step, rules, added) in [
        (
            "the reader and the collection's rule",
            first.as_slice(),
            true,
        ),
        ("the entry's first rule", &own, true),
        ("its second rule", &second, true),
        ("the first gone", &own, false),
        ("the last gone", &second, false),
        ("the collection's rule gone", from_ref(&entry), false),
    ] {
        land(&branch, session, rules, here, added).await?;
        let mut answered = Vec::new();
        for (query, subscription, held) in &mut live {
            let rows = branch
                .query()
                .select(query.clone())
                .perform(session)
                .try_vec()
                .await?;
            let fresh = spelled(&rows);
            let before = held.clone();
            if let Some(change) = subscription.poll(session).await? {
                for gone in spelled(&change.retracted) {
                    held.remove(&gone);
                }
                held.extend(spelled(&change.asserted));
            }
            ensure!(
                *held == fresh,
                "after {step}: live {held:?}, anew {fresh:?}"
            );
            moved |= step.starts_with("the entry's first") && *held != before;
            answered.push(fresh);
        }
        ensure!(
            !same || answered[0] == answered[1],
            "after {step}: the rule answers {:?}, the entry {:?}",
            answered[0],
            answered[1]
        );
        ensure!(
            answered[1..].iter().all(|answer| *answer == answered[1]),
            "after {step}: by its name, and as a concept: {:?}",
            &answered[1..]
        );
    }
    ensure!(moved, "the entry's first rule changes an answer");
    Ok(())
}

async fn follows_every_reader<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut wrong = Vec::new();
    for reader in [
        Reader::Entry,
        Reader::Optional,
        Reader::Negated,
        Reader::Through,
        Reader::Beside,
    ] {
        for reads in [("x/n", "q/q"), ("q/q", "x/n")] {
            for here in [true, false] {
                if let Err(error) = follows(session, peer, reader, reads, here).await {
                    wrong.push(format!("{reader:?}, {reads:?}, here {here}: {error:#}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_follows_the_first_rule_for_an_entry_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    follows_every_reader(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_follows_the_first_rule_for_an_entry_on_a_volatile_branch` covers the
/// same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_first_rule_for_an_entry_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    follows_every_reader(&session, &peer).await
}

/// Following the entry's rules wakes a query no more often: a rule for
/// another entry, a write elsewhere and a write of another entry do not wake
/// it, whether it reads the entry by a rule or by its name.
async fn wakes_no_more_often<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction();
    for fact in facts()? {
        transaction = transaction.assert(fact);
    }
    transaction.commit().publish().perform(session).await?;
    let mut rules = Reader::Entry.rules()?;
    rules.push(entering("x/n")?);
    land(&branch, session, &rules, true, true).await?;

    let mut named = branch.subscribe(select("k.d/c")?);
    let mut read = branch.subscribe(select("x/v")?);
    for subscription in [&mut named, &mut read] {
        subscription.poll(session).await?;
    }
    let fact = |the: &str, of: &str| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: Relation::from(the.parse::<CorpusRelation>()?),
            of: of.parse::<Entity>()?,
            is: Value::UnsignedInt(3),
            cardinality: Some(Cardinality::Many),
        })
    };
    for (step, evaluations) in [
        ("another entry", 0),
        ("elsewhere", 0),
        ("another entry's rule", 0),
        ("its own facts", 1),
    ] {
        match step {
            "another entry's rule" => {
                let other = [deriving("k.d/other", "x/n")?];
                land(&branch, session, &other, true, true).await?;
            }
            _ => {
                let fact = match step {
                    "another entry" => fact("k.d/other", "person:alice")?,
                    "elsewhere" => fact("q/z", "person:alice")?,
                    _ => fact("x/n", "person:carol")?,
                };
                let transaction = branch.transaction().assert(fact);
                transaction.commit().publish().perform(session).await?;
            }
        }
        for (name, subscription) in [("named", &mut named), ("read", &mut read)] {
            let work = |of: &Subscription<PremiseQuery>| of.recomputes() + of.maintenances();
            let before = work(subscription);
            subscription.poll(session).await?;
            let woken = work(subscription) - before;
            assert_eq!(woken, evaluations, "after {step}, {name}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_wakes_no_more_often_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    wakes_no_more_often(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_wakes_no_more_often_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_wakes_no_more_often_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    wakes_no_more_often(&session, &peer).await
}

/// An effect told of a thing by `q/go`, which reads the entry of it, by
/// itself or together with `x/n`, or which asks that there is none.
fn effect(says: &str, reads: &[&str], unless: bool) -> Result<InductiveRule> {
    let held = |the: &str, is: &str| {
        let mut read = read(the);
        read["where"]["is"] = var(is);
        read
    };
    let mut when = vec![held("q/go", "v")];
    let mut without = Vec::new();
    for the in reads {
        match unless {
            true => without.push(held(the, "v")),
            false => when.push(held(the, "v")),
        }
    }
    let mut body = json!({
        "when": when,
        "induce": { "assert": [{
            "attribute": { "the": says, "cardinality": "many" },
            "of": var("e"),
            "is": var("v")
        }] }
    });
    if unless {
        body["unless"] = json!(without);
    }
    Ok(serde_json::from_value::<InduceDescriptor>(body)?.compile()?)
}

/// An effect that reads one entry by its name sees what the collection's rule
/// concludes, as a rule does.
async fn effects_see_the_entry<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction().assert(&entering("x/n")?);
    for (says, reads, unless) in [
        ("y/alone", &["k.d/c"][..], false),
        ("y/beside", &["k.d/c", "x/n"], false),
        ("y/without", &["k.d/c"], true),
    ] {
        transaction = transaction.assert(&effect(says, reads, unless)?);
    }
    for fact in facts()? {
        transaction = transaction.assert(fact);
    }
    transaction.commit().publish().perform(session).await?;
    // Alice's entry is 1, and Bob's is 7 and no 2.
    let mut transaction = branch.transaction();
    for (of, is) in [("person:alice", 1u128), ("person:bob", 2)] {
        transaction = transaction.assert(AttributeStatement {
            the: Relation::from("q/go".parse::<CorpusRelation>()?),
            of: of.parse::<Entity>()?,
            is: Value::UnsignedInt(is),
            cardinality: Some(Cardinality::Many),
        });
    }
    transaction.commit().publish().perform(session).await?;
    let mut said = Vec::new();
    for the in ["y/alone", "y/beside", "y/without"] {
        let answered = branch
            .query()
            .select(select(the)?)
            .perform(session)
            .try_vec()
            .await?;
        said.push((the, spelled(&answered)));
    }
    let of = |name: &str| -> Vec<&str> {
        (said.iter())
            .filter(|(_, rows)| rows.iter().any(|row| row.contains(name)))
            .map(|(the, _)| *the)
            .collect()
    };
    let (alice, bob) = (of("alice"), of("bob"));
    assert_eq!(
        (alice, bob),
        (vec!["y/alone", "y/beside"], vec!["y/without"]),
        "{said:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_shows_an_effect_a_concluded_entry_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    effects_see_the_entry(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_shows_an_effect_a_concluded_entry_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_shows_an_effect_a_concluded_entry_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    effects_see_the_entry(&session, &peer).await
}

/// A cycle of rules through one entry of a collection: a person's entry is
/// their own `x/n`, and that of whoever they are `x/under`, whose `x/v` is
/// read from the entry by its name.
async fn goes_round_an_entry<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let handed = rule(json!({
        "deduce": [{
            "attribute": {
                "the": { "domain": "k.d", "keyed": "dictionary" },
                "cardinality": "many"
            },
            "of": var("e"),
            "is": var("v"),
            "key": "c"
        }],
        "when": [
            {
                "assert": { "the": { "symbol:": "x/under" }, "cardinality": "many" },
                "where": { "of": var("e"), "is": var("over") }
            },
            {
                "assert": { "the": { "symbol:": "x/v" }, "cardinality": "many" },
                "where": { "of": var("over"), "is": var("v") }
            }
        ]
    }))?;
    let mut live = branch.subscribe(select("x/v")?);
    live.poll(session).await?;
    let mut rules = Reader::Entry.rules()?;
    rules.extend([entering("x/n")?, handed]);
    land(&branch, session, &rules, true, true).await?;
    let mut transaction = branch.transaction();
    for fact in facts()? {
        transaction = transaction.assert(fact);
    }
    for (of, over) in [
        ("person:carol", "person:alice"),
        ("person:dave", "person:carol"),
    ] {
        transaction = transaction.assert(AttributeStatement {
            the: Relation::from("x/under".parse::<CorpusRelation>()?),
            of: of.parse::<Entity>()?,
            is: Value::Entity(over.parse()?),
            cardinality: Some(Cardinality::Many),
        });
    }
    transaction.commit().publish().perform(session).await?;
    let change = live.poll(session).await?;
    let told = change.map(|change| spelled(&change.asserted));
    for the in ["x/v", "k.d/c"] {
        let rows = branch
            .query()
            .select(select(the)?)
            .perform(session)
            .try_vec()
            .await?;
        let rows = spelled(&rows);
        for (name, is) in [("alice", 1), ("bob", 7), ("carol", 1), ("dave", 1)] {
            let row = format!("Some(Entity(person:{name})) Some(UnsignedInt({is}))");
            assert!(rows.contains(&row), "{the}: {row} of {rows:?}");
        }
        assert_eq!(rows.len(), 4, "{the}: {rows:?}");
        assert_eq!(told.as_ref(), Some(&rows), "{the}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_goes_round_an_entry_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    goes_round_an_entry(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_goes_round_an_entry_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_goes_round_an_entry_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    goes_round_an_entry(&session, &peer).await
}
