//! A read from outside a cycle of rules asks whether a fact of it was deduced:
//! it answers as it does of the same rules drawn out into a chain with no
//! cycle. One that names the cause, the same constant for every fact, does not
//! fail either, and a replica that pulls the two halves from two others goes on
//! committing. No definition says a rule that names the cause: a branch holds
//! none, and commits beside the body of one.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::descriptor::ConceptConclusion;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor, body::WRITES_FORMAT};
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Parameters,
    Proposition, Relation, Term, TypeError,
};
use serde_json::{Value as Json, json};

use super::unsaid::{assert_never_fires, invalid, laying};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Download};

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn entity(name: &str) -> Entity {
    format!("id:{name}").parse().expect("an entity")
}

fn claim(the: &str, of: &str, is: &str) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: entity(of),
        is: Value::String(is.into()),
        cardinality: Some(Cardinality::Many),
    }
}

/// `to(this) = value` for each `from(this) = value`, `to` under `cardinality`.
fn copies(to: &str, from: &str, cardinality: &str) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "value": { "the": from, "as": "text:", "cardinality": "many" } } },
            "where": { "this": variable("this"), "value": variable("value") }
        }],
        "deduce": [{
            "attribute": { "the": to, "as": "text:", "cardinality": cardinality },
            "of": variable("this"),
            "is": variable("value")
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// The rules of a ring: `ring/a` holds what `ring/source` does, and what it
/// holds comes back to it by `ring/b`.
fn ring() -> Result<Vec<DeductiveRule>> {
    Ok(vec![
        copies("ring/a", "ring/source", "many")?,
        copies("ring/b", "ring/a", "many")?,
        copies("ring/a", "ring/b", "many")?,
    ])
}

/// The variables `query` binds, of those [`asks`] names.
fn bound(query: &AttributeQuery) -> Vec<&'static str> {
    let names = [
        ("this", query.of().name()),
        ("value", query.is().name()),
        ("deduced", query.deduced().name()),
        ("cause", query.cause().name()),
    ];
    let bound = names.into_iter().filter(|(_, named)| named.is_some());
    bound.map(|(name, _)| name).collect()
}

/// A read of `the`, of `of` where given, asking `deduced`, and naming the cause.
fn asks(
    the: &str,
    of: Option<&str>,
    cardinality: Cardinality,
    deduced: Term<bool>,
    cause: bool,
) -> AttributeQuery {
    AttributeQuery::new(
        Term::from(relation(the)),
        match of {
            Some(of) => Term::from(entity(of)),
            None => Term::<Entity>::var("this"),
        },
        Term::var("value"),
        match cause {
            true => Term::var("cause"),
            false => Term::blank(),
        },
        Some(cardinality),
    )
    .with_deduced(deduced)
}

fn spelled(rows: Vec<PremiseRow>, select: &[&str]) -> Vec<String> {
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            let of = |name: &&str| match row.get(name) {
                Some(Value::String(text)) => text.clone(),
                Some(Value::Entity(entity)) => entity.to_string(),
                Some(other) => format!("{other:?}"),
                None => "-".to_string(),
            };
            select.iter().map(of).collect::<Vec<_>>().join(" ")
        })
        .collect();
    spelled.sort();
    spelled
}

async fn rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    read: AttributeQuery,
) -> Result<Vec<String>> {
    let select = bound(&read);
    let query = PremiseQuery::new(vec![read.into()], select.iter().copied())?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(spelled(rows, &select))
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    claims: Vec<AttributeStatement>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for claim in claims {
        transaction = transaction.assert(claim);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
) -> Result<()> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// Every way of asking is answered of `ring/a` as of `chain/a`, which the same
/// rules derive without a cycle: once round is as far as a value goes.
async fn alike_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    for head in ["many", "one"] {
        let branch = repository.branch(head).open().perform(session).await?;
        install(
            &branch,
            session,
            &[
                copies("ring/a", "ring/source", head)?,
                copies("ring/b", "ring/a", "many")?,
                copies("ring/a", "ring/b", head)?,
                copies("chain/first", "ring/source", "many")?,
                copies("chain/b", "chain/first", "many")?,
                copies("chain/a", "ring/source", head)?,
                copies("chain/a", "chain/b", head)?,
            ],
        )
        .await?;
        let stored = |of: &str, is: &str| {
            let places = ["ring/a", "chain/a", "chain/first"];
            places.map(|the| claim(the, of, is)).to_vec()
        };
        commit(&branch, session, vec![claim("ring/source", "a", "one")]).await?;
        let both = vec![
            claim("ring/source", "a", "two"),
            claim("ring/source", "b", "three"),
        ];
        commit(&branch, session, both).await?;
        commit(&branch, session, stored("a", "one")).await?;
        commit(&branch, session, stored("c", "four")).await?;

        for cardinality in [Cardinality::Many, Cardinality::One] {
            for of in [None, Some("a"), Some("c")] {
                for deduced in [Term::from(true), Term::from(false), Term::var("deduced")] {
                    for cause in [false, true] {
                        let read = |the| asks(the, of, cardinality, deduced.clone(), cause);
                        let found = rows(&branch, session, read("ring/a")).await?;
                        assert_eq!(
                            found,
                            rows(&branch, session, read("chain/a")).await?,
                            "{head} {cardinality:?} {of:?} {deduced:?} {cause}"
                        );
                        assert!(!found.is_empty(), "{head} {of:?} {deduced:?}");
                    }
                }
            }
        }
        let read = |deduced: bool| {
            let deduced = Term::from(deduced);
            asks("ring/a", None, Cardinality::Many, deduced, false)
        };
        assert_eq!(
            rows(&branch, session, read(true)).await?,
            ["id:a one", "id:a two", "id:b three", "id:c four"]
        );
        assert_eq!(
            rows(&branch, session, read(false)).await?,
            ["id:a one", "id:c four"]
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_of_a_cycle_as_of_a_chain_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    alike_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_of_a_cycle_as_of_a_chain_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    alike_scenario(&session, &peer).await
}

/// `ring/seen(this) = value` for each `ring/a(this) = value` that was deduced,
/// or, where `cause`, that `ring/source` holds, the two joined on their
/// cause, which is the same constant for every fact: that one is refused as no
/// definition says it, and is read from the body an older release stored. Where it is not there.
fn effect(cause: bool) -> Result<InductiveRule> {
    let when = asking_of_the_ring(cause)?;
    let rule = json!({
        "when": when,
        "unless": [reads("ring/seen", "this", "value")],
        "induce": { "assert": [seen()] }
    });
    let descriptor: InduceDescriptor = serde_json::from_value(rule.clone())?;
    if !cause {
        return Ok(descriptor.compile()?);
    }
    let refused = descriptor.compile();
    assert!(
        matches!(&refused, Err(TypeError::NoDefinition { rule, .. }) if rule.contains("ring/seen")),
        "{refused:?}"
    );
    let body = serde_ipld_dagcbor::to_vec(&json!({ "format": WRITES_FORMAT, "rule": rule }))?;
    InductiveRule::read_unstored(&body).ok_or_else(|| anyhow::anyhow!("the body holds no rule"))
}

/// What [`effect`] writes of the ring, as a rule that a read lays concludes it.
fn deduction(cause: bool) -> Result<DeductiveRule> {
    let when = asking_of_the_ring(cause)?;
    let rule = json!({ "when": when, "deduce": [seen()] });
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile_unstored()?)
}

/// `ring/seen(this) = value`.
fn seen() -> Json {
    json!({
        "attribute": { "the": "ring/seen", "as": "text:", "cardinality": "many" },
        "of": variable("this"),
        "is": variable("value")
    })
}

/// The premises of [`effect`].
fn asking_of_the_ring(cause: bool) -> Result<Vec<Json>> {
    let mut when = vec![serde_json::to_value(Proposition::from(asks(
        "ring/a",
        None,
        Cardinality::Many,
        if cause {
            Term::blank()
        } else {
            Term::from(true)
        },
        cause,
    )))?];
    if cause {
        when.push(serde_json::to_value(Proposition::from(
            AttributeQuery::new(
                Term::from(relation("ring/source")),
                Term::<Entity>::var("this"),
                Term::var("value"),
                Term::var("cause"),
                Some(Cardinality::Many),
            ),
        ))?);
    }
    Ok(when)
}

/// One replica saves an effect that asks of `ring/a`, another the ring. Each is
/// accepted, and whichever pulls the other goes on: a commit of an unrelated
/// fact lands, and the effect fires on what the ring derives after. So does one
/// that saves both itself.
///
/// An effect that names the cause is no rule here. What an older release stored
/// of it arrives in its place: the replica goes on as well, writes nothing by
/// it and reports it, and a read that lays the same rule answers by the ring.
async fn effect_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let plain = |the: &str| asks(the, None, Cardinality::Many, Term::blank(), false);
    for cause in [false, true] {
        for way in ["effect pulls", "ring pulls", "effect first", "ring first"] {
            let named = |it: &str| format!("{}-{cause}-{it}", way.replace(' ', "-"));
            let (one, other) = (named("one"), named("other"));
            let one = repository
                .branch(one.as_str())
                .open()
                .perform(session)
                .await?;
            commit(&one, session, vec![claim("ring/source", "old", "old")]).await?;
            let other = match way {
                "effect pulls" | "ring pulls" => {
                    let other = repository.branch(other.as_str());
                    let other = other.open().perform(session).await?;
                    let pulled = other.pull(Download::MinimalRanges).from(&one);
                    pulled.perform(session).await?;
                    other
                }
                _ => one.clone(),
            };
            if way == "ring first" {
                install(&other, session, &ring()?).await?;
            }
            let effect = effect(cause)?;
            if cause {
                let mut stored = Changes::new();
                (&effect).assert(&mut stored);
                arrive(&one, session, stored).await?;
                one.refresh(session).await?;
            } else {
                let saved = one.transaction().assert(&effect).commit().publish();
                saved.perform(session).await?;
            }
            if way != "ring first" {
                install(&other, session, &ring()?).await?;
            }
            let (here, there) = match way {
                "ring pulls" => (&other, &one),
                _ => (&one, &other),
            };
            if way.ends_with("pulls") {
                let pulled = here.pull(Download::MinimalRanges).from(there);
                pulled.perform(session).await?;
            }

            commit(here, session, vec![claim("ring/apart", "new", "apart")]).await?;
            assert_eq!(
                rows(here, session, plain("ring/apart")).await?,
                ["id:new apart"],
                "{way} {cause}"
            );
            commit(here, session, vec![claim("ring/source", "new", "new")]).await?;
            let mut seen = rows(here, session, plain("ring/seen")).await?;
            if cause {
                assert!(seen.is_empty(), "{way}: {seen:?}");
                let aside = invalid(here, session).await?;
                assert!(aside.contains(&effect.this()), "{way}: {aside:?}");
                let read = plain("ring/seen");
                let select = bound(&read);
                let query = PremiseQuery::new(vec![read.into()], select.iter().copied())?;
                let deduction = deduction(cause)?;
                let layer = laying(here.query(), [&deduction]);
                let found = layer.select(query).perform(session).try_vec().await?;
                seen = spelled(found, &select);
            }
            assert!(
                seen.contains(&"id:new new".to_string()),
                "{way} {cause}: {seen:?}"
            );
        }
    }
    let apart = repository.branch("apart").open().perform(session).await?;
    assert_never_fires(&apart, session, &effect(true)?).await
}

#[dialog_common::test]
async fn it_commits_beside_an_effect_that_asks_of_a_cycle_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    effect_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_commits_beside_an_effect_that_asks_of_a_cycle_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    effect_scenario(&session, &peer).await
}

/// A subscription that asks follows a fact as it comes to be deduced, stored
/// beside it, and no longer deduced: each poll says what a new query would.
#[dialog_common::test]
async fn it_follows_whether_a_fact_of_a_cycle_was_deduced() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    for asked in [Term::from(true), Term::from(false), Term::var("deduced")] {
        let name = format!("{asked:?}").replace(|it: char| !it.is_ascii_alphanumeric(), "-");
        let branch = repository
            .branch(name.as_str())
            .open()
            .perform(&session)
            .await?;
        install(&branch, &session, &ring()?).await?;
        let read = || asks("ring/a", None, Cardinality::Many, asked.clone(), false);
        let select = bound(&read());
        let mut subscription = branch.subscribe(PremiseQuery::new(
            vec![read().into()],
            select.iter().copied(),
        )?);
        let mut held: Vec<String> = Vec::new();
        for turn in 0..6 {
            let source = claim("ring/source", "a", "one");
            let stored = claim("ring/a", "a", "one");
            let transaction = branch.transaction();
            let transaction = match turn {
                0 => transaction.assert(claim("ring/apart", "a", "apart")),
                1 => transaction.assert(source),
                2 => transaction.assert(stored),
                3 => transaction.retract(source),
                4 => transaction.assert(claim("ring/source", "b", "two")),
                _ => transaction.retract(stored),
            };
            transaction.commit().publish().perform(&session).await?;
            if let Some(change) = subscription.poll(&session).await? {
                let gone = spelled(change.retracted, &select);
                held.retain(|row| !gone.contains(row));
                held.extend(spelled(change.asserted, &select));
                held.sort();
            }
            assert_eq!(
                held,
                rows(&branch, &session, read()).await?,
                "{asked:?} after {turn}"
            );
        }
    }
    Ok(())
}

fn reads(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": variable(of), "is": variable(is) }
    })
}

/// `one/value(this) = value` for each `from(this) = value` of a thing that
/// has a `beside`.
fn beside(from: &str, beside: &str) -> Result<DeductiveRule> {
    concludes_one(vec![
        reads(from, "this", "value"),
        reads(beside, "this", "with"),
    ])
}

/// A rule that derives nothing, as nothing is `one/up`, and puts `one/value`
/// on a cycle.
fn closes_the_cycle() -> Result<DeductiveRule> {
    concludes_one(vec![
        reads("one/up", "this", "above"),
        reads("one/value", "above", "value"),
    ])
}

fn concludes_one(when: Vec<Json>) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": when,
        "deduce": [{
            "attribute": { "the": "one/value", "cardinality": "one" },
            "of": variable("this"),
            "is": variable("value")
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// Of a relation of one value that several rules derive, a read that asks
/// picks the value a plain one does, and a rule that only closes a cycle moves
/// neither (#2040). Random writes, each in a commit of its own, as which value
/// is the newest is what a pick goes by.
#[dialog_common::test]
async fn it_picks_the_same_value_asked_or_not_on_a_cycle_or_off() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut below = |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) as usize % bound
    };
    let mut apart = Vec::new();
    for program in 0..150 {
        let mut writes = Vec::new();
        for at in 0..3 {
            writes.push((format!("one/from{at}"), "1"));
            writes.push((format!("one/from{at}"), "2"));
            writes.push((format!("one/beside{at}"), "0"));
        }
        for at in (1..writes.len()).rev() {
            writes.swap(at, below(at + 1));
        }
        writes.truncate(4 + below(5));
        let mut picked = Vec::new();
        for cycle in [false, true] {
            let name = format!("one-{program}-{cycle}");
            let branch = repository.branch(name.as_str());
            let branch = branch.open().perform(&session).await?;
            let mut rules = Vec::new();
            for at in 0..3 {
                rules.push(beside(
                    &format!("one/from{at}"),
                    &format!("one/beside{at}"),
                )?);
            }
            if cycle {
                rules.push(closes_the_cycle()?);
            }
            install(&branch, &session, &rules).await?;
            for (the, is) in &writes {
                commit(&branch, &session, vec![claim(the, "a", is)]).await?;
            }
            for deduced in [Term::blank(), Term::from(true)] {
                let read = asks("one/value", None, Cardinality::One, deduced, false);
                picked.push(rows(&branch, &session, read).await?);
            }
        }
        if picked.iter().any(|rows| *rows != picked[0]) {
            apart.push(format!("{program}: {picked:?} of {writes:?}"));
        }
    }
    assert!(apart.is_empty(), "{}", apart.join("\n"));
    Ok(())
}

/// `ring/a` of every thing, one value of each and only a text: as a premise
/// that asks whether it was deduced, and as a concept, whose recursion is
/// carried on from change to change.
fn typed(deduced: bool) -> Result<(PremiseQuery, ConceptQuery)> {
    let text = || Term::<String>::var("value");
    let read = AttributeQuery::new(
        Term::from(relation("ring/a")),
        Term::<Entity>::var("this"),
        text().into(),
        Term::blank(),
        Some(Cardinality::One),
    );
    let premise = PremiseQuery::new(
        vec![read.with_deduced(Term::from(deduced)).into()],
        ["this", "value"],
    )?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), text().into());
    let predicate = serde_json::from_value(json!({
        "with": { "value": { "the": "ring/a", "as": "text:", "cardinality": "one" } }
    }))?;
    Ok((premise, ConceptQuery { predicate, terms }))
}

/// A live read that asks whether a fact of a cycle was deduced, and reads one
/// type of it, holds what one asked anew answers: also where a change leaves
/// every row of the cycle as it was, and moves only what is stored beside them.
#[dialog_common::test]
async fn it_follows_a_cycle_asked_by_a_type() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let mut answered = [0, 0];
    for deduced in [true, false] {
        let branch = repository.branch(format!("typed-{deduced}"));
        let branch = branch.open().perform(&session).await?;
        install(&branch, &session, &ring()?).await?;
        let (premise, concept) = typed(deduced)?;
        let mut by_premise = branch.subscribe(premise.clone());
        let mut by_concept = branch.subscribe(concept.clone());
        let number = AttributeStatement {
            is: Value::from(7u128),
            ..claim("ring/a", "a", "")
        };
        let turns = [
            (claim("ring/source", "a", "one"), true),
            (claim("ring/source", "b", "two"), true),
            (claim("ring/a", "a", "one"), true),
            (number.clone(), true),
            (claim("ring/a", "c", "three"), true),
            (claim("ring/source", "a", "one"), false),
            (number, false),
            (claim("ring/a", "a", "one"), false),
        ];
        for (turn, (change, holds)) in turns.into_iter().enumerate() {
            let transaction = branch.transaction();
            let transaction = match holds {
                true => transaction.assert(change),
                false => transaction.retract(change),
            };
            transaction.commit().publish().perform(&session).await?;
            by_premise.poll(&session).await?;
            by_concept.poll(&session).await?;
            let anew: Vec<PremiseRow> = branch
                .query()
                .select(premise.clone())
                .perform(&session)
                .try_vec()
                .await?;
            let anew = spelled(anew, &["this", "value"]);
            let held = spelled(by_premise.results().to_vec(), &["this", "value"]);
            assert_eq!(held, anew, "premise, {deduced} after {turn}");
            let told = |rows: &[ConceptConclusion]| {
                let mut told: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
                told.sort();
                told
            };
            let fresh: Vec<ConceptConclusion> = branch
                .query()
                .select(concept.clone())
                .perform(&session)
                .try_vec()
                .await?;
            assert_eq!(
                told(by_concept.results()),
                told(&fresh),
                "concept, {deduced} after {turn}"
            );
            assert!(
                fresh.len() >= anew.len(),
                "{deduced} after {turn}: {anew:?}"
            );
            answered[usize::from(deduced)] += anew.len();
        }
    }
    assert!(answered.iter().all(|rows| *rows > 0), "{answered:?}");
    Ok(())
}

/// `ring/a` of a thing read four ways at once: whether each fact was deduced
/// and in which layer it is, every value, and the one value it elects.
fn every_way() -> Result<PremiseQuery> {
    let read = |value: &str, cardinality| {
        AttributeQuery::new(
            Term::from(relation("ring/a")),
            Term::<Entity>::var("this"),
            Term::var(value),
            Term::blank(),
            Some(cardinality),
        )
    };
    Ok(PremiseQuery::new(
        vec![
            read("each", Cardinality::Many)
                .with_deduced(Term::var("deduced"))
                .into(),
            read("each", Cardinality::Many)
                .with_layer(Term::var("layer"))
                .into(),
            read("other", Cardinality::Many).into(),
            read("elected", Cardinality::One).into(),
        ],
        ["this", "each", "deduced", "layer", "other", "elected"],
    )?)
}

/// What a live read keeps of a cycle from one change to the next still says
/// whether each fact was deduced and which layer it is in, as a read asked
/// anew does, where one query reads the cycle several ways and the ways share
/// the rows kept of it. The cycle itself is followed beside it, carried from
/// change to change.
#[dialog_common::test]
async fn it_follows_a_cycle_read_several_ways_at_once() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch = repository.branch("ways").open().perform(&session).await?;
    install(&branch, &session, &ring()?).await?;
    let ways = ["this", "each", "deduced", "layer", "other", "elected"];
    let concept = |cardinality: &str| -> Result<ConceptQuery> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("value".into(), Term::var("value"));
        let predicate = serde_json::from_value(json!({
            "with": { "value": { "the": "ring/a", "as": "text:", "cardinality": cardinality } }
        }))?;
        Ok(ConceptQuery { predicate, terms })
    };
    let concepts = [concept("one")?, concept("many")?];
    let mut asked = branch.subscribe(every_way()?);
    let mut carried = concepts.clone().map(|query| branch.subscribe(query));

    let mut state = 0x51ed_270b_9f4a_7c15u64;
    let mut roll = |among: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) as usize % among
    };
    let (mut deduced, mut written) = (0, 0);
    for turn in 0..60 {
        let the = ["ring/source", "ring/a", "ring/b"][roll(3)];
        let fact = claim(the, ["a", "b"][roll(2)], ["one", "two", "three"][roll(3)]);
        let transaction = branch.transaction();
        let transaction = match roll(5) < 3 {
            true => transaction.assert(fact),
            false => transaction.retract(fact),
        };
        transaction.commit().publish().perform(&session).await?;

        asked.poll(&session).await?;
        let anew = branch
            .query()
            .select(every_way()?)
            .perform(&session)
            .try_vec()
            .await?;
        let anew = spelled(anew, &ways);
        assert_eq!(spelled(asked.results().to_vec(), &ways), anew, "{turn}");
        deduced += anew.iter().filter(|row| row.contains("true")).count();
        written += anew.iter().filter(|row| row.contains("false")).count();

        for (live, query) in carried.iter_mut().zip(&concepts) {
            live.poll(&session).await?;
            let told = |rows: &[ConceptConclusion]| {
                let mut told: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
                told.sort();
                told
            };
            let anew: Vec<ConceptConclusion> = branch
                .query()
                .select(query.clone())
                .perform(&session)
                .try_vec()
                .await?;
            assert_eq!(told(live.results()), told(&anew), "carried, {turn}");
        }
    }
    assert!(deduced > 0 && written > 0, "{deduced} {written}");
    Ok(())
}
