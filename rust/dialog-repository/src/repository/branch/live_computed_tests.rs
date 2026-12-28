//! A live query over a rule whose entities only a resolver gives: asked for
//! one, it computes them all, so a change that reaches many is answered
//! afresh, and one that reaches a few that are read is not.

use anyhow::{Context as _, Result};
use dialog_common::ConditionalSync;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::{Application, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Conclusion, Parameters, Premise, Term};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

use super::Branch;
use crate::Subscription;
use crate::helpers::test_repo;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn many(the: &str, kind: &str) -> Json {
    json!({ "the": the, "as": kind, "cardinality": "many" })
}

fn read(the: &str, kind: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "v": many(the, kind) } },
        "where": { "this": var(of), "v": var(is) }
    })
}

/// `the` of `?a` is `?z` where `when` holds.
fn rule(the: &str, when: Vec<Json>) -> Json {
    json!({
        "deduce": [{ "attribute": many(the, "text:"), "of": var("a"), "is": var("z") }],
        "when": when
    })
}

/// The state of every entry below each node looked at, which `tree/entry`
/// gives.
fn entries(the: &str) -> Json {
    let below = json!({
        "assert": "tree/span",
        "where": { "of": var("node"), "node": var("below") }
    });
    let entry = json!({
        "assert": "tree/entry",
        "where": { "of": var("below"), "entry": var("a"), "state": var("z") }
    });
    let looked = read("look/open", "entity:", "look", "node");
    rule(the, vec![looked, below, entry])
}

/// That something was told of `?a`.
fn told() -> Json {
    json!({
        "assert": { "with": { "v": many("note/told", "text:") } },
        "where": { "this": var("a"), "v": { "?": {} } }
    })
}

/// `rule`, where `premise` does not hold.
fn without(mut rule: Json, premise: Json) -> Json {
    rule["unless"] = json!([premise]);
    rule
}

fn every(the: &str) -> Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({ "with": { "v": many(the, "text:") } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("v".into(), Term::var("v"));
    Ok(ConceptQuery { predicate, terms })
}

/// The same read, as the premises of a select ask for it.
fn selected(the: &str) -> Result<PremiseQuery> {
    let premise = Premise::Assert(every(the)?.into());
    Ok(PremiseQuery::new(vec![premise], ["v"])?.this("this")?)
}

/// The things `rows` are about.
fn things<C: Conclusion>(rows: &[C]) -> BTreeSet<Entity> {
    rows.iter().map(|row| row.this().clone()).collect()
}

/// A live query, and what a host that takes each of its deltas holds.
struct Held<Q: Application> {
    query: Q,
    live: Subscription<Q>,
    things: BTreeSet<Entity>,
}

impl<Q: Application> Held<Q>
where
    Q: ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    fn new(branch: &Branch, query: Q) -> Self {
        Self {
            live: branch.subscribe(query.clone()),
            query,
            things: BTreeSet::new(),
        }
    }

    /// Poll, and check that what is held is what the query answers afresh.
    /// How many times it was answered afresh and maintained by then.
    async fn poll<S: dialog_peer::PeerSpace>(
        &mut self,
        branch: &Branch,
        session: &dialog_peer::Peer<S, dialog_peer::Session>,
    ) -> Result<(usize, usize)> {
        if let Some(delta) = self.live.poll(session).await? {
            for thing in things(&delta.retracted) {
                self.things.remove(&thing);
            }
            self.things.extend(things(&delta.asserted));
        }
        let source = branch.query();
        let afresh = source.select(self.query.clone()).perform(session);
        let afresh: Vec<_> = afresh.try_collect().await?;
        assert_eq!(self.things, things(&afresh));
        Ok((self.live.recomputes(), self.live.maintenances()))
    }
}

#[dialog_common::test]
async fn it_answers_afresh_where_one_entity_costs_them_all() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let commit = async |changes: Changes| -> Result<()> {
        let written = branch.transaction().assert(changes).commit();
        written.publish().perform(&session).await?;
        Ok(())
    };
    let mut facts = Changes::new();
    for rule in [
        entries("seen/state"),
        rule("seen/over", vec![read("seen/state", "text:", "a", "z")]),
        without(entries("seen/untold"), told()),
        entries("seen/both"),
        rule("seen/both", vec![read("note/flag", "text:", "a", "z")]),
        rule("seen/flag", vec![read("note/flag", "text:", "a", "z")]),
    ] {
        serde_json::from_value::<DeduceDescriptor>(rule)?
            .compile()?
            .assert(&mut facts);
    }
    let flag = |from: usize, to: usize| -> Result<Changes> {
        let mut changes = Changes::new();
        for at in from..to {
            let note: Entity = format!("note:{at}").parse()?;
            let flag = Value::String("up".into());
            changes.associate("note/flag".parse()?, note, flag, Cardinality::Many);
        }
        Ok(changes)
    };
    flag(0, 400)?.assert(&mut facts);
    commit(facts).await?;

    let mut computed = [
        Held::new(&branch, every("seen/state")?),
        Held::new(&branch, every("seen/over")?),
    ];
    let mut select = Held::new(&branch, selected("seen/state")?);
    let mut both = Held::new(&branch, every("seen/both")?);
    let mut read = Held::new(&branch, every("seen/flag")?);
    assert_eq!(select.poll(&branch, &session).await?, (1, 0));
    for held in computed.iter_mut().chain([&mut both, &mut read]) {
        assert_eq!(held.poll(&branch, &session).await?, (1, 0));
    }

    let mut tested = Held::new(&branch, every("seen/untold")?);
    assert_eq!(tested.poll(&branch, &session).await?, (1, 0));

    // One look at the root brings every entry below it.
    let revision = branch.revision().context("a revision")?;
    let root = Entity::from_node(revision.tree.hash())?;
    let mut look = Changes::new();
    look.associate(
        "look/open".parse()?,
        "look:1".parse::<Entity>()?,
        Value::Entity(root),
        Cardinality::Many,
    );
    commit(look).await?;
    for held in computed.iter_mut().chain([&mut tested]) {
        let polled = held.poll(&branch, &session).await?;
        assert!(held.things.len() > 1, "{} entries", held.things.len());
        assert_eq!(polled, (2, 0));
    }
    assert_eq!(select.poll(&branch, &session).await?, (2, 0));
    assert_eq!(select.things, computed[0].things);

    // Beside entries that are computed, two things that are read are asked for
    // one by one: both askings read less than the rows kept cost. 38 are not,
    // and all are where nothing is computed.
    let (afresh, maintained) = both.poll(&branch, &session).await?;
    read.poll(&branch, &session).await?;
    commit(flag(400, 402)?).await?;
    let polled = both.poll(&branch, &session).await?;
    assert_eq!(polled, (afresh, maintained + 1));
    assert_eq!(read.poll(&branch, &session).await?, (1, 1));
    commit(flag(402, 440)?).await?;
    let polled = both.poll(&branch, &session).await?;
    assert_eq!(polled, (afresh + 1, maintained + 1));
    assert_eq!(read.poll(&branch, &session).await?, (1, 2));
    Ok(())
}

/// Beside an open leaf, a rule reads 2,000 facts and gives a row for three
/// of them. A change of those costs what asking for three costs, once
/// one whole answer has been counted, and not the 2,000.
#[dialog_common::test]
async fn it_asks_for_a_few_where_the_whole_reads_much() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let commit = async |changes: Changes| -> Result<()> {
        let written = branch.transaction().assert(changes).commit();
        written.publish().perform(&session).await?;
        Ok(())
    };
    let put = |changes: &mut Changes, the: &str, at: usize, is: &str| -> Result<()> {
        let note: Entity = format!("note:{at}").parse()?;
        let is = Value::String(is.into());
        changes.associate(the.parse()?, note, is, Cardinality::Many);
        Ok(())
    };
    // A leaf of few entries, which is all of the tree there is yet.
    let mut few = Changes::new();
    for at in 0..8 {
        put(&mut few, "note/text", at, "text")?;
    }
    commit(few).await?;
    let leaf = branch.revision().context("a revision")?;
    let leaf = Entity::from_node(leaf.tree.hash())?;

    let entry = json!({
        "assert": "tree/entry",
        "where": { "of": var("node"), "entry": var("a"), "state": var("z") }
    });
    let looked = read("look/open", "entity:", "look", "node");
    let below = rule("seen/both", vec![looked, entry]);
    let mut facts = Changes::new();
    let flags = rule("seen/both", vec![read("note/flag", "text:", "a", "z")]);
    for rule in [below, without(flags, told())] {
        serde_json::from_value::<DeduceDescriptor>(rule)?
            .compile()?
            .assert(&mut facts);
    }
    for at in 0..2000 {
        put(&mut facts, "note/flag", at, "up")?;
        if at > 2 {
            put(&mut facts, "note/told", at, "yes")?;
        }
    }
    let looked = "look:1".parse::<Entity>()?;
    let the = "look/open".parse()?;
    facts.associate(the, looked, Value::Entity(leaf), Cardinality::Many);
    commit(facts).await?;

    let mut held = Held::new(&branch, every("seen/both")?);
    held.live = held.live.counting();
    held.poll(&branch, &session).await?;
    assert!(held.things.len() > 3, "the leaf's entries are among them");
    let mut read = Vec::new();
    for round in 0..3 {
        let mut change = Changes::new();
        for at in 0..3 {
            put(&mut change, "note/flag", at, &format!("{round}"))?;
        }
        commit(change).await?;
        let before = held.live.rows_read().context("counted")?;
        let polled = held.poll(&branch, &session).await?;
        read.push((polled, held.live.rows_read().context("counted")? - before));
    }
    let [(first, whole), (second, few), (third, again)] = read[..] else {
        panic!("three rounds");
    };
    assert_eq!((first, second, third), ((2, 0), (2, 1), (2, 2)));
    assert!(whole > 4000, "{whole} rows read");
    assert!(few < 400 && again < 400, "{few} and {again} rows read");
    Ok(())
}
