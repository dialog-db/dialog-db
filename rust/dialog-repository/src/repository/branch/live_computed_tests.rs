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
    for held in &mut computed {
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
