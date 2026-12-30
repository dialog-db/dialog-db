//! A cycle of rules that passes a value along through a relation of one value
//! and makes another of it elsewhere on the way (#1448). It could go on
//! making values without end, and every read of it would fail. Whoever wrote
//! the rules, one of them is set aside and reported, and the relation answers
//! without it. The same cycle that makes no value keeps every rule.
//!
//! The rules arrive as a peer's do, already written, in one commit and one at
//! a time. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, holds: &str, is: &str) -> Json {
    read_of(the, holds, "e", is)
}

fn read_of(the: &str, holds: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": holds },
        "where": { "of": var(of), "is": var(is) }
    })
}

/// `?v` is one more than `?n`.
fn next() -> Json {
    json!({
        "assert": "math/sum",
        "where": { "of": var("n"), "with": 1, "is": var("v") }
    })
}

/// `the` of `?e` is `?v`, `when`.
fn rule(the: &str, holds: &str, when: &[Json]) -> Result<DeductiveRule> {
    let rule = json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": holds },
            "of": var("e"),
            "is": var("v")
        }],
        "when": when
    });
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

/// `k/one`, which holds one value, starts from `c/n` and goes round through
/// `k/two` and `k/three`, which hold many. The rule of `k/two` passes on what
/// it reads of `k/one`; `round` is the premises of `k/three`'s.
fn cycle(round: &[Json]) -> Result<Vec<DeductiveRule>> {
    Ok(vec![
        rule("k/one", "one", &[read("c/n", "many", "v")])?,
        rule("k/two", "many", &[read("k/one", "one", "v")])?,
        rule("k/three", "many", round)?,
        rule("k/one", "one", &[read("k/three", "many", "v")])?,
    ])
}

/// What `the` holds of each thing, spelled.
async fn answered<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    holds: &str,
) -> Result<Vec<String>> {
    let premise = serde_json::from_value::<Proposition>(read(the, holds, "v"))?;
    let query = PremiseQuery::new(vec![Premise::Assert(premise)], ["e", "v"])?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| format!("{:?} {:?}", row.get("e"), row.get("v")))
        .collect();
    rows.sort();
    Ok(rows)
}

/// The rules of `rules` come from a peer, in each arrival, beside one of
/// `mail/number` that reads `c/n` and with `p:1` its own `p/w`: `aside` of
/// them are set aside, none of `kept` among them, and every relation answers.
async fn arrives<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: &[DeductiveRule],
    aside: usize,
    kept: &[DeductiveRule],
) -> Result<()> {
    let mut arrivals: Vec<Vec<&[DeductiveRule]>> = vec![vec![rules]];
    let turned: Vec<Vec<DeductiveRule>> = (0..rules.len())
        .map(|at| [&rules[at..], &rules[..at]].concat())
        .collect();
    arrivals.extend(turned.iter().map(|order| order.chunks(1).collect()));
    for (at, arrival) in arrivals.iter().enumerate() {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        branch
            .transaction()
            .assert(AttributeStatement {
                the: Relation::from("c/n".parse::<CorpusRelation>()?),
                of: "p:1".parse::<Entity>()?,
                is: Value::UnsignedInt(3),
                cardinality: Some(Cardinality::Many),
            })
            .assert(AttributeStatement {
                the: Relation::from("p/w".parse::<CorpusRelation>()?),
                of: "p:1".parse::<Entity>()?,
                is: Value::Entity("p:1".parse()?),
                cardinality: Some(Cardinality::One),
            })
            .assert(&rule("mail/number", "many", &[read("c/n", "many", "v")])?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let stored = answered(&branch, session, "c/n", "many").await?;
        assert_eq!(stored.len(), 1);
        for commit in arrival {
            let mut changes = Changes::new();
            for rule in *commit {
                rule.assert(&mut changes);
            }
            arrive(&branch, session, changes).await?;
            branch.refresh(session).await?;
        }
        let branch = repo.branch("main").open().perform(session).await?;
        assert_eq!(
            answered(&branch, session, "k/one", "one").await?,
            stored,
            "arrival {at}: the value it starts from"
        );
        for the in ["k/two", "k/three"] {
            answered(&branch, session, the, "many").await?;
        }
        assert_eq!(
            answered(&branch, session, "mail/number", "many").await?,
            stored,
            "arrival {at}: a rule beside the cycle"
        );
        let reported = answered(&branch, session, "dialog.rule/quarantined", "many").await?;
        assert_eq!(reported.len(), aside, "arrival {at}: {reported:?}");
        for rule in kept {
            let name = rule.this().to_string();
            assert!(
                !reported.iter().any(|report| report.contains(&name)),
                "arrival {at}: {reported:?}"
            );
        }
    }
    Ok(())
}

async fn cycles_arrive<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let counting = cycle(&[read("k/two", "many", "n"), next()])?;
    arrives(session, peer, &counting, 1, &[]).await?;
    let copying = cycle(&[read("k/two", "many", "v")])?;
    arrives(session, peer, &copying, 0, &copying).await?;
    // Each goes round by itself, over one relation: only the one that makes a
    // value goes, wherever the one that passes it along came.
    let own = rule("k/one", "one", &[read("c/n", "many", "v")])?;
    let up = |the: &str| read(the, "one", "q");
    let along = [up("p/up"), read_of("k/one", "one", "q", "v")];
    let making = [up("p/w"), read_of("k/one", "one", "q", "n"), next()];
    let kept = [own, rule("k/one", "one", &along)?];
    let making = rule("k/one", "one", &making)?;
    let [own, along] = kept.clone();
    arrives(session, peer, &[own, along, making], 1, &kept).await
}

#[dialog_common::test]
async fn it_sets_aside_a_rule_of_a_cycle_that_makes_values_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    cycles_arrive(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_sets_aside_a_rule_of_a_cycle_that_makes_values_on_a_volatile_branch`
/// covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_rule_of_a_cycle_that_makes_values_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    cycles_arrive(&session, &peer).await
}
