//! A read that picks one value of a relation ranks every value of it, stored
//! and derived, where a rule concludes into the relation (#1487): `max`,
//! `min`, `top` and `last`, asked anew and by a subscription, as facts come
//! and go. No definition says `top`, so the rule that reads by it is laid over
//! each read, and no branch holds it. Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Result, ensure};
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

use super::unsaid::{assert_never_held, compiled, laying, unsaid};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Subscription};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": var(is) }
    })
}

/// `the` of `?e` is `?v`, `when`.
fn rule(the: &str, when: &[Json]) -> Result<DeductiveRule> {
    let rule = json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var("e"),
            "is": var("v")
        }],
        "when": when
    });
    Ok(compiled(serde_json::from_value::<DeduceDescriptor>(rule)?)?)
}

/// The picks, each with what it lists.
fn picks() -> Vec<(&'static str, Json)> {
    vec![
        ("max", json!({ "aggregate": "max", "listed": [] })),
        ("min", json!({ "aggregate": "min", "listed": [] })),
        ("last", json!({ "aggregate": "last", "listed": [] })),
        (
            "top",
            json!({ "aggregate": "top", "listed": ["b", "d", "a", "c"] }),
        ),
    ]
}

/// A rule gives `k/r` what `c/n` holds; each pick of `k/r` is a relation of
/// its own, `out/max`.
fn rules() -> Result<Vec<DeductiveRule>> {
    let mut rules = vec![rule("k/r", &[read("c/n", "e", "v")])?];
    for (name, pick) in picks() {
        let mut picked = read("k/r", "e", "v");
        picked["assert"]["cardinality"] = json!("one");
        picked["assert"]["pick"] = pick;
        rules.push(rule(&format!("out/{name}"), &[picked])?);
    }
    Ok(rules)
}

fn select(the: &str) -> Result<PremiseQuery> {
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(read(the, "e", "v"))?);
    Ok(PremiseQuery::new(vec![premise], ["e", "v"])?)
}

fn spelled(rows: &[PremiseRow]) -> BTreeSet<String> {
    rows.iter()
        .map(|row| format!("{:?} {:?}", row.get("e"), row.get("v")))
        .collect()
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse::<Entity>()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// One commit of the run: what it asserts and what it retracts.
type Step = (Vec<AttributeStatement>, Vec<AttributeStatement>);

fn steps() -> Result<Vec<Step>> {
    let r = |is: &str| fact("k/r", "p:1", Value::String(is.into()));
    let n = |is: &str| fact("c/n", "p:1", Value::String(is.into()));
    Ok(vec![
        (vec![r("b")?], vec![]),
        (vec![r("d")?], vec![]),
        (vec![r("a")?], vec![]),
        (vec![r("c")?], vec![]),
        (vec![n("e")?], vec![]),
        (vec![], vec![r("d")?]),
        (vec![], vec![n("e")?]),
        (vec![r("d")?], vec![]),
        (vec![], vec![r("a")?]),
    ])
}

/// What each step leaves for `max`, `min`, `last` and `top`, which ranks
/// `b`, `d`, `a`, `c` and then any other.
const PICKED: [[&str; 4]; 9] = [
    ["b", "b", "b", "b"],
    ["d", "b", "d", "b"],
    ["d", "a", "a", "b"],
    ["d", "a", "c", "b"],
    ["e", "a", "e", "b"],
    ["e", "a", "e", "b"],
    ["c", "a", "c", "b"],
    ["d", "a", "d", "b"],
    ["d", "b", "d", "b"],
];

struct Asked {
    query: PremiseQuery,
    /// The rules that every read lays.
    laid: Vec<DeductiveRule>,
    live: Subscription<PremiseQuery>,
    held: BTreeSet<String>,
}

impl Asked {
    fn new(branch: &Branch, the: &str, laid: &[DeductiveRule]) -> Result<Self> {
        let query = select(the)?;
        let live = branch.subscribe(query.clone());
        Ok(Self {
            live: laid.iter().fold(live, |live, rule| live.with(rule)),
            query,
            laid: laid.to_vec(),
            held: BTreeSet::new(),
        })
    }

    /// The rows anew, which the subscription holds as well.
    async fn rows<S: PeerSpace>(
        &mut self,
        branch: &Branch,
        session: &Peer<S, Session>,
    ) -> Result<BTreeSet<String>> {
        let rows = laying(branch.query(), &self.laid)
            .select(self.query.clone())
            .perform(session)
            .try_vec()
            .await?;
        let fresh = spelled(&rows);
        if let Some(change) = self.live.poll(session).await? {
            for gone in spelled(&change.retracted) {
                self.held.remove(&gone);
            }
            self.held.extend(spelled(&change.asserted));
        }
        ensure!(self.held == fresh, "live {:?}, anew {fresh:?}", self.held);
        Ok(fresh)
    }
}

/// The facts lie in the branch, or every other one in the session's layer.
async fn picks_among_all<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut wrong = Vec::new();
    for spread in [false, true] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let (stored, laid): (Vec<_>, Vec<_>) = rules()?
            .into_iter()
            .partition(|rule| unsaid(rule).is_none());
        assert_eq!(laid.len(), 1, "the one that reads by `top`");
        let mut transaction = branch.transaction();
        for rule in &stored {
            transaction = transaction.assert(rule);
        }
        transaction.commit().publish().perform(session).await?;
        let mut asked = Vec::new();
        for (name, _) in picks() {
            asked.push((name, Asked::new(&branch, &format!("out/{name}"), &laid)?));
        }
        let apart: Entity = "session:".parse()?;
        let placed = |fact: AttributeStatement| {
            let away = matches!(&fact.is, Value::String(is) if is == "d" || is == "a");
            (spread && away)
                .then(|| fact.clone().at(apart.clone()))
                .ok_or(fact)
        };
        for (at, (asserted, retracted)) in steps()?.into_iter().enumerate() {
            branch
                .transact(async |mut transaction| {
                    for fact in asserted.clone() {
                        transaction = match placed(fact) {
                            Ok(fact) => transaction.assert(fact),
                            Err(fact) => transaction.assert(fact),
                        };
                    }
                    for fact in retracted.clone() {
                        transaction = match placed(fact) {
                            Ok(fact) => transaction.retract(fact),
                            Err(fact) => transaction.retract(fact),
                        };
                    }
                    Ok::<_, crate::CommitError>(transaction)
                })
                .perform(session)
                .await?;
            for ((name, asked), expected) in asked.iter_mut().zip(PICKED[at]) {
                // Which of two layers wrote last is not the claims' to say.
                if spread && *name == "last" {
                    continue;
                }
                match asked.rows(&branch, session).await {
                    Ok(rows)
                        if rows.len() == 1
                            && rows
                                .iter()
                                .all(|row| row.contains(&format!("{expected:?}"))) => {}
                    other => wrong.push(format!(
                        "{name}, step {at}, spread {spread}: {other:?}, not {expected:?}"
                    )),
                }
            }
        }
        for rule in &laid {
            assert_never_held(&branch, session, rule).await?;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_picks_among_stored_and_derived_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    picks_among_all(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_picks_among_stored_and_derived_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_picks_among_stored_and_derived_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    picks_among_all(&session, &peer).await
}
