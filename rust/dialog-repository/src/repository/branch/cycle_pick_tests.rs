//! A read that picks one value of a relation derived on a cycle of rules
//! picks what the same read picks where the relation is derived without the
//! cycle (#1378), and `max` and `min` the greatest and the least of what the
//! relation holds: `max`, `min`, `top` and `last`, asked anew and by a
//! subscription, as facts come and go, stored under it too, the rules
//! committed here and arriving from a peer. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, ensure};
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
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
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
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

/// `k/r` of an entity is its `c/n` and its parent's `k/r`, on a cycle, and
/// itself again; `j/r` is the same of a tree two deep, on none. What is
/// stored under `k/r` is stored as `c/x` for `j/r`, which nothing is stored
/// under, so that a stored value lost to a pick shows. Each pick of
/// each is a relation of its own, `out/k-max` and `out/j-max`.
fn rules() -> Result<Vec<DeductiveRule>> {
    let mut rules = vec![
        rule("k/r", &[read("c/n", "e", "v")])?,
        rule("k/r", &[read("c/up", "e", "y"), read("k/r", "y", "v")])?,
        rule("k/r", &[read("k/r", "e", "v"), read("c/n", "e", "v")])?,
        rule("j/r", &[read("c/n", "e", "v")])?,
        rule("j/r", &[read("c/x", "e", "v")])?,
        rule("j/r", &[read("c/up", "e", "y"), read("c/n", "y", "v")])?,
        rule(
            "j/r",
            &[
                read("c/up", "e", "y"),
                read("c/up", "y", "z"),
                read("c/n", "z", "v"),
            ],
        )?,
    ];
    for (name, pick) in picks() {
        for of in ["k", "j"] {
            let mut picked = read(&format!("{of}/r"), "e", "v");
            picked["assert"]["cardinality"] = json!("one");
            picked["assert"]["pick"] = pick.clone();
            rules.push(rule(&format!("out/{of}-{name}"), &[picked])?);
        }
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
    let up = |of: &str, to: &str| fact("c/up", of, Value::Entity(to.parse()?));
    let n = |of: &str, is: &str| fact("c/n", of, Value::String(is.into()));
    let stored = |is: &str| {
        ["k/r", "c/x"]
            .map(|the| fact(the, "p:3", Value::String(is.into())))
            .into_iter()
            .collect::<Result<Vec<_>>>()
    };
    Ok(vec![
        (vec![n("p:1", "b")?, up("p:2", "p:1")?], vec![]),
        (vec![n("p:1", "d")?, n("p:2", "c")?], vec![]),
        (vec![up("p:3", "p:2")?], vec![]),
        (vec![n("p:1", "a")?], vec![]),
        (vec![n("p:3", "c")?], vec![]),
        // Stored under the relation itself, one commit after another, the
        // greatest and the least of all before one between them: of a leaf,
        // so that no rule carries it to another entity.
        (stored("e")?, vec![]),
        (stored("0")?, vec![]),
        (stored("bb")?, vec![]),
        (vec![], stored("e")?),
        (stored("e")?, vec![]),
        (vec![], stored("0")?),
        (vec![], vec![n("p:1", "d")?]),
        (vec![], vec![up("p:2", "p:1")?]),
        (vec![], vec![n("p:1", "a")?, n("p:2", "c")?]),
    ])
}

/// The rows a `max` or a `min` of a relation gives whose rows are `every`: of
/// each entity's values the greatest or the least. `None` for the other picks,
/// which the values alone do not say.
fn picked(pick: &str, every: &BTreeSet<String>) -> Option<BTreeSet<String>> {
    let mut best: BTreeMap<&str, &str> = BTreeMap::new();
    for (of, value) in every.iter().filter_map(|row| row.rsplit_once(' ')) {
        let held = best.entry(of).or_insert(value);
        *held = match pick {
            "max" => value.max(held),
            "min" => value.min(held),
            _ => return None,
        };
    }
    let rows = best.into_iter();
    Some(rows.map(|(of, value)| format!("{of} {value}")).collect())
}

struct Asked {
    query: PremiseQuery,
    live: Subscription<PremiseQuery>,
    held: BTreeSet<String>,
}

impl Asked {
    fn new(branch: &Branch, the: &str) -> Result<Self> {
        let query = select(the)?;
        Ok(Self {
            live: branch.subscribe(query.clone()),
            query,
            held: BTreeSet::new(),
        })
    }

    /// The rows anew, which the subscription holds as well.
    async fn rows<S: PeerSpace>(
        &mut self,
        branch: &Branch,
        session: &Peer<S, Session>,
    ) -> Result<BTreeSet<String>> {
        let rows = branch
            .query()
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

async fn picks_as_without_the_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut wrong = Vec::new();
    for here in [true, false] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        if here {
            let mut transaction = branch.transaction();
            for rule in rules()? {
                transaction = transaction.assert(&rule);
            }
            transaction.commit().publish().perform(session).await?;
        } else {
            let mut changes = Changes::new();
            for rule in rules()? {
                (&rule).assert(&mut changes);
            }
            arrive(&branch, session, changes).await?;
            branch.refresh(session).await?;
        }
        let mut every = Asked::new(&branch, "j/r")?;
        let mut asked = Vec::new();
        for (name, _) in picks() {
            asked.push((
                name,
                Asked::new(&branch, &format!("out/k-{name}"))?,
                Asked::new(&branch, &format!("out/j-{name}"))?,
            ));
        }
        for (at, (asserted, retracted)) in steps()?.into_iter().enumerate() {
            let mut transaction = branch.transaction();
            for fact in asserted {
                transaction = transaction.assert(fact);
            }
            for fact in retracted {
                transaction = transaction.retract(fact);
            }
            transaction.commit().publish().perform(session).await?;
            let every = every.rows(&branch, session).await?;
            for (name, cycle, plain) in &mut asked {
                let expected = plain.rows(&branch, session).await?;
                if let Some(right) = picked(name, &every)
                    && right != expected
                {
                    wrong.push(format!("{name}, step {at}: {expected:?}, not {right:?}"));
                }
                match cycle.rows(&branch, session).await {
                    Ok(rows) if rows == expected && !rows.is_empty() => {}
                    other => wrong.push(format!(
                        "{name}, step {at}, here {here}: {other:?}, not {expected:?}"
                    )),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_picks_of_a_cycle_as_of_no_cycle_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    picks_as_without_the_cycle(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_picks_of_a_cycle_as_of_no_cycle_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_picks_of_a_cycle_as_of_no_cycle_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    picks_as_without_the_cycle(&session, &peer).await
}
