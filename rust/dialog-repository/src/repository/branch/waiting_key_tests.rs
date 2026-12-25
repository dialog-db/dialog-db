//! A keyed collection answers what its rules derive when a rule that
//! waits also concludes one of its keys as a relation (#1297). Before, the
//! first read of the collection lost the derived entry and set aside a
//! rule of it as reading itself.
//!
//! The rules are committed in every order and arrive as a peer's; the
//! collection is read anew and by a subscription, with the waiting rule
//! waiting and with it in force. On the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_corpus::{Changes, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{DeductiveRule, Premise, Proposition};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn relation(the: &str, kind: &str) -> Json {
    json!({ "with": { "v": { "the": the, "as": kind, "cardinality": "many" } } })
}

fn collection(kind: &str) -> Json {
    json!({ "with": { "v": {
        "the": { "domain": "k.d", "keyed": "dictionary" },
        "as": kind,
        "cardinality": "many"
    } } })
}

fn rule(head: Json, when: Json) -> Result<DeductiveRule> {
    let rule = json!({ "deduce": head, "when": when });
    Ok(serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile()?)
}

/// The rules of the issue: `x/v` from `x/n`, the entry `"c"` of `k.d` from
/// `x/v`, `x/v` from `k.d/c` read as a relation, and `k.d/c` as a text from
/// `x/s`, waiting for `q/d`.
fn rules() -> Result<[DeductiveRule; 4]> {
    let bound = json!({ "this": var("this"), "v": var("v") });
    Ok([
        rule(
            relation("x/v", "integer:"),
            json!([{ "assert": relation("x/n", "integer:"), "where": bound }]),
        )?,
        rule(
            collection("integer:"),
            json!([
                { "assert": relation("x/v", "integer:"), "where": bound },
                { "assert": "==", "where": { "this": var("v/key"), "is": "c" } }
            ]),
        )?,
        rule(
            relation("x/v", "integer:"),
            json!([{
                "assert": { "the": { "symbol:": "k.d/c" }, "cardinality": "many" },
                "where": {
                    "of": var("this"),
                    "is": { "?": { "name": "v", "type": { "type": { "int": {} } } } }
                }
            }]),
        )?,
        rule(
            relation("k.d/c", "text:"),
            json!([
                { "assert": relation("x/s", "text:"), "where": bound },
                { "assert": relation("q/d", "text:"),
                  "where": { "this": var("this"), "v": { "?": {} } } }
            ]),
        )?,
    ])
}

/// `q/d` from `x/s`, which puts the waiting rule in force.
fn releasing() -> Result<DeductiveRule> {
    rule(
        relation("q/d", "text:"),
        json!([{ "assert": relation("x/s", "text:"),
                 "where": { "this": var("this"), "v": var("v") } }]),
    )
}

fn facts(changes: &mut Changes) -> Result<()> {
    for (the, is) in [
        ("x/n", Value::SignedInt(1)),
        ("x/s", Value::String("s".into())),
    ] {
        changes.associate(
            the.parse()?,
            "id:alice".parse()?,
            is,
            dialog_corpus::Cardinality::Many,
        );
    }
    Ok(())
}

fn query(concept: Json, terms: Json, names: &[&str]) -> Result<PremiseQuery> {
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(
        json!({ "assert": concept, "where": terms }),
    )?);
    Ok(PremiseQuery::new(vec![premise], names.iter().copied())?)
}

fn entries() -> Result<PremiseQuery> {
    query(
        collection("integer:"),
        json!({ "this": var("e"), "v": { "the": var("k"), "is": var("v") } }),
        &["e", "k", "v"],
    )
}

fn relation_of(the: &str, kind: &str) -> Result<PremiseQuery> {
    query(
        relation(the, kind),
        json!({ "this": var("e"), "v": var("v") }),
        &["e", "v"],
    )
}

fn listed(rows: &[PremiseRow]) -> Vec<(Option<Value>, Option<Value>)> {
    rows.iter()
        .map(|row| (row.get("k").cloned(), row.get("v").cloned()))
        .collect()
}

async fn set_aside<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<usize> {
    let read = query(
        json!({ "with": { "v": {
            "the": "dialog.rule/quarantined", "as": "text:", "cardinality": "many"
        } } }),
        json!({ "this": var("e"), "v": var("v") }),
        &["e", "v"],
    )?;
    let rows: Vec<PremiseRow> = branch
        .query()
        .select(read)
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows.len())
}

/// The entry, `x/v` and what the waiting rule concludes, each read under
/// its own type, asked anew and live, and nothing set aside.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    in_force: bool,
) -> Result<()> {
    let one = Some(Value::SignedInt(1));
    let key = Some(Value::String("c".into()));
    let text = Some(Value::String("s".into()));
    assert_eq!(set_aside(branch, session).await?, 0, "before");
    for (read, expected) in [
        (entries()?, vec![(key, one.clone())]),
        (relation_of("x/v", "integer:")?, vec![(None, one)]),
        (
            relation_of("k.d/c", "text:")?,
            if in_force { vec![(None, text)] } else { vec![] },
        ),
    ] {
        let rows: Vec<PremiseRow> = branch
            .query()
            .select(read.clone())
            .perform(session)
            .try_vec()
            .await?;
        assert_eq!(listed(&rows), expected, "asked anew");
        let mut live = branch.subscribe(read);
        live.poll(session).await?;
        assert_eq!(listed(live.results()), expected, "live");
    }
    assert_eq!(set_aside(branch, session).await?, 0, "after");
    Ok(())
}

/// Every order of four.
fn orders() -> Vec<[usize; 4]> {
    let mut orders = Vec::new();
    for a in 0..4 {
        for b in (0..4).filter(|b| *b != a) {
            for c in (0..4).filter(|c| ![a, b].contains(c)) {
                orders.push([a, b, c, 6 - a - b - c]);
            }
        }
    }
    orders
}

async fn committed<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rules = rules()?;
    for order in orders() {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut held = Changes::new();
        facts(&mut held)?;
        branch
            .transaction()
            .assert(held)
            .commit()
            .publish()
            .perform(session)
            .await?;
        for at in order {
            branch
                .transaction()
                .assert(&rules[at])
                .commit()
                .publish()
                .perform(session)
                .await?;
        }
        answers(&branch, session, false)
            .await
            .with_context(|| format!("{order:?}, waiting"))?;
        branch
            .transaction()
            .assert(&releasing()?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        answers(&branch, session, true)
            .await
            .with_context(|| format!("{order:?}, in force"))?;
    }
    Ok(())
}

async fn arrived<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for in_force in [false, true] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut changes = Changes::new();
        facts(&mut changes)?;
        for rule in &rules()? {
            rule.assert(&mut changes);
        }
        if in_force {
            releasing()?.assert(&mut changes);
        }
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;
        answers(&branch, session, in_force).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_an_entry_whose_key_a_waiting_rule_concludes_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    committed(&session, &peer).await?;
    arrived(&session, &peer).await
}

/// Native only: the web has no filesystem.
/// `it_reads_an_entry_whose_key_a_waiting_rule_concludes_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_an_entry_whose_key_a_waiting_rule_concludes_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    committed(&session, &peer).await?;
    arrived(&session, &peer).await
}
