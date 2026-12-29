//! A rule whose premise says the value of an entry of a dictionary or a
//! sequence and not its key reads every entry, and is the rule that gives the
//! key a blank: it is stored, read back and answers (#2202). So is one that
//! says the key alone. On the volatile and the filesystem provider, committed
//! here and arriving from a peer.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Cardinality, DeductiveRule, Premise, Proposition};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Download};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `out/v` of an entity that has an `in/mark` is `is`, where `terms` are what
/// its premise under `under` binds of a `keyed` collection `in.list`.
fn reading(
    keyed: &str,
    cardinality: &str,
    under: &str,
    is: Json,
    terms: Json,
) -> Result<DeductiveRule> {
    let mark = json!({
        "assert": { "with": { "m": { "the": "in/mark", "as": "natural:" } } },
        "where": { "this": var("e"), "m": var("m") }
    });
    let mut bound = terms;
    bound["this"] = var("e");
    let entry = json!({
        "assert": { "with": { "f": {
            "the": { "domain": "in.list", "keyed": keyed },
            "cardinality": cardinality
        } } },
        "where": bound
    });
    let mut rule = json!({
        "deduce": [{
            "attribute": { "the": "out/v", "cardinality": "many" },
            "of": var("e"),
            "is": is
        }],
        "when": [mark]
    });
    match under {
        "when" => rule["when"] = json!([mark, entry]),
        _ => rule["unless"] = json!([entry]),
    }
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

/// What `the` answers on `branch`, sorted.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    let read = json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var("e"), "is": var("v") }
    });
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(read)?);
    let rows = branch
        .query()
        .select(PremiseQuery::new(vec![premise], ["e", "v"])?)
        .perform(session)
        .try_vec()
        .await?;
    let mut said: Vec<String> = rows
        .iter()
        .map(|row| match (row.get("e"), row.get("v")) {
            (Some(Value::Entity(of)), Some(is)) => format!("{of} {is:?}"),
            other => format!("{other:?}"),
        })
        .collect();
    said.sort();
    Ok(said)
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let one = |of: &str| format!("{of} UnsignedInt(1)");
    let entries = ["x:1 UnsignedInt(7)", "x:1 UnsignedInt(8)"].map(String::from);
    for (keyed, keys) in [("dictionary", ["a", "b"]), ("sequence", ["5V", "7V"])] {
        for cardinality in ["one", "many"] {
            for (under, is, half, whole, expected) in [
                (
                    "when",
                    var("v"),
                    json!({ "f": var("v") }),
                    json!({ "f": var("v"), "f/key": { "?": {} } }),
                    entries.to_vec(),
                ),
                (
                    "when",
                    json!(1),
                    json!({ "f/key": keys[0] }),
                    json!({ "f": { "?": {} }, "f/key": keys[0] }),
                    vec![one("x:1")],
                ),
                (
                    "unless",
                    json!(1),
                    json!({ "f": 7 }),
                    json!({ "f": 7, "f/key": { "?": {} } }),
                    vec![one("x:2")],
                ),
            ] {
                let what = format!("{keyed} {cardinality} {under} {half}");
                let rule = reading(keyed, cardinality, under, is.clone(), half)?;
                let blank = reading(keyed, cardinality, under, is, whole)?;
                assert_eq!(rule.this(), blank.this(), "{what}: one rule");

                let mut facts = Changes::new();
                for (the, of, is) in [
                    ("in/mark".to_string(), "x:1", 1),
                    ("in/mark".to_string(), "x:2", 1),
                    (format!("in.list/{}", keys[0]), "x:1", 7),
                    (format!("in.list/{}", keys[1]), "x:1", 8),
                ] {
                    let of: Entity = of.parse()?;
                    facts.associate(the.parse()?, of, Value::UnsignedInt(is), Cardinality::One);
                }

                let repo = test_repo(session, peer).await;
                let here = repo.branch("here").open().perform(session).await?;
                arrive(&here, session, facts.clone()).await?;
                here.transaction()
                    .assert(rule.clone())
                    .commit()
                    .publish()
                    .perform(session)
                    .await?;
                let remote = repo.branch("remote").open().perform(session).await?;
                (&rule).assert(&mut facts);
                arrive(&remote, session, facts).await?;
                let pulled = repo.branch("pulled").open().perform(session).await?;
                pulled
                    .pull(Download::MinimalRanges)
                    .from(&remote)
                    .perform(session)
                    .await?;

                for name in ["here", "pulled"] {
                    // Opened again, so the rule is read from its stored body.
                    let branch = repo.branch(name).open().perform(session).await?;
                    let found = answers(&branch, session, "out/v").await?;
                    assert_eq!(found, expected, "{what}: {name}");
                    for diagnostic in ["dialog.rule/quarantined", "dialog.rule/invalid"] {
                        let aside = answers(&branch, session, diagnostic).await?;
                        assert!(aside.is_empty(), "{what}: {name}: {diagnostic} {aside:?}");
                    }
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_that_says_half_an_entry_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// A browser has no filesystem:
/// `it_keeps_a_rule_that_says_half_an_entry_on_a_volatile_branch` runs the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_rule_that_says_half_an_entry_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
