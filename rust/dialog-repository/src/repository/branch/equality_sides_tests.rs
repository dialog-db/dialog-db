//! A rule whose equality has its constant first is the rule that has it
//! second (#1435), so one stored before that was so is under an entity
//! that is not its identity: inert, until `Branch::upgrade_rules`
//! reinstalls it. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule, Relation};
use serde_json::{Value as Json, json};

use crate::RulesUpgraded;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;

use super::rule_layer_tests::{rule_facts, sources};

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The rule keeping each value but one: a number, the constant written
/// after the variable, or before it.
fn keeping(constant_first: bool) -> Result<DeductiveRule> {
    let (this, is) = match constant_first {
        true => (json!(1), variable("value")),
        false => (variable("value"), json!(1)),
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": { "this": variable("this"), "value": variable("value") }
            },
            { "unless": "==", "where": { "this": this, "is": is } }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// `body` with the sides of each equality exchanged, as a release before
/// this one stored the rule written the other way round.
fn turned(body: &mut Json) {
    match body {
        Json::Object(entries) => {
            let equality = ["assert", "unless"]
                .iter()
                .any(|word| entries.get(*word) == Some(&json!("==")));
            if equality && let Some(Json::Object(sides)) = entries.get_mut("where") {
                let this = sides.remove("this").unwrap_or_default();
                let is = sides.remove("is").unwrap_or_default();
                sides.insert("this".into(), is);
                sides.insert("is".into(), this);
            }
            entries.values_mut().for_each(turned);
        }
        Json::Array(items) => items.iter_mut().for_each(turned),
        _ => {}
    }
}

async fn upgraded_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = keeping(false)?;
    assert_eq!(rule.this(), keeping(true)?.this(), "one rule");
    assert_eq!(rule.encode(), keeping(true)?.encode(), "with one body");

    let mut body: Json = serde_ipld_dagcbor::from_slice(&rule.encode())?;
    turned(&mut body);
    let before = serde_ipld_dagcbor::to_vec(&body)?;
    assert_ne!(
        before,
        rule.encode(),
        "the earlier body has its sides turned"
    );
    let read = DeductiveRule::decode(&before).map_err(anyhow::Error::msg)?;
    assert_eq!(read.this(), rule.this(), "and reads as the same rule");

    let earlier = Entity::new()?;
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(source_attr()),
        of: earlier.clone(),
        is: Value::Bytes(before),
        cardinality: Some(Cardinality::Many),
    }
    .assert(&mut changes);
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(earlier.clone(), rule.this())],
        "{upgraded:?}"
    );
    assert_eq!(
        sources(&repo, session, &rule.this()).await?,
        vec![Value::Bytes(rule.encode())],
        "under its identity, with the body this release writes"
    );
    assert!(
        rule_facts(&branch, session, &earlier).await?.is_empty(),
        "nothing is left under the earlier entity"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert_eq!(again, RulesUpgraded::default(), "a second finds nothing");
    Ok(())
}

#[dialog_common::test]
async fn it_reinstalls_a_rule_stored_with_its_constant_first_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_reinstalls_a_rule_stored_with_its_constant_first_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reinstalls_a_rule_stored_with_its_constant_first_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgraded_scenario(&session, &peer).await
}
