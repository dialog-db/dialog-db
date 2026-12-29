//! A rule whose equality has its constant first is the rule that has it
//! second (#1435), so one stored before that was so is under an entity
//! that is not its identity: inert, until `Branch::upgrade_rules`
//! reinstalls it. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule, Relation};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, RulesUpgraded};

use super::rule_layer_tests::{rule_facts, sources};
use super::rule_type_name_tests::{diagnosed, kept};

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
            }
        ],
        "unless": [{ "assert": "==", "where": { "this": this, "is": is } }]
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

/// `facts`, those of an installed rule, landing under `rule` with `body` as
/// the source, as a pull lands what a peer stored.
fn stored(rule: &Entity, facts: &[Fact], body: &Value, changes: &mut Changes) {
    for fact in facts {
        let is = if fact.the == source_attr() {
            body.clone()
        } else {
            fact.is.clone()
        };
        AttributeStatement {
            the: Relation::from(fact.the.clone()),
            of: rule.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(changes);
    }
}

/// The rule as an earlier release stored it, its constant first, under the
/// entity that release gave it; `installed` puts it under its identity as
/// well, as that release stored the other spelling. Until an upgrade the
/// earlier one is set aside and reported, and after it one rule stands.
/// The body arriving again, from a peer that has not upgraded, is set aside
/// and changes no answer.
async fn upgraded_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    installed: bool,
) -> Result<()> {
    let rule = keeping(false)?;
    assert_eq!(rule.this(), keeping(true)?.this(), "one rule");
    assert_eq!(rule.encode(), keeping(true)?.encode(), "with one body");

    let mut body: Json = serde_ipld_dagcbor::from_slice(&rule.encode())?;
    turned(&mut body);
    let before = serde_ipld_dagcbor::to_vec(&body)?;
    assert_ne!(before, rule.encode(), "the earlier body is turned");
    let read = DeductiveRule::decode(&before).map_err(anyhow::Error::msg)?;
    assert_eq!(read.this(), rule.this(), "and reads as the same rule");

    let repo = test_repo(session, peer).await;
    let aside = repo.branch("aside").open().perform(session).await?;
    aside
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let facts = rule_facts(&aside, session, &rule.this()).await?;
    assert!(facts.len() > 1, "a body and what finds it: {facts:?}");

    let earlier = Entity::new()?;
    let two = Entity::new()?;
    let mut changes = Changes::new();
    stored(
        &earlier,
        &facts,
        &Value::Bytes(before.clone()),
        &mut changes,
    );
    if installed {
        stored(&rule.this(), &facts, &rule.stored(), &mut changes);
    }
    for (of, is) in [(Entity::new()?, 1), (two.clone(), 2)] {
        AttributeStatement {
            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
            of,
            is: Value::UnsignedInt(is),
            cardinality: Some(Cardinality::One),
        }
        .assert(&mut changes);
    }
    let answer = vec![(two, Value::UnsignedInt(2))];

    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    let shown = if installed {
        answer.clone()
    } else {
        Vec::new()
    };
    assert_eq!(kept(&repo, session, &rule).await?, shown, "before");
    set_aside(&branch, session, &earlier).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(earlier.clone(), rule.this())],
        "{upgraded:?}"
    );
    assert_eq!(
        sources(&repo, session, &rule.this()).await?,
        vec![rule.stored()],
        "under its identity, with the body this release writes"
    );
    assert!(
        rule_facts(&branch, session, &earlier).await?.is_empty(),
        "nothing is left under the earlier entity"
    );
    assert_eq!(kept(&repo, session, &rule).await?, answer, "after");
    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert_eq!(again, RulesUpgraded::default(), "a second finds nothing");

    let late = Entity::new()?;
    let mut changes = Changes::new();
    let late_body = Value::Bytes(before);
    stored(&late, &facts, &late_body, &mut changes);
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        kept(&repo, session, &rule).await?,
        answer,
        "beside a peer's"
    );
    set_aside(&branch, session, &late).await
}

/// `rule` is the one rule the branch reports as set aside, as a body that
/// is not of the identity it is stored under.
async fn set_aside<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<()> {
    let errors = diagnosed(branch, session, "dialog.rule/error").await?;
    assert!(
        matches!(errors.as_slice(), [(this, error)] if this == rule && error.starts_with("forged: ")),
        "{errors:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reinstalls_a_rule_stored_with_its_constant_first_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer, false).await?;
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer, true).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_reinstalls_a_rule_stored_with_its_constant_first_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reinstalls_a_rule_stored_with_its_constant_first_on_a_filesystem_branch() -> Result<()>
{
    for installed in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        upgraded_scenario(&session, &peer, installed).await?;
    }
    Ok(())
}
