//! What 0.5.0 stored of rules whose head names a layer, which it committed
//! and answered in every layer, read and upgraded on this release.
//!
//! The facts are captured from 0.5.0 (`fixtures/v0.5.0-layer-heads.json`, as
//! `fixtures/README.md` says).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_corpus::{Changes, Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::types::Any;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptDescriptor, ConceptQuery,
    Parameters, Statement as _, Term,
};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

use crate::helpers::{arrive, test_repo};
use crate::{Branch, RulesUpgraded};

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

/// The rule 0.5.0 stored with this head: its entity, and its facts.
fn stored(head: &str) -> Result<(Entity, Changes)> {
    let fixture: Json = serde_json::from_str(include_str!("fixtures/v0.5.0-layer-heads.json"))?;
    let rules = fixture["rules"].as_array().context("rules")?;
    let rule = rules.iter().find(|rule| rule["head"] == head);
    let rule = rule.with_context(|| format!("a rule whose head says {head}"))?;
    let mut changes = Changes::new();
    for fact in rule["facts"].as_array().context("facts")? {
        let is = match (fact[2]["entity:"].as_str(), fact[2]["bytes:"].as_str()) {
            (Some(entity), _) => Value::Entity(entity.parse()?),
            (_, Some(hex)) => Value::Bytes(
                (0..hex.len())
                    .step_by(2)
                    .map(|at| u8::from_str_radix(&hex[at..at + 2], 16))
                    .collect::<Result<_, _>>()?,
            ),
            _ => anyhow::bail!("not captured: {fact}"),
        };
        AttributeStatement {
            the: fact[0].as_str().context("a relation")?.parse()?,
            of: fact[1].as_str().context("an entity")?.parse()?,
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    let entity = rule["entity"].as_str().context("an entity")?.parse()?;
    Ok((entity, changes))
}

/// The one field, `the` as text, of everything that has it in `layer`, or in
/// any where none is named.
async fn read_in(
    branch: &Branch,
    operator: &Operator,
    the: &str,
    layer: Option<&str>,
) -> Result<Vec<(Entity, String)>> {
    let mut field = json!({ "the": the, "as": "text:" });
    if let Some(layer) = layer {
        field["in"] = json!(layer);
    }
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "is": field } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "is"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    let rows: Vec<ConceptConclusion> = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    rows.iter()
        .map(|row| Ok((row.get::<Entity>("this")?, row.get::<String>("is")?)))
        .collect()
}

/// [`read_in`] any layer.
async fn read(branch: &Branch, operator: &Operator, the: &str) -> Result<Vec<(Entity, String)>> {
    read_in(branch, operator, the, None).await
}

/// A branch that a replica of 0.5.0 brought the rule with this head to, and
/// one fact of `x/s`: what `dialog.rule/error` says of the rule before the
/// upgrade, what the upgrade did, and the branch after it.
async fn upgraded(head: &str) -> Result<(Entity, String, RulesUpgraded, Branch, Operator)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let (rule, mut changes) = stored(head)?;
    AttributeStatement {
        the: "x/s".parse()?,
        of: "x:one".parse()?,
        is: Value::String("said".into()),
        cardinality: Some(Cardinality::Many),
    }
    .assert(&mut changes);
    arrive(&branch, &operator, changes).await?;
    branch.refresh(&operator).await?;

    let before = read(&branch, &operator, "dialog.rule/error").await?;
    let [(of, said)] = &before[..] else {
        anyhow::bail!("one rule does not read: {before:?}");
    };
    assert_eq!(*of, rule, "{head}");
    let said = said.clone();
    let upgraded = branch.upgrade_rules().perform(&operator).await?;
    branch.refresh(&operator).await?;
    Ok((rule, said, upgraded, branch, operator))
}

/// What is said of a rule the upgrade moves.
const REWRITTEN: &str = "older: the body is in format 3, which `upgrade_rules` rewrites to 6";

/// A rule the upgrade cannot carry says that it has to be written again, and
/// why, before the upgrade and after it: that is no advice to run what was
/// just run. The upgrade writes nothing for it.
#[dialog_common::test]
async fn it_says_to_write_a_rule_again_that_the_upgrade_leaves() -> Result<()> {
    let variable = "the head names its layer by `?l`, and which premise binds that was not \
                    stored: write the rule again as it was, where a premise binds it";
    for (head, why) in [
        ("mail:box", "it names mail:box, which is no layer"),
        ("the variable a premise binds", variable),
        ("a variable a fact names", variable),
    ] {
        let expected = format!(
            "older: the body is in format 3, and `upgrade_rules` leaves it as it is ({why}): \
             uninstall the rule and write it again"
        );
        let (rule, before, upgraded, branch, operator) = upgraded(head).await?;
        assert_eq!(before, expected, "{head}");
        assert_eq!(upgraded.revision, None, "{head}: {upgraded:?}");
        let unknown = upgraded.unknown_layers.iter().map(|(rule, _)| rule);
        let unmapped = upgraded.unmapped.iter().map(|(rule, _)| rule);
        let left: Vec<_> = unknown.chain(unmapped).collect();
        assert_eq!(left, [&rule], "{head}: {upgraded:?}");
        let after = read(&branch, &operator, "dialog.rule/error").await?;
        assert_eq!(after, [(rule, expected)], "{head}");
    }
    Ok(())
}

/// A rule the upgrade carries says so before it. After it, the rule answers
/// in the layer its head names and in no other, where 0.5.0 answered it in
/// every one: a read of `memory:` no longer finds what a head of `session:`
/// or `memory:b` concludes. A head of `control:` is
/// set aside, with what is wrong with it.
#[dialog_common::test]
async fn it_answers_a_carried_rule_in_the_layer_its_head_names() -> Result<()> {
    let here = [("x:one".parse()?, "said".to_string())];
    for (head, layer) in [
        ("no layer", "memory:"),
        ("memory:", "memory:"),
        ("session:", "session:"),
        ("memory:b", "memory:b"),
    ] {
        let (_, before, upgraded, branch, operator) = upgraded(head).await?;
        assert_eq!(before, REWRITTEN, "{head}");
        assert_eq!(upgraded.reinstalled.len(), 1, "{head}: {upgraded:?}");
        assert!(upgraded.set_aside.is_empty(), "{head}: {upgraded:?}");
        let errors = read(&branch, &operator, "dialog.rule/error").await?;
        assert!(errors.is_empty(), "{head}: {errors:?}");
        for asked in ["memory:", "session:", "memory:b"] {
            let answered = read_in(&branch, &operator, "x/v", Some(asked)).await?;
            let expected = if asked == layer { &here[..] } else { &[] };
            assert_eq!(answered, expected, "{head}, read in {asked}");
        }
    }

    let (_, before, upgraded, branch, operator) = upgraded("control:").await?;
    assert_eq!(before, REWRITTEN);
    assert_eq!(upgraded.set_aside.len(), 1, "{upgraded:?}");
    let errors = read(&branch, &operator, "dialog.rule/error").await?;
    assert!(
        matches!(&errors[..], [(_, said)] if said.starts_with("channel-conclusion: ")),
        "{errors:?}"
    );
    Ok(())
}
